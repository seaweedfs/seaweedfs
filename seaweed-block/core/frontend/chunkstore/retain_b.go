package chunkstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/retain"
)

// retentionName is the per-volume RETENTION entry beside VOLUME: the
// operator's retention policy, changed by one conditional update, read
// only by retain. Absent is the default policy.
const retentionName = "RETENTION"

// ReadRetention returns the volume's policy and the entry's generation (0
// and the default policy when it was never set).
func (s *LayoutStore) ReadRetention(ctx context.Context) (retain.Policy, uint64, error) {
	e, err := s.f.LookupEntry(ctx, s.root, retentionName)
	if errors.Is(err, ErrNotFound) {
		return retain.DefaultPolicy(), 0, nil
	}
	if err != nil {
		return retain.Policy{}, 0, err
	}
	gen, err := strconv.ParseUint(string(e.Extended[layoutGen]), 10, 64)
	if err != nil || gen == 0 || string(e.Extended[layoutVolume]) != s.id.String() {
		return retain.Policy{}, 0, fmt.Errorf("%w: invalid RETENTION entry", layout.ErrCorrupt)
	}
	var p retain.Policy
	dec := json.NewDecoder(bytes.NewReader(e.Content))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return retain.Policy{}, 0, fmt.Errorf("%w: RETENTION: %v", layout.ErrCorrupt, err)
	}
	return p, gen, p.Validate()
}

// WriteRetention replaces the policy if the entry is still at
// expectedGen (0: not yet set); layout.ErrPrecondition otherwise.
func (s *LayoutStore) WriteRetention(ctx context.Context, expectedGen uint64, p retain.Policy) error {
	if err := p.Validate(); err != nil {
		return err
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return err
	}
	e := layoutEntry(retentionName, raw)
	e.Extended = map[string][]byte{layoutKind: []byte("retention"), layoutGen: []byte(strconv.FormatUint(expectedGen+1, 10)), layoutVolume: []byte(s.id.String())}
	if expectedGen == 0 {
		err = s.f.CreateEntry(ctx, s.root, e, true)
		if errors.Is(err, ErrExists) {
			return layout.ErrPrecondition
		}
		return err
	}
	err = s.f.UpdateEntry(ctx, s.root, e, map[string][]byte{layoutGen: []byte(strconv.FormatUint(expectedGen, 10)), layoutVolume: []byte(s.id.String())})
	if errors.Is(err, ErrPrecondition) || errors.Is(err, ErrNotFound) {
		return layout.ErrPrecondition
	}
	return err
}

// SetRetention stores the volume's policy (replacing whatever is there,
// conditional on the generation it read).
func (c *BCatalog) SetRetention(ctx context.Context, v VolumeRef, p retain.Policy) error {
	s, err := c.Store(v)
	if err != nil {
		return err
	}
	// A named volume's policy cannot be set (Block 1.2 limit): its
	// retention pass runs on the default. Refused before any read or write.
	if err := refuseNamed(ctx, s); err != nil {
		return err
	}
	if _, found, err := s.ReadHead(ctx); err != nil {
		return err
	} else if !found {
		return layout.ErrHeadAbsent
	}
	_, gen, err := s.ReadRetention(ctx)
	if err != nil && !errors.Is(err, retain.ErrInvalidPolicy) {
		return err
	}
	return s.WriteRetention(ctx, gen, p)
}

// ReadRetention returns the volume's policy (the default when never set).
func (c *BCatalog) ReadRetention(ctx context.Context, v VolumeRef) (retain.Policy, error) {
	s, err := c.Store(v)
	if err != nil {
		return retain.Policy{}, err
	}
	p, _, err := s.ReadRetention(ctx)
	return p, err
}

// retainBeforeRetireForTest, when set (tests only), runs before each
// retirement of a pass, outside the publishers' lock.
var retainBeforeRetireForTest func(name string)

// RetainResult is a retention pass: every decision, and what it deleted.
type RetainResult struct {
	Policy    retain.Policy     `json:"policy"`
	Decisions []retain.Decision `json:"decisions"`
	Deleted   []string          `json:"deleted"`
	// Refused are names the plan would delete that the snapshot delete
	// refused: pinned on HEAD, or a restore target depends on them.
	Refused []string `json:"refused,omitempty"`
	DryRun  bool     `json:"dryRun,omitempty"`
}

// Retain applies the volume's policy at now: it plans over HEAD's
// snapshots and deletes each expired one by the automatic snapshot delete,
// which refuses a pinned snapshot or one with dependents. The policy is
// advisory: a change made during a pass applies from the next one.
func (c *BCatalog) Retain(ctx context.Context, v VolumeRef, now time.Time, dryRun bool) (RetainResult, error) {
	s, err := c.Store(v)
	if err != nil {
		return RetainResult{}, err
	}
	named := v.named // a named volume's retire waits for no open session (refused busy, kept)
	if !named {
		if err := refuseNamed(ctx, s); err != nil { // a volume object of the old named layout
			return RetainResult{}, err
		}
	}
	h, found, err := s.ReadHead(ctx)
	if err != nil {
		return RetainResult{}, err
	}
	if !found {
		return RetainResult{}, layout.ErrHeadAbsent
	}
	p := retain.DefaultPolicy() // a named volume's rule: its policy cannot be set, a stray entry is not read
	if !named {
		if p, _, err = s.ReadRetention(ctx); err != nil {
			return RetainResult{}, err
		}
	}
	snaps := make([]retain.Snapshot, 0, len(h.Snapshots))
	// The plan judges these incarnations: each is retired at the generation
	// read here, so a name deleted and created again during the pass is kept.
	planned := make(map[string]uint64, len(h.Snapshots))
	for n, sn := range h.Snapshots {
		snaps = append(snaps, retain.Snapshot{Name: n, CreatedNs: sn.Meta.CreatedNs, Class: sn.Meta.Class, ExpiresNs: sn.Meta.ExpiresNs, Labels: sn.Meta.Labels})
		planned[n] = sn.Gen
	}
	if named { // unusable metadata refuses the pass before anything is retired
		if err := retain.CheckNamed(snaps); err != nil {
			return RetainResult{}, fmt.Errorf("%w: %w", ErrNamedRetentionRefused, err)
		}
	}
	res := RetainResult{Policy: p, Decisions: retain.Plan(p, snaps, now), Deleted: []string{}, DryRun: dryRun}
	if named {
		for _, d := range res.Decisions {
			if !d.Keep && planned[d.Name] == 0 {
				return RetainResult{Policy: p, Deleted: []string{}, DryRun: dryRun}, fmt.Errorf("%w: retirement target %q has no publishing generation", ErrNamedRetentionRefused, d.Name)
			}
		}
	}
	ctx = layout.WithMaintenancePhase(ctx, layout.MaintenanceRetention)
	for i, d := range res.Decisions {
		report := func() {
			layout.ReportMaintenanceStep(ctx, 1, uint64(i+1))
		}
		if d.Keep {
			report()
			continue
		}
		if dryRun {
			res.Deleted = append(res.Deleted, d.Name)
			continue
		}
		if hook := retainBeforeRetireForTest; hook != nil {
			hook(d.Name)
		}
		done, err := c.acquirePublishers(ctx, v)
		if err != nil {
			return res, err
		}
		if named {
			_, err = layout.RunRetireNamedSnapshotAt(ctx, s, d.Name, planned[d.Name], now.UnixNano())
		} else {
			_, err = layout.RunRetireSnapshotAt(ctx, s, d.Name, planned[d.Name], now.UnixNano())
		}
		done()
		if err != nil {
			if errors.Is(err, layout.ErrSnapshotReplaced) {
				report() // not the snapshot the plan judged: kept
				continue
			}
			if errors.Is(err, layout.ErrPinned) || errors.Is(err, layout.ErrHasDependents) || named && errors.Is(err, layout.ErrBusy) {
				res.Refused = append(res.Refused, d.Name)
				report()
				continue
			}
			return res, err
		}
		res.Deleted = append(res.Deleted, d.Name)
		report()
	}
	return res, nil
}

// ErrNamedRetentionRefused: a named volume's retention pass met metadata it
// cannot use (an invalid explicit keep label, an unstamped retirement
// target); it retires nothing.
var ErrNamedRetentionRefused = errors.New("chunkstore: named retention refused: unusable snapshot metadata")
