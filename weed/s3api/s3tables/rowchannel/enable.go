package rowchannel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"google.golang.org/grpc"
)

// Record is what row ingestion reads from a table's catalog entry.
type Record struct {
	Owner            string
	Format           string
	FullMetadata     json.RawMessage
	MetadataLocation string
	// CreatedAt is kept by every update of the record and new for a table
	// created again under its name.
	CreatedAt time.Time
	// Ingest is the table's ingestion record, when it has one.
	Ingest    s3tables.IngestState
	HasIngest bool
}

// ReadRecord parses the table catalog entry.
func ReadRecord(entry *filer_pb.Entry) (*Record, error) {
	var stored struct {
		Format           string    `json:"format"`
		OwnerAccountID   string    `json:"ownerAccountId"`
		MetadataLocation string    `json:"metadataLocation"`
		CreatedAt        time.Time `json:"createdAt"`
		Metadata         *struct {
			FullMetadata json.RawMessage `json:"fullMetadata"`
		} `json:"metadata"`
	}
	data, ok := entry.GetExtended()[s3tables.ExtendedKeyMetadata]
	if !ok || s3tables.EntryType(entry.GetExtended()) != s3tables.EntryTypeTable {
		return nil, fmt.Errorf("%s is not a table", entry.GetName())
	}
	if err := json.Unmarshal(data, &stored); err != nil {
		return nil, fmt.Errorf("table %s record: %w", entry.GetName(), err)
	}
	r := &Record{Owner: stored.OwnerAccountID, Format: stored.Format, MetadataLocation: stored.MetadataLocation, CreatedAt: stored.CreatedAt}
	if stored.Metadata != nil {
		r.FullMetadata = stored.Metadata.FullMetadata
	}
	if raw, ok := entry.Extended[s3tables.ExtendedKeyIngest]; ok {
		state, err := s3tables.DecodeIngestState(raw)
		if err != nil {
			return nil, err
		}
		r.Ingest, r.HasIngest = state, true
	}
	return r, nil
}

// Enabled reports whether entry, the table's catalog entry, has row
// ingestion enabled: it carries the mark of its ingestion record's lock.
func (r *Record) Enabled(entry *filer_pb.Entry) bool {
	return r.HasIngest && s3tables.TableLockName(entry) == r.Ingest.LockName()
}

// Table is the channel of the table's current incarnation.
func (r *Record) Table() Table {
	return TableOf(r.Owner, r.Ingest)
}

// EnableOptions configure a channel when ingestion is enabled.
type EnableOptions struct {
	Limits Limits
	// Replication places batches and pages; empty takes the filer's default
	// replication, else the master's.
	Replication string
	// GrpcDialOption dials the master, for its default replication and the
	// filers it lists, and each of those filers. Without it only the filer
	// Enable talks to is checked.
	GrpcDialOption grpc.DialOption
	// FilerTokenSource authenticates the calls to the filers the master
	// lists, as the client Enable is given authenticates its own.
	FilerTokenSource security.FilerTokenSource
}

var (
	// ErrLocksUnchecked is a filer that applied a write naming a lock it
	// does not hold, or that does not report enforcing the lock-required
	// mark, so it cannot fence channel and catalog writes.
	ErrLocksUnchecked = errors.New("the filer does not check table locks")
)

// Enable turns on row ingestion for the table whose catalog entry is at
// tablePath. Under the table lock it creates the channel entry carrying the
// lock-required mark, through the lock's primary, then marks the table
// entry. A filer that cannot check the lock, or whose lock ring peers may
// run on another store, refuses the channel write, and the table stays
// unmarked. Every filer the master lists must report enforcing the
// lock-required mark, or a filer of an older release could overwrite a
// marked entry. Enabling an enabled table changes nothing; enabling a
// disabled one reopens its channel where it stopped.
func Enable(ctx context.Context, client filer_pb.SeaweedFilerClient, tablePath string, opts EnableOptions) (Table, error) {
	if opts.Limits.ReservationTimeout > MaxReservationTimeout {
		return Table{}, fmt.Errorf("reservation timeout %ds is above %ds", opts.Limits.ReservationTimeout, MaxReservationTimeout)
	}
	tablePath = path.Clean(tablePath)
	bucket, ok := tableBucket(tablePath)
	if !ok {
		return Table{}, fmt.Errorf("%s is not a table path", tablePath)
	}
	dir, name := path.Split(tablePath)
	lookup := func() (*filer_pb.Entry, *Record, error) {
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: strings.TrimSuffix(dir, "/"), Name: name})
		if err != nil {
			return nil, nil, fmt.Errorf("look up table %s: %w", tablePath, err)
		}
		record, err := ReadRecord(resp.Entry)
		if err != nil {
			return nil, nil, err
		}
		return resp.Entry, record, nil
	}
	entry, record, err := lookup()
	if err != nil {
		return Table{}, err
	}
	if record.Format != s3tables.FormatIceberg {
		return Table{}, fmt.Errorf("table %s is %s, not an Iceberg table", tablePath, record.Format)
	}
	if record.Owner == "" {
		return Table{}, fmt.Errorf("table %s has no owner", tablePath)
	}
	if !record.HasIngest {
		checked := entry
		replaced := fmt.Errorf("table %s was replaced while ingestion was being enabled", tablePath)
		if err := s3tables.MutateCatalogEntry(ctx, client, tablePath, nil, func(e *filer_pb.Entry) error {
			if !sameTable(checked, e) {
				return replaced
			}
			if _, ok := e.Extended[s3tables.ExtendedKeyIngest]; ok {
				return nil
			}
			data, err := s3tables.NewIngestState(e.Extended).Encode()
			if err != nil {
				return err
			}
			e.Extended[s3tables.ExtendedKeyIngest] = data
			return nil
		}); err != nil {
			return Table{}, fmt.Errorf("start ingestion record of %s: %w", tablePath, err)
		}
		if entry, record, err = lookup(); err != nil {
			return Table{}, err
		}
		if !sameTable(checked, entry) {
			return Table{}, replaced
		}
	}
	if record.Ingest.Fence.State != s3tables.FenceOpen {
		// a change, or a disable, left its fence behind
		open, err := s3tables.RecoverFence(ctx, client, tablePath)
		if err != nil {
			return Table{}, err
		}
		if !open {
			return Table{}, s3tables.ErrFenceBusy
		}
		if entry, record, err = lookup(); err != nil {
			return Table{}, err
		}
	}
	t := record.Table()
	if err := t.validate(); err != nil {
		return Table{}, err
	}
	mark := s3tables.TableLockName(entry)
	if mark != "" && mark != t.LockName() {
		return Table{}, fmt.Errorf("table %s is marked for lock %s, not %s", tablePath, mark, t.LockName())
	}
	if mark != "" {
		if _, _, err := readChannel(ctx, client, t); err == nil {
			return t, nil
		}
	}

	config, err := client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
	if err != nil {
		return Table{}, fmt.Errorf("read filer configuration: %w", err)
	}
	if !enforcesLockMark(config) {
		return Table{}, fmt.Errorf("%w: the filer runs %s, which does not enforce the lock-required mark", ErrLocksUnchecked, config.Version)
	}
	if opts.GrpcDialOption != nil {
		if err := CheckClusterFilers(ctx, config.Masters, config.FilerGroup, opts.GrpcDialOption, opts.FilerTokenSource); err != nil {
			return Table{}, err
		}
	}
	collection := bucket
	if config.FilerGroup != "" {
		collection = config.FilerGroup + "_" + bucket
	}
	replication := opts.Replication
	if replication == "" {
		replication = config.Replication
	}
	if replication == "" {
		if replication, err = masterReplication(ctx, config.Masters, opts.GrpcDialOption); err != nil {
			return Table{}, err
		}
	}

	lock, err := cluster.NewLockClientVia(client).NewBlockingLongLivedLockContext(ctx, t.LockName(), lockOwner, 0, lockWait)
	if err != nil {
		return Table{}, fmt.Errorf("take table lock %s: %w", t.LockName(), err)
	}
	defer lock.Stop()

	if err := probeLockCheck(ctx, client, t); err != nil {
		return Table{}, err
	}
	// what was read before the lock may be stale; once the table is marked,
	// its catalog writes wait for the lock held here
	if entry, record, err = lookup(); err != nil {
		return Table{}, err
	}
	if !record.HasIngest || record.Ingest.TableUUID != t.TableUUID || record.Ingest.Incarnation != t.Incarnation {
		return Table{}, fmt.Errorf("table %s changed incarnation while ingestion was being enabled", tablePath)
	}
	if record.Ingest.Fence.State != s3tables.FenceOpen {
		return Table{}, fmt.Errorf("%w: table %s moved to fence %s(%d) while ingestion was being enabled", s3tables.ErrFenceBusy, tablePath, record.Ingest.Fence.State, record.Ingest.Fence.Epoch)
	}
	if mark = s3tables.TableLockName(entry); mark != "" && mark != t.LockName() {
		return Table{}, fmt.Errorf("table %s is marked for lock %s, not %s", tablePath, mark, t.LockName())
	}
	state := &State{
		Version:     stateVersion,
		TableUUID:   t.TableUUID,
		Incarnation: t.Incarnation,
		State:       StateOpen,
		Generation:  1,
		Epoch:       record.Ingest.Fence.Epoch,
		Collection:  collection,
		Replication: replication,
		Limits:      opts.Limits.withDefaults(),
	}
	existing, err := createChannel(ctx, client, t, state, lock)
	if err != nil {
		return Table{}, err
	}
	epoch := record.Ingest.Fence.Epoch
	if mark == "" && (existing.State != StateOpen || existing.Epoch != epoch) {
		// a disabled table's channel, closed when it was disabled
		if _, err := mutateChannelHeld(ctx, client, t, lock, func(s *State) (bool, error) {
			if s.State == StateOpen && s.Epoch == epoch {
				return false, nil
			}
			s.State, s.Epoch = StateOpen, epoch
			s.Generation++
			return true, nil
		}); err != nil {
			return Table{}, fmt.Errorf("reopen channel %s: %w", t.Root(), err)
		}
	}
	err = s3tables.MutateCatalogEntry(ctx, client, tablePath, lock, func(e *filer_pb.Entry) error {
		current, err := ReadRecord(e)
		if err != nil {
			return err
		}
		if !current.HasIngest || current.Ingest.TableUUID != t.TableUUID || current.Ingest.Incarnation != t.Incarnation {
			return fmt.Errorf("table %s changed incarnation while ingestion was being enabled", tablePath)
		}
		if current.Ingest.Fence.State != s3tables.FenceOpen || current.Ingest.Fence.Epoch != epoch {
			return fmt.Errorf("%w: table %s moved to fence %s(%d) while ingestion was being enabled", s3tables.ErrFenceBusy, tablePath, current.Ingest.Fence.State, current.Ingest.Fence.Epoch)
		}
		e.Extended[filer_pb.ExtLockRequiredKey] = []byte(t.LockName())
		return nil
	})
	if err != nil {
		return Table{}, fmt.Errorf("mark table %s: %w", tablePath, err)
	}
	return t, nil
}

// sameTable reports whether current is the table catalog entry original
// was, not one created again at its path: the same record creation time and
// Iceberg table UUID. A record without a creation time matches nothing.
func sameTable(original, current *filer_pb.Entry) bool {
	o, err := ReadRecord(original)
	if err != nil || o.CreatedAt.IsZero() {
		return false
	}
	c, err := ReadRecord(current)
	return err == nil && c.CreatedAt.Equal(o.CreatedAt) && icebergTableUUID(c) == icebergTableUUID(o)
}

func icebergTableUUID(record *Record) string {
	var metadata struct {
		TableUUID string `json:"table-uuid"`
	}
	if json.Unmarshal(record.FullMetadata, &metadata) != nil {
		return ""
	}
	return metadata.TableUUID
}

// createChannel creates the channel entry, or verifies the one a previous
// enable created.
func createChannel(ctx context.Context, client filer_pb.SeaweedFilerClient, t Table, state *State, lock *cluster.LiveLock) (*State, error) {
	for attempt := 0; attempt < mutationAttempts; attempt++ {
		existing, _, err := readChannel(ctx, client, t)
		if err == nil {
			return existing, nil
		}
		if !errors.Is(err, ErrNotEnabled) {
			return nil, err
		}
		retry, err := writeChannel(ctx, client, t, nil, state, lock)
		if errors.Is(err, filer_pb.ErrLockNotHeld) {
			return nil, fmt.Errorf("%w: %w", ErrLocksUnchecked, err)
		}
		if !retry {
			if err != nil {
				return nil, err
			}
			return state, nil
		}
		if err := pause(ctx); err != nil {
			return nil, err
		}
	}
	return nil, fmt.Errorf("create channel %s: %w", t.Root(), s3tables.ErrConcurrentUpdate)
}

const lockProbeName = "lock-probe"

// probeLockCheck sends the filer a write naming the table lock with a token
// that does not hold it. A filer that checks locks refuses it unapplied;
// one that applies it, such as an older release ignoring the lock fields,
// cannot fence channel writes.
func probeLockCheck(ctx context.Context, client filer_pb.SeaweedFilerClient, t Table) error {
	resp, err := client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
		Directory: t.Root(),
		Entry: &filer_pb.Entry{
			Name:       lockProbeName,
			Attributes: &filer_pb.FuseAttributes{FileMode: 0600},
		},
		Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}}},
		LockName:  t.LockName(),
		LockToken: "probe-" + randomID(),
	})
	if err != nil {
		if coded := filer_pb.FilerErrorFromStatus(err); errors.Is(coded, filer_pb.ErrStoreNotShared) {
			return fmt.Errorf("enable ingestion: %w", coded)
		}
		return fmt.Errorf("probe the filer's lock check: %w", err)
	}
	switch resp.ErrorCode {
	case filer_pb.FilerError_LOCK_NOT_HELD:
		return nil
	case filer_pb.FilerError_STORE_NOT_SHARED:
		return fmt.Errorf("enable ingestion: %w: %s", filer_pb.ErrStoreNotShared, resp.Error)
	case filer_pb.FilerError_OK:
		_ = filer_pb.DoRemove(ctx, client, t.Root(), lockProbeName, false, false, true, false, nil)
	}
	return fmt.Errorf("%w: a write naming lock %s with a foreign token was answered %v %s", ErrLocksUnchecked, t.LockName(), resp.ErrorCode, resp.Error)
}

func enforcesLockMark(config *filer_pb.GetFilerConfigurationResponse) bool {
	return slices.Contains(config.GetCapabilities(), filer_pb.CapabilityLockRequiredMark)
}

// CheckClusterFilers verifies that every filer of filerGroup the masters
// list reports enforcing the lock-required mark.
func CheckClusterFilers(ctx context.Context, masters []string, filerGroup string, dialOption grpc.DialOption, source security.FilerTokenSource) error {
	var nodes []*master_pb.ListClusterNodesResponse_ClusterNode
	var lastErr error
	for _, master := range masters {
		lastErr = pb.WithMasterClient(ctx, false, pb.ServerAddress(master), dialOption, false, func(client master_pb.SeaweedClient) error {
			resp, err := client.ListClusterNodes(ctx, &master_pb.ListClusterNodesRequest{ClientType: cluster.FilerType, FilerGroup: filerGroup})
			if err != nil {
				return err
			}
			nodes = resp.ClusterNodes
			return nil
		})
		if lastErr == nil {
			break
		}
	}
	if lastErr != nil {
		return fmt.Errorf("list the cluster's filers: %w", lastErr)
	}
	if len(nodes) == 0 {
		return errors.New("the master lists no filers")
	}
	var refused []string
	for _, node := range nodes {
		err := pb.WithGrpcFilerClient(false, 0, pb.ServerAddress(node.Address), dialOption, source, func(client filer_pb.SeaweedFilerClient) error {
			config, err := client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
			if err != nil {
				return err
			}
			if !enforcesLockMark(config) {
				return fmt.Errorf("runs %s", config.Version)
			}
			return nil
		})
		if err != nil {
			refused = append(refused, fmt.Sprintf("%s (version %s): %v", node.Address, node.Version, err))
		}
	}
	if len(refused) > 0 {
		return fmt.Errorf("%w: filers that do not enforce the lock-required mark: %s", ErrLocksUnchecked, strings.Join(refused, "; "))
	}
	return nil
}

func masterReplication(ctx context.Context, masters []string, dialOption grpc.DialOption) (string, error) {
	if dialOption == nil {
		return "", errors.New("the filer has no default replication and no master dial option was given")
	}
	var lastErr error
	for _, master := range masters {
		var replication string
		err := pb.WithMasterClient(ctx, false, pb.ServerAddress(master), dialOption, false, func(client master_pb.SeaweedClient) error {
			resp, err := client.GetMasterConfiguration(ctx, &master_pb.GetMasterConfigurationRequest{})
			if err != nil {
				return err
			}
			replication = resp.DefaultReplication
			return nil
		})
		if err == nil {
			if replication == "" {
				replication = "000"
			}
			return replication, nil
		}
		lastErr = err
	}
	return "", fmt.Errorf("read the master's default replication: %v", lastErr)
}

// tableBucket returns the table bucket of a catalog entry path
// <TablesPath>/<bucket>/<namespace>/<name>.
func tableBucket(tablePath string) (string, bool) {
	rel, ok := strings.CutPrefix(tablePath, s3tables.TablesPath+"/")
	parts := strings.Split(rel, "/")
	if !ok || len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return "", false
	}
	return parts[0], true
}
