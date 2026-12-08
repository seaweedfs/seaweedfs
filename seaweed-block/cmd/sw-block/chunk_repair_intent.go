package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

type deleteIntentExpectation struct {
	Filer string                         `json:"filer"`
	Base  string                         `json:"chunk_path"`
	Head  layout.RepairIntentExpectation `json:"head"`
}

type deleteIntentReport struct {
	State      string                   `json:"state"`
	Expect     *deleteIntentExpectation `json:"expect,omitempty"`
	Generation uint64                   `json:"head_generation,omitempty"`
	Message    string                   `json:"message,omitempty"`
}

func chunkRepairIntent(args []string, stdout, stderr io.Writer) int {
	const cmd = "repair-intent"
	if len(args) == 0 || (args[0] != "inspect" && args[0] != "apply") {
		return chunkFail(cmd, stdout, stderr, ops.VolumeStatusExitInvalid, codeBadRequestCLI,
			"expected repair-intent inspect|apply; apply requires --expect from inspect", false)
	}
	apply := args[0] == "apply"
	c := newBCommand(cmd, 30*time.Second, stdout, stderr)
	var vol volumeFlags
	var raw string
	var v chunkstore.VolumeRef
	var want deleteIntentExpectation
	c.bindVolume(&vol, "volume", "volume")
	if apply {
		c.fs.StringVar(&raw, "expect", "", "exact JSON expectation returned by inspect")
	}
	return c.run(args[1:], apply, func() error {
		if c.fs.NArg() != 0 {
			return errors.New("unexpected repair-intent arguments")
		}
		if apply {
			if err := json.Unmarshal([]byte(raw), &want); err != nil {
				return fmt.Errorf("invalid --expect from inspect: %w", err)
			}
			if want.Head.Gen == 0 || want.Base != c.base || want.Filer != c.filer {
				return errors.New("--expect must identify this filer, chunk path and HEAD")
			}
		}
		var err error
		v, err = vol.ref("volume")
		if err == nil && apply && v.ID != want.Head.Volume {
			return errors.New("--expect identifies a different volume")
		}
		return err
	}, func(ctx context.Context, cat *chunkstore.BCatalog) (any, error) {
		// bCatalog already probed this connection for apply. Inspect is
		// read-only and does not open any disposable probe objects.
		if apply && cat.MetadataGuard() != chunkstore.MetadataGuardChunks {
			return nil, repairIntentRefusal("filer_chunk_condition was not established on this connection")
		}
		st, err := cat.Store(v)
		if err != nil {
			return nil, repairIntentBeforeWrite(ctx, err)
		}
		if !apply {
			seen, err := layout.InspectDeleteIntent(ctx, st)
			switch {
			case errors.Is(err, layout.ErrRepairPagePresent):
				return deleteIntentReport{State: "readable"}, nil
			case err != nil:
				return nil, repairIntentBeforeWrite(ctx, err)
			case seen.Gen == 0:
				return deleteIntentReport{State: "no_delete_intent"}, nil
			default:
				return deleteIntentReport{State: "stuck", Expect: &deleteIntentExpectation{Filer: c.filer, Base: c.base, Head: seen}}, nil
			}
		}
		h, err := layout.RunRepairDeleteIntent(ctx, st, want.Head)
		switch {
		case errors.Is(err, layout.ErrRepairOutcomeUnknown):
			return nil, &chunkstore.CatalogError{Code: chunkstore.CodeOutcomeUnknown, Retryable: true, Err: err,
				Message: "repair write could not be confirmed; inspect HEAD and replay only with the identical --expect"}
		case errors.Is(err, layout.ErrRepairPagePresent):
			return nil, repairIntentRefusal(err.Error())
		case err != nil:
			return nil, repairIntentBeforeWrite(ctx, err)
		default:
			return deleteIntentReport{State: "cleared", Generation: h.Gen, Message: "Abandoned bytes can stay allocated"}, nil
		}
	})
}

func repairIntentRefusal(msg string) error {
	return &chunkstore.CatalogError{Code: "not_admitted", Message: msg}
}

// A read RPC may have reached the filer while the repair write is still
// unsent. Even an opaque server fault here cannot make that write uncertain.
func repairIntentBeforeWrite(ctx context.Context, err error) error {
	observed := answer.RecordContext(ctx, answer.Unsent, err)
	p, _ := chunkAnswer(observed)
	if p.Code == chunkstore.CodeOutcomeUnknown {
		return &chunkstore.CatalogError{Code: codeInternalCLI, Message: "repair HEAD write was not sent", Err: err}
	}
	return observed
}
