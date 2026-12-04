package chunkstore

import (
	"context"
	"log"
)

// DialBCatalog gives master creation and blockvolume attachment the same
// single-filer check, storage rule, and catalog path.
func DialBCatalog(ctx context.Context, cfg SWFSConfig) (*BCatalog, *SWFS, error) {
	client, err := DialSWFS(cfg)
	if err != nil {
		return nil, nil, err
	}
	if err := client.CheckSingleFiler(ctx); err != nil {
		_ = client.Close()
		return nil, nil, err
	}
	cat, err := NewBCatalog(client, client, cfg.AssignPath)
	if err != nil {
		_ = client.Close()
		return nil, nil, err
	}
	if err := cat.checkConditionalHead(ctx); err != nil {
		_ = client.Close()
		return nil, nil, err
	}
	// Admission does not wait for old metadata to become removable. Cleanup is
	// owned by this client, independent of the caller's startup deadline, and
	// canceled and joined when the client closes.
	cleanup, cancel := context.WithCancel(context.WithoutCancel(ctx))
	client.probeCleanupCancel = cancel
	done := make(chan struct{})
	client.probeCleanupDone = done
	go func() {
		defer close(done)
		if err := cat.cleanStartupProbes(cleanup); err != nil && cleanup.Err() == nil {
			log.Printf("chunkstore: WARNING conditional HEAD probe leftover sweep failed: base=%q error=%v", cat.base, err)
		}
	}()
	return cat, client, nil
}
