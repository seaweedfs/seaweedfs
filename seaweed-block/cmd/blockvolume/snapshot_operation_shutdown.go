package main

import (
	"context"
	"fmt"
	"time"
)

type snapshotOperationStopper interface{ StopSnapshotOperations(context.Context) error }

func stopSnapshotOperationsForShutdown(status snapshotOperationStopper) error {
	if status == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return status.StopSnapshotOperations(ctx)
}

// A failed join must not release the storage files the worker still borrows.
// The caller carries this error into its drain verdict rather than ACKing a
// close that only requested cancellation.
func closeProviderAfterSnapshotOperations(status snapshotOperationStopper, closeProvider func() error) error {
	if err := stopSnapshotOperationsForShutdown(status); err != nil {
		return fmt.Errorf("stop snapshot operations: %w", err)
	}
	return closeProvider()
}
