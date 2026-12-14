package storage

import (
	"context"
	"errors"
	"testing"
)

func TestManualCutCaptureAdmissionNeverQueuesAndNamesItsOwner(t *testing.T) {
	l := &chunkLayerImpl{}
	ok, id := l.capMu.tryManual("scheduled-owner")
	if !ok {
		t.Fatal("first lock")
	}
	_, err := AdmitManualChunkCut(context.Background(), l, "manual")
	var busy *CutBusyError
	if !errors.As(err, &busy) || busy.CutID != id {
		t.Fatalf("busy=%v", err)
	}
	l.capMu.Unlock()
	work, err := AdmitManualChunkCut(context.Background(), l, "manual")
	if err != nil {
		t.Fatal(err)
	}
	_, err = AdmitManualChunkCut(context.Background(), l, "younger")
	if !errors.As(err, &busy) || busy.CutID != "manual" {
		t.Fatalf("wrong owner=%v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = work(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if !l.capMu.TryLock() {
		t.Fatal("canceled worker leaked capture")
	}
	l.capMu.Unlock()
}
