package durable

import (
	"context"
	"errors"
	"testing"
)

func TestMaintenanceStatusSnapshotIsIndependent(t *testing.T) {
	var s maintenanceSlot
	s.begin()
	ReportMaintenance(context.WithValue(context.Background(), maintenanceContextKey{}, &s), MaintenancePassStatus{Planned: 9, PlannedChunks: 3, PlannedRoots: 4, PlannedSegments: 2, Removed: 4, RemovedChunks: 1, RemovedRoots: 2, RemovedSegments: 1, HeadGen: 7})
	s.end(errors.New("first line\nsecond line"))
	a := s.status()
	if a.LastPass.Error != "first line second line" || a.PassesOK != 0 || a.LastPass.Planned != 9 || a.LastPass.Removed != 4 || a.LastPass.HeadGen != 7 || a.LastPass.PlannedChunks != 3 || a.LastPass.PlannedRoots != 4 || a.LastPass.PlannedSegments != 2 || a.LastPass.RemovedChunks != 1 || a.LastPass.RemovedRoots != 2 || a.LastPass.RemovedSegments != 1 {
		t.Fatalf("failed=%+v", a)
	}
	a.LastPass.Removed = 99
	if s.status().LastPass.Removed != 4 {
		t.Fatal("status aliases mutable history")
	}
	s.begin()
	s.end(nil)
	a = s.status()
	if a.PassesOK != 1 || a.LastPass.Error != "" || a.LastPass.Planned != 0 || a.LastPass.HeadGen != 0 {
		t.Fatalf("successful=%+v", a)
	}
}
