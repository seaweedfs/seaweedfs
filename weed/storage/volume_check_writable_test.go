package storage

import (
	"errors"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

// CheckWritable is the refusal WriteVolumeNeedle applies, so each way a volume
// stops taking writes must show up in it and in the write itself.
func TestVolumeCheckWritableMatchesWrite(t *testing.T) {
	for _, tc := range []struct {
		name     string
		refuse   func(v *Volume)
		readOnly bool
		closed   bool
	}{
		{name: "writable", refuse: func(v *Volume) {}},
		{name: "no write or delete", readOnly: true, refuse: func(v *Volume) {
			v.noWriteLock.Lock()
			v.noWriteOrDelete = true
			v.noWriteLock.Unlock()
		}},
		{name: "no write, can delete", readOnly: true, refuse: func(v *Volume) {
			v.noWriteLock.Lock()
			v.noWriteCanDelete = true
			v.noWriteLock.Unlock()
		}},
		{name: "disk space low", readOnly: true, refuse: func(v *Volume) {
			v.location = &DiskLocation{}
			v.location.isDiskSpaceLow.Store(true)
		}},
		{name: "io unavailable", readOnly: true, refuse: func(v *Volume) {
			v.noWriteLock.Lock()
			v.ioUnavailable = true
			v.noWriteLock.Unlock()
		}},
		{name: "closed", closed: true, refuse: func(v *Volume) { v.Close() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			v, err := NewVolume(dir, dir, "", 41, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
			if err != nil {
				t.Fatalf("volume creation: %v", err)
			}
			defer v.Close()
			tc.refuse(v)

			checkErr := v.CheckWritable()
			s := &Store{Locations: []*DiskLocation{{volumes: map[needle.VolumeId]*Volume{v.Id: v}}}}
			_, writeErr := s.WriteVolumeNeedle(v.Id, newRandomNeedle(1), true, false)

			if tc.closed {
				if checkErr == nil || writeErr == nil || writeErr.Error() != checkErr.Error() {
					t.Fatalf("closed volume: CheckWritable = %v, WriteVolumeNeedle = %v", checkErr, writeErr)
				}
				return
			}
			if !tc.readOnly {
				if checkErr != nil || writeErr != nil {
					t.Fatalf("writable volume: CheckWritable = %v, WriteVolumeNeedle = %v", checkErr, writeErr)
				}
				return
			}
			if !errors.Is(checkErr, ErrorReadOnly) {
				t.Fatalf("CheckWritable = %v, want an error wrapping ErrorReadOnly", checkErr)
			}
			if !errors.Is(writeErr, ErrorReadOnly) || writeErr.Error() != checkErr.Error() {
				t.Fatalf("WriteVolumeNeedle = %v, want the CheckWritable error %v", writeErr, checkErr)
			}
		})
	}
}
