package iscsi_test

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
)

const ascSavingParametersNotSupported = 0x39

// modeSenseCaching asks for the Caching page with the given page control
// (0 current, 1 changeable) and returns the page bytes.
func modeSenseCaching(t *testing.T, ten bool, pc byte) []byte {
	t.Helper()
	h := newHandlerForTest(t)
	var cdb [16]byte
	hdr := 4
	if ten {
		cdb[0] = iscsi.ScsiModeSense10
		binary.BigEndian.PutUint16(cdb[7:9], 255)
		hdr = 8
	} else {
		cdb[0] = iscsi.ScsiModeSense6
		cdb[4] = 255
	}
	cdb[2] = pc<<6 | 0x08
	r := h.HandleCommand(context.Background(), cdb, nil)
	if r.Status != iscsi.StatusGood || len(r.Data) < hdr+3 {
		t.Fatalf("MODE SENSE pc=%d: status=0x%02x len=%d; want Good with the Caching page", pc, r.Status, len(r.Data))
	}
	page := r.Data[hdr:]
	if page[0]&0x3f != 0x08 {
		t.Fatalf("MODE SENSE pc=%d: page code 0x%02x, want 0x08", pc, page[0]&0x3f)
	}
	return page
}

// The write cache cannot be switched off, so the changeable-values mask
// reports WCE as not changeable while the current value stays WCE=1.
func TestModeSenseReportsTheWriteCacheAsNotChangeable(t *testing.T) {
	for _, ten := range []bool{false, true} {
		if got := modeSenseCaching(t, ten, 0)[2] & 0x04; got == 0 {
			t.Fatalf("ten=%v: current Caching page WCE=0, want 1", ten)
		}
		if got := modeSenseCaching(t, ten, 1)[2] & 0x04; got != 0 {
			t.Fatalf("ten=%v: changeable mask reports WCE as changeable, but MODE SELECT refuses clearing it", ten)
		}
	}
}

// No page can be saved, so a MODE SELECT asking to save its pages is
// refused, even one that keeps WCE=1.
func TestModeSelectSavingPagesIsRefused(t *testing.T) {
	cases := map[string]func() ([16]byte, []byte){
		"select6":  func() ([16]byte, []byte) { return modeSelect6(nil, cachingPage(true)) },
		"select10": func() ([16]byte, []byte) { return modeSelect10(nil, cachingPage(true)) },
	}
	for name, build := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHandlerForTest(t)
			cdb, params := build()
			cdb[1] |= 0x01 // SP
			r := h.HandleCommand(context.Background(), cdb, params)
			if r.Status != iscsi.StatusCheckCondition || r.SenseKey != iscsi.SenseIllegalRequest ||
				r.ASC != ascSavingParametersNotSupported || r.ASCQ != 0 {
				t.Fatalf("status=0x%02x sense=0x%02x asc=0x%02x ascq=0x%02x; want CHECK CONDITION, ILLEGAL REQUEST, SAVING PARAMETERS NOT SUPPORTED",
					r.Status, r.SenseKey, r.ASC, r.ASCQ)
			}
		})
	}
}
