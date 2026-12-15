package iscsi_test

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
)

// The target answers every write once it is buffered and makes it durable
// at SYNCHRONIZE CACHE, so the Caching mode page reports WCE=1. A host that
// switches the write cache off with MODE SELECT stops sending flushes; if
// the target accepted that and applied nothing, completions would stay
// buffered with nothing left to flush them. A MODE SELECT that clears WCE
// (or that cannot be read whole) is refused; one that keeps WCE=1 is accepted.

const ascInvalidFieldInParameterList = 0x26

func cachingPage(wce bool) []byte {
	page := make([]byte, 20)
	page[0] = 0x08
	page[1] = 18
	if wce {
		page[2] = 0x04
	}
	return page
}

func controlPage() []byte {
	page := make([]byte, 12)
	page[0] = 0x0a
	page[1] = 10
	return page
}

func modeSelect6(blockDescriptors []byte, pages ...[]byte) ([16]byte, []byte) {
	params := make([]byte, 4, 64)
	params[3] = byte(len(blockDescriptors))
	params = append(params, blockDescriptors...)
	for _, p := range pages {
		params = append(params, p...)
	}
	var cdb [16]byte
	cdb[0] = iscsi.ScsiModeSelect6
	cdb[1] = 0x10 // PF
	cdb[4] = byte(len(params))
	return cdb, params
}

func modeSelect10(blockDescriptors []byte, pages ...[]byte) ([16]byte, []byte) {
	params := make([]byte, 8, 64)
	binary.BigEndian.PutUint16(params[6:8], uint16(len(blockDescriptors)))
	params = append(params, blockDescriptors...)
	for _, p := range pages {
		params = append(params, p...)
	}
	var cdb [16]byte
	cdb[0] = iscsi.ScsiModeSelect10
	cdb[1] = 0x10 // PF
	binary.BigEndian.PutUint16(cdb[7:9], uint16(len(params)))
	return cdb, params
}

func TestModeSelectThatClearsTheWriteCacheIsRefused(t *testing.T) {
	spfCaching := cachingPage(false)
	spfCaching = append([]byte{0x48, 0x00, 0x00, 18}, spfCaching[2:]...) // subpage format, subpage 0
	cases := map[string]func() ([16]byte, []byte){
		"select6":                   func() ([16]byte, []byte) { return modeSelect6(nil, cachingPage(false)) },
		"select10":                  func() ([16]byte, []byte) { return modeSelect10(nil, cachingPage(false)) },
		"select10 block descriptor": func() ([16]byte, []byte) { return modeSelect10(make([]byte, 8), cachingPage(false)) },
		"select6 after control":     func() ([16]byte, []byte) { return modeSelect6(nil, controlPage(), cachingPage(false)) },
		"select6 subpage format":    func() ([16]byte, []byte) { return modeSelect6(nil, spfCaching) },
	}
	for name, build := range cases {
		t.Run(name, func(t *testing.T) {
			rec := testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"})
			h := iscsi.NewSCSIHandler(iscsi.HandlerConfig{Backend: rec})
			cdb, params := build()
			r := h.HandleCommand(context.Background(), cdb, params)
			if r.Status != iscsi.StatusCheckCondition || r.SenseKey != iscsi.SenseIllegalRequest ||
				r.ASC != ascInvalidFieldInParameterList || r.ASCQ != 0 {
				t.Fatalf("status=0x%02x sense=0x%02x asc=0x%02x ascq=0x%02x; want CHECK CONDITION, ILLEGAL REQUEST, INVALID FIELD IN PARAMETER LIST",
					r.Status, r.SenseKey, r.ASC, r.ASCQ)
			}
			if rec.WriteCount() != 0 || rec.ReadCount() != 0 {
				t.Fatal("MODE SELECT reached the backend")
			}
		})
	}
}

func TestModeSelectThatKeepsTheWriteCacheIsAccepted(t *testing.T) {
	cases := map[string]func() ([16]byte, []byte){
		"select6 WCE=1":        func() ([16]byte, []byte) { return modeSelect6(nil, cachingPage(true)) },
		"select10 WCE=1":       func() ([16]byte, []byte) { return modeSelect10(make([]byte, 8), cachingPage(true)) },
		"select6 control only": func() ([16]byte, []byte) { return modeSelect6(nil, controlPage()) },
		"select10 header only": func() ([16]byte, []byte) { return modeSelect10(nil) },
		"select6 empty list":   func() ([16]byte, []byte) { var c [16]byte; c[0] = iscsi.ScsiModeSelect6; return c, nil },
	}
	for name, build := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHandlerForTest(t)
			cdb, params := build()
			if r := h.HandleCommand(context.Background(), cdb, params); r.Status != iscsi.StatusGood {
				t.Fatalf("status=0x%02x sense=0x%02x asc=0x%02x (%s); want Good", r.Status, r.SenseKey, r.ASC, r.Reason)
			}
		})
	}
}

// A parameter list that cannot be read whole may hold a cleared WCE: it is
// refused rather than accepted unread.
func TestModeSelectWithAnUnreadableParameterListIsRefused(t *testing.T) {
	cases := map[string]func() ([16]byte, []byte){
		"shorter than the CDB says": func() ([16]byte, []byte) {
			cdb, params := modeSelect6(nil, cachingPage(true))
			return cdb, params[:10]
		},
		"page runs past the list": func() ([16]byte, []byte) {
			cdb, params := modeSelect10(nil, cachingPage(false))
			params = params[:16]
			binary.BigEndian.PutUint16(cdb[7:9], uint16(len(params)))
			return cdb, params
		},
		"block descriptors past the list": func() ([16]byte, []byte) {
			cdb, params := modeSelect6(nil)
			params[3] = 8
			return cdb, params
		},
	}
	for name, build := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHandlerForTest(t)
			cdb, params := build()
			r := h.HandleCommand(context.Background(), cdb, params)
			if r.Status != iscsi.StatusCheckCondition || r.SenseKey != iscsi.SenseIllegalRequest {
				t.Fatalf("status=0x%02x sense=0x%02x asc=0x%02x; want CHECK CONDITION, ILLEGAL REQUEST", r.Status, r.SenseKey, r.ASC)
			}
		})
	}
}

// Over the wire: the parameter list arrives as the command's data, the
// refusal is the command's status, and the session stays usable.
func TestModeSelectClearingTheWriteCacheIsRefusedOverTheWire(t *testing.T) {
	rec := testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1})
	tg := iscsi.NewTarget(iscsi.TargetConfig{
		Listen:   "127.0.0.1:0",
		IQN:      "iqn.2026-04.example.v3:v1",
		VolumeID: "v1",
		Provider: testback.NewStaticProvider(rec),
	})
	addr, err := tg.Start()
	if err != nil {
		t.Fatalf("target Start: %v", err)
	}
	defer tg.Close()
	cli := dialAndLogin(t, addr)
	defer cli.logout(t)

	cdb, params := modeSelect6(nil, cachingPage(false))
	if status, _ := cli.scsiCmd(t, cdb, params, 0); status != iscsi.StatusCheckCondition {
		t.Fatalf("MODE SELECT clearing WCE: status=0x%02x want CHECK CONDITION", status)
	}
	cdb, params = modeSelect6(nil, cachingPage(true))
	if status, _ := cli.scsiCmd(t, cdb, params, 0); status != iscsi.StatusGood {
		t.Fatalf("MODE SELECT keeping WCE: status=0x%02x want Good", status)
	}
	status, data := cli.scsiCmd(t, modeSense6CDB(0x08, 255), nil, 255)
	if status != iscsi.StatusGood || len(data) < 7 || data[6]&0x04 == 0 {
		t.Fatalf("MODE SENSE caching after the refusal: status=0x%02x data=% x; want WCE=1", status, data)
	}
}
