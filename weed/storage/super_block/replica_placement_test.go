package super_block

import (
	"fmt"
	"testing"
)

func TestReplicaPlacementFromByteMatchesString(t *testing.T) {
	for b := 0; b < 256; b++ {
		want, err := NewReplicaPlacementFromString(fmt.Sprintf("%03d", b))
		if err != nil {
			t.Fatalf("byte %d: %v", b, err)
		}
		got, err := NewReplicaPlacementFromByte(byte(b))
		if err != nil {
			t.Fatalf("byte %d: %v", b, err)
		}
		if !got.Equals(want) {
			t.Errorf("byte %d: got %+v, want %+v", b, got, want)
		}
		if got.Byte() != byte(b) {
			t.Errorf("byte %d: round trip gave %d", b, got.Byte())
		}
	}
}

func TestReplicaPlacementSerialDeserial(t *testing.T) {
	rp, _ := NewReplicaPlacementFromString("001")
	newRp, _ := NewReplicaPlacementFromByte(rp.Byte())
	if rp.String() != newRp.String() {
		println("expected:", rp.String(), "actual:", newRp.String())
		t.Fail()
	}
}

func TestReplicaPlacementHasReplication(t *testing.T) {
	testCases := []struct {
		name             string
		replicaPlacement string
		want             bool
	}{
		{"empty replica placement", "", false},
		{"no replication", "000", false},
		{"same rack replication", "100", true},
		{"diff rack replication", "020", true},
		{"DC replication", "003", true},
		{"full replication", "155", true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			rp, err := NewReplicaPlacementFromString(tc.replicaPlacement)
			if err != nil {
				t.Errorf("failed to initialize ReplicaPlacement: %v", err)
				return
			}

			if got, want := rp.HasReplication(), tc.want; got != want {
				t.Errorf("expected %v, got %v", want, got)
			}
		})
	}
}

func TestNewReplicaPlacementFromString(t *testing.T) {
	testCases := []struct {
		input   string
		want    string
		wantErr bool
	}{
		{input: "", want: "000"},
		{input: "1", want: "001"},
		{input: "01", want: "001"},
		{input: "010", want: "010"},
		{input: "200", want: "200"},
		{input: "255", want: "255"},
		{input: "256", wantErr: true},
		{input: "x", wantErr: true},
		{input: "00a", wantErr: true},
		{input: "00:", wantErr: true},
		{input: "0-1", wantErr: true},
		{input: " 01", wantErr: true},
		{input: "0011", wantErr: true},
		{input: "1000", wantErr: true},
	}

	for _, tc := range testCases {
		t.Run(tc.input, func(t *testing.T) {
			rp, err := NewReplicaPlacementFromString(tc.input)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("NewReplicaPlacementFromString(%q) = %q, want an error", tc.input, rp.String())
				}
				return
			}
			if err != nil {
				t.Fatalf("NewReplicaPlacementFromString(%q): %v", tc.input, err)
			}
			if got := rp.String(); got != tc.want {
				t.Errorf("NewReplicaPlacementFromString(%q) = %q, want %q", tc.input, got, tc.want)
			}
			// The superblock stores the placement as one byte; it must read back unchanged.
			back, _ := NewReplicaPlacementFromByte(rp.Byte())
			if !back.Equals(rp) {
				t.Errorf("NewReplicaPlacementFromString(%q) = %q, but byte %d reads back as %q", tc.input, rp.String(), rp.Byte(), back.String())
			}
		})
	}
}
