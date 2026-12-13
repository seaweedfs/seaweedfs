package main_test

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
)

// quorumRefusal checks that the primary refused a write because no second
// replica could acknowledge it under sync_quorum: the write was answered with
// an NVMe completion of Namespace Not Ready with DNR clear (0x0104; a
// negotiated command retry delay may add the CRD bits), the retryable answer a
// failover window gets, and the primary's own log line for that write's LBA says
// the quorum was not met and names, as not eligible, one of the replicas that
// cannot acknowledge (the product names the first it meets). A transport
// failure (EOF, a timeout, a missing R2T) is not an answer and satisfies
// neither.
func quorumRefusal(werr error, witness string, lba uint64, ineligible ...string) error {
	var st *nvmeStatusError
	if !errors.As(werr, &st) {
		return fmt.Errorf("the write was not answered with an NVMe status: %v", werr)
	}
	if st.status&^crdBits != 0x0104 {
		return fmt.Errorf("the write was answered with status 0x%04x, want 0x0104 (Namespace Not Ready, DNR clear)", st.status)
	}
	for _, want := range []string{
		fmt.Sprintf("replication fan-out failed lba=%d ", lba),
		"sync_quorum quorum not met: write acknowledgements 1/2",
	} {
		if !strings.Contains(witness, want) {
			return fmt.Errorf("the primary logged no quorum refusal for lba=%d (missing %q): %q", lba, want, witness)
		}
	}
	for _, rid := range ineligible {
		if strings.Contains(witness, "peer "+rid+" was not write-ack eligible") {
			return nil
		}
	}
	return fmt.Errorf("the primary's quorum refusal for lba=%d names none of %v as not eligible: %q", lba, ineligible, witness)
}

// crdBits are the Command Retry Delay bits of an NVMe status field.
const crdBits = 0x3000

// TestQuorumRefusalNeedsAnAnsweredStatusAndTheWitness is the negative
// control for the legacy double failover's write check: only an answered
// Namespace Not Ready with DNR clear together with the primary's quorum line
// for the same LBA, naming a replica that cannot acknowledge, passes it.
func TestQuorumRefusalNeedsAnAnsweredStatusAndTheWitness(t *testing.T) {
	witness := "2026/12/12 15:21:29.816315 durable: replication fan-out failed lba=2 lsn=3: replication: sync_quorum quorum not met: write acknowledgements 1/2: replication: peer r1 was not write-ack eligible"
	answered := &nvmeStatusError{op: "Write", status: 0x0104}
	for _, tc := range []struct {
		name    string
		werr    error
		witness string
		ok      bool
	}{
		{"answered refusal with its witness", answered, witness, true},
		{"answered refusal with a retry delay", &nvmeStatusError{op: "Write", status: 0x2104}, witness, true},
		{"DNR Internal Error", &nvmeStatusError{op: "Write", status: 0x800c}, witness, false},
		{"Namespace Not Ready with DNR", &nvmeStatusError{op: "Write", status: 0x8104}, witness, false},
		{"EOF", fmt.Errorf("nvme Write response: %w", io.EOF), witness, false},
		{"timeout", fmt.Errorf("nvme Write response: %w", os.ErrDeadlineExceeded), witness, false},
		{"no R2T", errors.New("nvme Write: want R2T, got type 5"), witness, false},
		{"no error", nil, witness, false},
		{"retryable Internal Error", &nvmeStatusError{op: "Write", status: 0x000c}, witness, false},
		{"another status with DNR", &nvmeStatusError{op: "Flush", status: 0x8004}, witness, false},
		{"no witness", answered, "", false},
		{"witness for another LBA", answered, strings.Replace(witness, "lba=2 ", "lba=3 ", 1), false},
		{"witness naming the other ineligible replica", answered, strings.Replace(witness, "peer r1 ", "peer r2 ", 1), true},
		{"witness naming the primary itself", answered, strings.Replace(witness, "peer r1 ", "peer r3 ", 1), false},
		{"witness naming no peer", answered, strings.Replace(witness, ": replication: peer r1 was not write-ack eligible", "", 1), false},
	} {
		err := quorumRefusal(tc.werr, tc.witness, 2, "r1", "r2")
		if (err == nil) != tc.ok {
			t.Errorf("%s: quorumRefusal = %v, want ok=%v", tc.name, err, tc.ok)
		}
	}
}
