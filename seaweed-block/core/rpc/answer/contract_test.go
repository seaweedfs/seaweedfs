package answer_test

import (
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

// The same produced failures traverse every command-family wire contract.
// Exit compatibility is explicit here, independently of the registry builder.
func TestCommandFamilyTransportGrid(t *testing.T) {
	for _, row := range []struct {
		name    string
		produce func(*testing.T) error
	}{
		{"dial-refused", refusedDial},
		{"reset-after-write", resetConnection},
		{"dns", failedDNS},
		{"read-timeout", readTimeout},
	} {
		err := row.produce(t)
		kind, listed := answer.ErrorKind(err)
		if err == nil || !listed {
			t.Fatalf("%s did not produce a listed failure: %v", row.name, err)
		}
		for _, family := range []struct {
			contract         answer.Contract
			unsent, possible int
		}{
			{answer.Chunk, 75, 3}, {answer.ChunkVerify, 75, 1}, {answer.Workspace, 75, 3},
			{answer.VolumeCreate, 75, 75}, {answer.VolumeResolve, 75, 75},
			{answer.Cluster, 75, 3}, {answer.Restore, 75, 3}, {answer.Failover, 3, 3},
			{answer.VolumeJob, 75, 3}, {answer.VolumeStop, 75, 3}, {answer.VolumePlacement, 75, 3}, {answer.Shell, 75, 3}, {answer.Ops, 75, 3},
		} {
			t.Run(string(family.contract)+"/"+row.name, func(t *testing.T) {
				for _, phase := range []answer.Phase{answer.Unsent, answer.PossiblyAdmitted} {
					got, check := answer.Lookup(phase, answer.ForContract(family.contract, kind))
					code, rule, exit := "remote_unavailable", answer.Resend, family.unsent
					if phase == answer.PossiblyAdmitted {
						code, rule, exit = "outcome_unknown", answer.Recover, family.possible
						if family.contract == answer.ChunkVerify {
							rule = answer.Resend
						}
					}
					if check != nil || got.Code != code || !got.Retryable || (got.Retry != rule && family.contract != answer.Failover) || got.Exit != exit || got.Cure == "" {
						t.Fatalf("phase=%s policy=%+v check=%v", phase, got, check)
					}
				}
				if _, check := answer.Lookup(answer.Unsent, answer.ForContract(family.contract, answer.Kind{Name: "unlisted"})); check == nil {
					t.Fatal("an unlisted family row passed the table check")
				}
			})
		}
	}
}

// The platform fixture reserves a destination that cannot gain a listener
// between setup and dialing; assert the native refusal rather than its text.

func refusedDial(t *testing.T) error {
	t.Helper()
	conn, err := net.DialTimeout("tcp", refusedTCPAddress(t), 5*time.Second)
	if conn != nil {
		conn.Close()
	}
	if !isRefusedDial(err) {
		t.Fatalf("fixture did not produce a refused TCP dial: %v", err)
	}
	return err
}
