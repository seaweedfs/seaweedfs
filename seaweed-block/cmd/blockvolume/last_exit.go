package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

// exitDiagnosticBudget is shared by the record and final line, starting at
// the decision. Diagnostics never extend shutdown or change its selected code.
const exitDiagnosticBudget = time.Second

// Limit retained remote error text independently of the cure and I/O budget.
const exitDiagnosticCauseBytes = 1024

func boundedExitCause(cause string) string {
	if len(cause) > exitDiagnosticCauseBytes {
		cause = cause[:exitDiagnosticCauseBytes]
	}
	return strings.ToValidUTF8(cause, "")
}

// A reason belongs to exactly one status class. released distinguishes the
// successful ACK closeout from a permanent revoked refusal.
var holderExitReasons = map[string]int{
	"completed": 0, "signal": 0, "released": 0, "named_detached": 0,
	"invalid_arguments": 2, "invalid_logging": 2,
	"profile_start_failed": 1, "master_tls_failed": 1, "host_open_failed": 1,
	"status_start_failed": 1, "provider_open_failed": 1, "replica_floor_failed": 1,
	"storage_open_failed": 1, "replication_store_missing": 1,
	"replication_profile_failed": 1, "peer_hook_failed": 1,
	"probe_config_failed": 1, "probe_start_failed": 1, "replica_listener_failed": 1,
	"replication_publish_failed": 1,
	"frontend_geometry_failed":   1, "iscsi_start_failed": 1,
	"rdma_preflight_failed": 1, "nvme_start_failed": 1, "ublk_start_failed": 1,
	"rdma_port_conflict":              1,
	"rdma_subsystem_conflict":         1,
	"rdma_bind_address_unassigned":    1,
	"rdma_target_permission_denied":   1,
	"rdma_target_start_failed":        1,
	"nvmet_rdma_module_not_loaded":    1,
	"nbd_module_not_loaded":           1,
	"rdma_device_missing":             1,
	"rdma_bind_address_invalid":       1,
	"configfs_missing":                1,
	"nvme_rdma_transport_unsupported": 1,
	"nvme_rdma_listener_disabled":     1,
	"host_close_failed":               1, "process_failed": 1,
	"named_open_failed": 1, "named_store_unavailable": 75, "named_local_copy_unknown": 75, "named_open_refused": 78,
	"stop_covered": 0, "stop_not_committed": 75, "stop_outcome_unknown": 75,
	"master_too_old": 75, "master_unreachable": 75, "store_record_unreadable": 75, "volume_not_listed": 75,
	"revoke_ack_unconfirmed": 75, "lease_expired": 75, "assignment_timeout": 75, "opening_stopped": 75, "opening_refused": 78, "binding_lost": 75,
	"named_record_absent":       75,
	"wish_unknown":              75,
	"guard_unknown":             75,
	"restart_note_stuck":        75,
	"wish_changed":              78,
	"wish_not_understood":       78,
	"unclean_end":               78,
	"started_by_hand":           78,
	"disk_refused":              78,
	"disk_unknown":              75,
	"store_sync_unknown":        75,
	"store_not_synced":          78,
	"volume_record_unavailable": 75, "remote_full": 75,
	"startup_probe_timeout": 75, "remote_unavailable": 75,
	"store_format_newer": 78, "store_lost": 78, "superseded": 78,
	"head_fenced": 78, "layout_identity_mismatch": 78, "head_newer_version": 78,
	"moved": 78, "deleted": 78, "geometry_refused": 78, "missing_local_root": 78,
	"revoked": 79, "durability_unknown": 74,
	"disk_fault_held": 74, "not_clean": 75, "held": 78, "hold_unknown": 75,
}

type holderExitFacts struct {
	VolumeID       string `json:"volume_id,omitempty"`
	ReplicaID      string `json:"replica_id,omitempty"`
	ServerID       string `json:"server_id,omitempty"`
	LayoutID       string `json:"layout_id,omitempty"`
	PID            int    `json:"pid"`
	WorkspaceLease bool   `json:"workspace_lease"`
	Generation     uint64 `json:"generation,omitempty"`
	Superseded     bool   `json:"superseded,omitempty"`
	Epoch          uint64 `json:"epoch,omitempty"`
	HeadFenced     bool   `json:"head_fenced,omitempty"`
	AdmissionRead  bool   `json:"admission_read,omitempty"`
	LocalStore     bool   `json:"local_store_present,omitempty"`
	RecordListed   bool   `json:"master_record_listed,omitempty"`
	CreationEnded  bool   `json:"creation_ended,omitempty"`
	MasterError    string `json:"master_error_class,omitempty"`
	Cause          string `json:"cause,omitempty"`
	ACKConfirmed   bool   `json:"revoke_ack_confirmed,omitempty"`
	// Which run of a wish's number this was. Only with --wish.
	WishNumber   uint64 `json:"wish_number,omitempty"`
	BootID       string `json:"boot_id,omitempty"`
	InvocationID string `json:"invocation_id,omitempty"`
	// GuardRemains: the close was clean, but no start of this boot is let in.
	GuardRemains bool `json:"guard_remains,omitempty"`
}

type holderExitRecord struct {
	Version   int             `json:"version"`
	Code      int             `json:"code"`
	Reason    string          `json:"reason"`
	Detail    string          `json:"detail"`
	Facts     holderExitFacts `json:"facts"`
	DecidedAt time.Time       `json:"decided_at"`
}

func lastExitPath(f flags) string {
	if byHand, _ := f.byHand(); byHand {
		return "" // the record there is of a run that `sw-block host` started
	}
	if f.disk != nil {
		f.durableRoot = f.disk.exitDir()
	}
	if f.durableRoot == "" {
		return "" // nonpersistent holders have only the parseable final line
	}
	if f.volumeID == "" {
		return filepath.Join(f.durableRoot, ".last-exit.json") // argument failure before a volume is known
	}
	if f.volumeID == "." || f.volumeID == ".." || strings.ContainsAny(f.volumeID, "/\\") {
		return "" // invalid arguments must never create a diagnostic outside the supplied root
	}
	digest := sha256.Sum256([]byte(f.volumeID))
	return filepath.Join(f.durableRoot, ".last-exit-"+hex.EncodeToString(digest[:16])+".json")
}

// This diagnostic file is never read by startup, and is deliberately not
// synced. Absence after a crash means no record, not an inferred exit reason.
func writeLastExit(path string, data []byte, deadline time.Time) error {
	if path == "" {
		return nil
	}
	if !time.Now().Before(deadline) {
		return fmt.Errorf("last-exit diagnostic deadline")
	}
	temp, err := os.CreateTemp(filepath.Dir(path), ".last-exit-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	if _, err = temp.Write(data); err != nil {
		_ = temp.Close()
		return err
	}
	if err = temp.Close(); err != nil {
		return err
	}
	if !time.Now().Before(deadline) {
		return fmt.Errorf("last-exit diagnostic deadline")
	}
	return os.Rename(temp.Name(), path)
}

// Both I/O workers are independent of the owner and of each other. Even an
// uninterruptible filesystem call or a full stderr pipe cannot hold the exit.
func beginExitDiagnostics(f flags, out workspaceExit, stderr io.Writer) <-chan struct{} {
	return beginExitDiagnosticsUsing(f, out, stderr, writeLastExit)
}

func beginExitDiagnosticsUsing(f flags, out workspaceExit, stderr io.Writer, write func(string, []byte, time.Time) error) <-chan struct{} {
	stderr = diagnosticOutput(stderr)
	done := make(chan struct{})
	decided := time.Now()
	deadline := decided.Add(exitDiagnosticBudget)
	var reported atomic.Bool
	reportFailure := func(err error) <-chan struct{} {
		finished := make(chan struct{})
		if !reported.CompareAndSwap(false, true) {
			close(finished)
			return finished
		}
		go func() {
			defer close(finished)
			fmt.Fprintf(stderr, "blockvolume: last-exit record unavailable: %v\n", err)
		}()
		return finished
	}
	go func() {
		defer close(done)
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		completed := make(chan struct{})
		go func() {
			defer close(completed)
			reason := out.reason
			if out.code == 0 && reason == "revoked" {
				reason = "released"
			}
			registeredCode, registered := holderExitReasons[reason]
			invalidReason := !registered || registeredCode != out.code
			originalReason := reason
			if invalidReason {
				reason = "unregistered"
			}
			facts := out.facts
			facts.Cause = boundedExitCause(facts.Cause)
			facts.VolumeID, facts.ReplicaID = f.volumeID, f.replicaID
			facts.ServerID, facts.LayoutID = f.serverID, f.layoutID
			facts.PID, facts.WorkspaceLease = os.Getpid(), f.workspaceLease
			if f.wishFile != "" {
				boot, _ := os.ReadFile("/proc/sys/kernel/random/boot_id")
				facts.WishNumber, facts.BootID, facts.InvocationID = f.wishNumber, strings.TrimSpace(string(boot)), os.Getenv("INVOCATION_ID")
			}
			detail := namedRestoreExitDetail(f, out.detail) // a restore's arguments, once, for the record and the final line
			record := holderExitRecord{Version: 1, Code: out.code, Reason: reason, Detail: detail, Facts: facts, DecidedAt: decided}
			data, err := json.Marshal(record)
			if err != nil {
				<-reportFailure(err)
				return
			}
			data = append(data, '\n')
			written := make(chan error, 1)
			logged := make(chan error, 1)
			var diagnostic <-chan struct{}
			go func() { written <- write(lastExitPath(f), data, deadline) }()
			go func() {
				if invalidReason {
					fmt.Fprintf(stderr, "blockvolume: ERROR unregistered exit reason %q for status=%d\n", originalReason, out.code)
				}
				if out.output != "" {
					fmt.Fprint(stderr, out.output)
				}
				// Retain the journal prefix; record= carries the file's exact JSON.
				_, err := fmt.Fprintf(stderr, "blockvolume: exiting status=%d reason=%s cure=%q cause=%q record=%s", out.code, reason, detail, facts.Cause, data)
				logged <- err
			}()
			for written != nil || logged != nil || diagnostic != nil {
				select {
				case err := <-written:
					written = nil
					if err != nil {
						diagnostic = reportFailure(err)
					}
				case err := <-logged:
					logged = nil
					if err != nil {
						diagnostic = reportFailure(err)
					}
				case <-diagnostic:
					diagnostic = nil
				}
			}
		}()
		select {
		case <-completed:
		case <-timer.C:
			reportFailure(fmt.Errorf("exit diagnostic deadline; record or final line unavailable"))
		}
	}()
	return done
}

func exitWithDiagnostics(f flags, out workspaceExit) {
	signal.Ignore(syscall.SIGPIPE)
	<-beginExitDiagnostics(f, out, os.Stderr)
	os.Exit(out.code)
}

func geometryExitReason(code int) string {
	if code == exitWorkspaceRetry {
		return "volume_record_unavailable"
	}
	return "geometry_refused"
}

// Successful parses retain their notices without letting an undrained sink
// hold startup. Failed parses use the exit decision's existing budget instead.
func writeBoundedParserOutput(text string) {
	if text == "" {
		return
	}
	done := make(chan struct{})
	go func() { defer close(done); fmt.Fprint(diagnosticOutput(os.Stderr), text) }()
	timer := time.NewTimer(exitDiagnosticBudget)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
	}
}
