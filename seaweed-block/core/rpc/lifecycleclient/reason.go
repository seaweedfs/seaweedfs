package lifecycleclient

import (
	"errors"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/status"
)

// Typed refusal reasons the master attaches to a gRPC status (an ErrorInfo
// detail in ErrorDomain), so a client decides by the reason, never by the
// message text.
const (
	ErrorDomain = "seaweed-block"
	// ReasonRestoreSourceNotOwn: a restore was refused because the snapshot
	// names chunks of a volume other than its source (a restore target's
	// snapshot cannot be restored again).
	ReasonRestoreSourceNotOwn = "RESTORE_SOURCE_NOT_OWN"
	// ReasonBinaryTooOld: the caller's binary does not read the cluster's
	// format level (its heartbeat's reads_level is below it), so the master
	// refuses it and gives it no work.
	ReasonBinaryTooOld = "BINARY_TOO_OLD"
	// ReasonFormatHostsTooOld: the format finalize was refused because a
	// process that holds a volume reports that it reads below the new level.
	ReasonFormatHostsTooOld = "FORMAT_HOSTS_TOO_OLD"
	// ReasonHostHoldsWork: a host retire was refused because the host still
	// holds a lease or an assignment for a volume.
	ReasonHostHoldsWork = "HOST_HOLDS_WORK"
	// ReasonSizeRequiresFormatLevel1: a new volume above 256 GiB was refused
	// because the cluster's format level is 0 (finalize the v1.1 format).
	ReasonSizeRequiresFormatLevel1 = "SIZE_REQUIRES_FORMAT_LEVEL_1"
	// ReasonHolderNotReleased: a volume delete was refused because the
	// volume's authority line has no recorded clean release (its holder has
	// not released it).
	ReasonHolderNotReleased = "HOLDER_NOT_RELEASED"
	// ReasonAttachedElsewhere: a CSI attach was refused because another node
	// has the volume. NodeMetadata in its metadata names that node.
	ReasonAttachedElsewhere = "ATTACHED_ELSEWHERE"
	// ReasonLifecycleStoreNotConfigured: a volume create was refused because
	// blockmaster runs without --lifecycle-store.
	ReasonLifecycleStoreNotConfigured = "LIFECYCLE_STORE_NOT_CONFIGURED"
	// ReasonVolumeIDReserved: a volume create was refused because a delete
	// reserved the name (admitted or committed); a deleted id is never reused.
	ReasonVolumeIDReserved = "VOLUME_ID_RESERVED"
	// ReasonReplicatedNeedsProductLoop: a replicated volume create was refused
	// because the lifecycle product loop is off, and only that loop binds and
	// promotes a replicated volume.
	ReasonReplicatedNeedsProductLoop = "REPLICATED_NEEDS_PRODUCT_LOOP"
	// ReasonReplicationFactorMismatch: a replicated volume create was refused
	// because its replication factor differs from the master's
	// --expected-slots-per-volume (one replicated factor per cluster).
	ReasonReplicationFactorMismatch = "REPLICATION_FACTOR_MISMATCH"
	// ReasonRestoreSourceNotReady: a restore was refused because its source
	// volume is not store-ready (unknown, or its store not yet created).
	ReasonRestoreSourceNotReady = "RESTORE_SOURCE_NOT_READY"
	// ReasonRestoreReplicatedUnsupported: a restore was refused because the
	// source or the target has more than one replica.
	ReasonRestoreReplicatedUnsupported = "RESTORE_REPLICATED_UNSUPPORTED"
	// ReasonRestoreSourceNamed: a restore (or fork) was refused because its
	// source is an object-named volume, whose snapshots restore does not read.
	ReasonRestoreSourceNamed = "RESTORE_SOURCE_NAMED"
)

// WithReason returns st with an ErrorInfo detail carrying reason in
// ErrorDomain; st unchanged if the detail cannot be attached.
func WithReason(st *status.Status, reason string) *status.Status {
	return WithReasonMetadata(st, reason, nil)
}

// WithReasonMetadata is WithReason with typed fields in the detail's
// metadata (for example one entry per refused host).
func WithReasonMetadata(st *status.Status, reason string, md map[string]string) *status.Status {
	if d, err := st.WithDetails(&errdetails.ErrorInfo{Reason: reason, Domain: ErrorDomain, Metadata: md}); err == nil {
		return d
	}
	return st
}

// Reason is the typed refusal reason in err's gRPC status (an ErrorInfo in
// ErrorDomain), or "" when it carries none. err may be wrapped.
func Reason(err error) string {
	reason, _ := ReasonDetail(err)
	return reason
}

// ReasonDetail is Reason with the detail's metadata (nil when none).
func ReasonDetail(err error) (string, map[string]string) {
	var se interface{ GRPCStatus() *status.Status }
	if !errors.As(err, &se) {
		return "", nil
	}
	for _, d := range se.GRPCStatus().Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.GetDomain() == ErrorDomain {
			return info.GetReason(), info.GetMetadata()
		}
	}
	return "", nil
}

// HostMetadataPrefix keys one refused host in a reason's metadata:
// "host.<server id>" maps to what that host reported.
const HostMetadataPrefix = "host."

// UnconfirmedMetadataPrefix keys one host a format finalize could not
// confirm and did not block on: "unconfirmed.<server id>" maps to why.
const UnconfirmedMetadataPrefix = "unconfirmed."

// NodeMetadata keys the CSI node that has the volume in a reason's metadata.
const NodeMetadata = "node"

// VolumeMetadataPrefix keys one volume in a reason's metadata:
// "volume.<volume id>" maps to the host that holds it.
const VolumeMetadataPrefix = "volume."
