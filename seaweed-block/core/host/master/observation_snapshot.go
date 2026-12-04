package master

import (
	"encoding/hex"
	"fmt"
	"net"
	"sort"
	"strings"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/internal/buildinfo"
)

// ObservationSnapshot returns a read-only, operator-facing view of the
// master's current lifecycle, authority, and heartbeat facts. It does not
// mutate lifecycle stores, authority publisher state, observation state, or
// Kubernetes.
func (h *Host) ObservationSnapshot(now time.Time) ops.ClusterEvidence {
	cluster := ops.NewClusterEvidence(now)
	cluster.ProductRevision = buildinfo.Revision()
	snapshot, ok := h.LifecycleSnapshot()
	if !ok {
		return cluster
	}

	cluster.Nodes = observationNodes(snapshot.Nodes, snapshot.Placements, h.lastHeartbeat)
	cluster.Volumes = h.observationVolumes(snapshot)
	waits := h.grantWaits(now)
	for i := range cluster.Nodes {
		node := cluster.Nodes[i].NodeName
		nodeWaits := waits[node]
		if !h.awaitingFirstReport(node) && len(nodeWaits) == 0 {
			continue
		}
		// Info while the node is idle or its placed volumes wait within their
		// startup window; a warning (the cluster degraded) once one has waited
		// for its grant past the window (r2.877). Each wait is shown, before
		// it is late too.
		severity := "info"
		message := fmt.Sprintf("awaiting report: no grant to a process of this node before its own report (cluster format level %d)", h.formatLevel())
		if len(nodeWaits) > 0 {
			window := h.grantStartupWindow()
			parts := make([]string, 0, len(nodeWaits))
			for _, w := range nodeWaits {
				state := "within"
				if w.late {
					state, severity = "past", "warning"
				}
				parts = append(parts, fmt.Sprintf("%s (waiting %s, %s the %s startup window)", w.volume, w.waited.Round(time.Second), state, window))
			}
			message += "; placed volumes waiting for their grant: " + strings.Join(parts, ", ")
		}
		cluster.Nodes[i].Conditions = append(cluster.Nodes[i].Conditions, ops.ObservationCondition{
			Type: "FormatLevel", Status: "AwaitingReport", Reason: "awaiting_first_report", Severity: severity, Message: message,
		})
	}
	if h.cfg.EphemeralLauncherState {
		cluster.Conditions = append(cluster.Conditions, ops.ObservationCondition{
			Type: "StatePersistence", Status: "Ephemeral", Reason: "ephemeral_restart_persistence", Severity: "warning",
			Message: EphemeralStateMessage,
		})
	}
	cluster.Events = h.events.list("")
	cluster.Status = clusterStatus(cluster.Volumes, cluster.Nodes)
	return cluster
}

// EphemeralStateMessage is the one sentence every surface of ephemeral
// restart persistence says.
const EphemeralStateMessage = "ephemeral restart persistence loses all data whenever a holder pod restarts"

// lastHeartbeat is the time of serverID's newest heartbeat the observation
// store accepted.
func (h *Host) lastHeartbeat(serverID string) (time.Time, bool) {
	if h.obs == nil || h.obs.Store() == nil {
		return time.Time{}, false
	}
	return h.obs.Store().LatestObservedAt(serverID)
}

// observationNodes reports each registered node with its newest heartbeat;
// a node registration's SeenAt (set when it registered, so frozen across a
// master restart) is the fallback only when no heartbeat is held.
func observationNodes(nodes []lifecycle.NodeRegistration, placements []lifecycle.PlacementIntent, lastHeartbeat func(string) (time.Time, bool)) []ops.NodeEvidence {
	replicaCounts := map[string]int{}
	for _, placement := range placements {
		for _, slot := range placement.Slots {
			if slot.ServerID != "" {
				replicaCounts[slot.ServerID]++
			}
		}
	}
	out := make([]ops.NodeEvidence, 0, len(nodes))
	for _, node := range nodes {
		managementIP := node.Labels[lifecycle.ManagementIPLabel]
		if managementIP == "" {
			managementIP = hostFromAddr(firstNonEmpty(node.DataAddr, node.Addr))
		}
		out = append(out, ops.NodeEvidence{
			NodeName:             node.ServerID,
			KubernetesNode:       node.Labels[lifecycle.KubernetesNodeNameLabel],
			InternalIP:           managementIP,
			FrontendIP:           node.Labels[lifecycle.FrontendIPLabel],
			FrontendNetworkClass: node.Labels[lifecycle.FrontendNetworkClassLabel],
			Schedulable:          true,
			Ready:                true,
			LastHeartbeatAt:      nodeHeartbeat(node, lastHeartbeat),
			ReplicaCount:         replicaCounts[node.ServerID],
		})
	}
	sort.SliceStable(out, func(i, j int) bool {
		return out[i].NodeName < out[j].NodeName
	})
	return out
}

func (h *Host) observationVolumes(snapshot LifecycleSnapshot) []ops.VolumeEvidence {
	records := map[string]lifecycle.VolumeRecord{}
	for _, rec := range snapshot.Volumes {
		records[rec.Spec.VolumeID] = rec
	}
	placements := map[string]lifecycle.PlacementIntent{}
	for _, placement := range snapshot.Placements {
		placements[placement.VolumeID] = placement
	}

	ids := make(map[string]struct{})
	for id := range records {
		ids[id] = struct{}{}
	}
	for id := range placements {
		ids[id] = struct{}{}
	}
	for _, v := range h.topo.Volumes {
		// Retirement removes the volume record last. Static topology must
		// not resurrect its row while the permanent tombstone remains.
		_, recorded := records[v.VolumeID]
		_, placed := placements[v.VolumeID]
		if !recorded && !placed && h.lifecycle.Deletions.CommittedSnapshot(v.VolumeID) {
			continue
		}
		ids[v.VolumeID] = struct{}{}
	}

	ordered := make([]string, 0, len(ids))
	for id := range ids {
		ordered = append(ordered, id)
	}
	sort.Strings(ordered)

	out := make([]ops.VolumeEvidence, 0, len(ordered))
	for _, id := range ordered {
		out = append(out, h.observationVolume(id, records[id], placements[id]))
	}
	return out
}

func (h *Host) observationVolume(volumeID string, rec lifecycle.VolumeRecord, placement lifecycle.PlacementIntent) ops.VolumeEvidence {
	if h.lifecycle.Deletions.CommittedSnapshot(volumeID) {
		// A committed delete closes grants permanently. Even before the
		// paced HEAD reader catches up, the old stop ACK is no cure to attach.
		return ops.VolumeEvidence{VolumeID: volumeID, Status: ops.ObservationStatusDeleting, Reason: "deletion_reserved", Conditions: []ops.ObservationCondition{{Type: "Deleting", Status: "true", Severity: "info", Reason: "deletion_reserved", Message: "delete committed; awaiting metadata retirement"}}}
	}
	rf := rec.Spec.ReplicationFactor
	if rf == 0 {
		rf = placement.DesiredRF
	}
	volume := ops.VolumeEvidence{
		VolumeID:          volumeID,
		Namespace:         rec.Spec.PVCNamespace,
		PVCName:           rec.Spec.PVCName,
		PVName:            rec.Spec.PVName,
		ReplicationFactor: rf,
		DesiredReplicas:   desiredReplicaCount(rf, placement),
		Status:            ops.ObservationStatusOK,
	}

	line, hasLine := h.Publisher().VolumeAuthorityLine(volumeID)
	if hasLine && line.Assigned {
		volume.PrimaryReplica = line.ReplicaID
		volume.Epoch = line.Epoch
		volume.EndpointVersion = line.EndpointVersion
	}

	replicas := h.observationReplicas(volumeID, placement, line, hasLine)
	volume.Replicas = replicas
	volume.ObservedReplicas = countObservedReplicas(replicas)
	if volume.PrimaryReplica != "" {
		// the server on the authority line (issued holder), not placement (INV-AUTH-HOLDER-IDENTITY-001)
		volume.PrimaryNode = h.workspaceSourceHost(volumeID, line.ReplicaID, line.Epoch)
		volume.PublishTarget = publishTargetForReplica(replicas, volume.PrimaryReplica)
	}

	if volume.PrimaryReplica != "" {
		primary, ok := replicaEvidenceByID(replicas, volume.PrimaryReplica)
		if !ok || !primary.Observed {
			if volume.Status == ops.ObservationStatusOK {
				volume.Status = ops.ObservationStatusDegraded
				volume.Reason = ops.ReasonStatusEndpointUnreachable
			}
			volume.Conditions = append(volume.Conditions, ops.ObservationCondition{
				Type:     "PrimaryReady",
				Status:   "false",
				Reason:   ops.ReasonStatusEndpointUnreachable,
				Severity: "warning",
				Message:  "published primary has no fresh readiness observation",
			})
		} else if !primary.CandidateReady {
			reason := primary.CandidateReadyReason
			if reason == "" {
				reason = ops.ReasonNoPromotionReadyCandidate
			}
			if volume.Status == ops.ObservationStatusOK {
				volume.Status = ops.ObservationStatusDegraded
				volume.Reason = reason
			}
			volume.Conditions = append(volume.Conditions, ops.ObservationCondition{
				Type:     "PrimaryReady",
				Status:   "false",
				Reason:   reason,
				Severity: "warning",
				Message:  "published primary has not confirmed local readiness",
			})
		}
	}

	if volume.DesiredReplicas > 0 && volume.ObservedReplicas < volume.DesiredReplicas {
		volume.Status = ops.ObservationStatusDegraded
		volume.Reason = ops.ReasonObservedReplicasBelowDesired
		volume.Conditions = append(volume.Conditions, ops.ObservationCondition{
			Type:     "ReplicasObserved",
			Status:   "false",
			Reason:   ops.ReasonObservedReplicasBelowDesired,
			Severity: "warning",
			Message:  fmt.Sprintf("observed %d of %d desired replicas", volume.ObservedReplicas, volume.DesiredReplicas),
		})
	}
	if h.attest != nil {
		// A condition only: the wait is a normal step of creating a volume,
		// not a degradation (the primary's own status says it serves nothing).
		if waiting, initial := h.attest.awaited(volumeID, h.replicaSlotsFor(volumeID)); waiting > 0 {
			volume.Conditions = append(volume.Conditions, ops.ObservationCondition{
				Type:     "ReplicaStoresAttested",
				Status:   "false",
				Reason:   ops.ReasonAwaitingReplicaAttestations,
				Severity: "info",
				Message:  fmt.Sprintf("creating: waiting for replica attestations (%d of %d)", initial-waiting, initial),
			})
		}
	}
	if !hasLine || !line.Assigned {
		if volume.Status == ops.ObservationStatusOK {
			volume.Status = ops.ObservationStatusDegraded
			volume.Reason = ops.ReasonNoPromotionReadyCandidate
		}
		volume.Conditions = append(volume.Conditions, ops.ObservationCondition{
			Type:     "PrimaryAssigned",
			Status:   "false",
			Reason:   ops.ReasonNoPromotionReadyCandidate,
			Severity: "warning",
			Message:  "master has no published primary for this volume",
		})
	}
	volume.Conditions = append(volume.Conditions, h.formatTooOldConditions(volumeID, placement, line, hasLine)...)
	if unsupported, ok := h.Controller().LastUnsupported(volumeID); ok {
		volume.Status = ops.ObservationStatusBlocked
		volume.Reason = unsupported.Reason
		volume.Conditions = append(volume.Conditions, ops.ObservationCondition{
			Type:     "AuthoritySupported",
			Status:   "false",
			Reason:   unsupported.Reason,
			Severity: "error",
			Message:  "authority controller rejected the latest observed topology",
		})
	}
	if hasLine && line.Assigned && h.stoppedCleanly(volumeID, line) {
		volume.Status = ops.ObservationStatusStopped
		volume.Reason = ops.ReasonStoppedCleanly
		volume.Conditions = append(volume.Conditions, ops.ObservationCondition{
			Type:     "Stopped",
			Status:   "true",
			Reason:   ops.ReasonStoppedCleanly,
			Severity: "info",
			Message:  "stopped: its holder released the lease cleanly; attach it to serve it again",
		})
	}
	return volume
}

// stoppedCleanly reports a volume stopped on purpose, from the master's own
// lease record: the revocation ACK recorded for the line's holder at its
// epoch (accepted only for a detached HEAD within the lease, and cleared by
// the next move). A lease that ended by expiry or a forced move has no such
// ACK. Missing slot observations are expected then; any other unsupported
// topology still blocks.
func (h *Host) stoppedCleanly(volumeID string, line authority.AuthorityBasis) bool {
	ws := h.Publisher().WorkspaceState(volumeID)
	if ws == nil || ws.Ack == nil || ws.Ack.Epoch != line.Epoch || ws.Ack.ReplicaID != line.ReplicaID {
		return false
	}
	if unsupported, ok := h.Controller().LastUnsupported(volumeID); ok && !unsupportedReasonsAllowPromotionProbe(strings.Split(unsupported.Reason, ",")) {
		return false
	}
	return true
}

// formatTooOldConditions names, at format level 1 and above, each server
// holding volumeID (placement, authority line, topology) whose process for
// it reads below the level: the grant gate refuses it (binary_too_old), and
// its holder only sees no assignment.
func (h *Host) formatTooOldConditions(volumeID string, placement lifecycle.PlacementIntent, line authority.AuthorityBasis, hasLine bool) []ops.ObservationCondition {
	level := h.formatLevel()
	if level == 0 {
		return nil
	}
	servers := map[string]bool{}
	for _, slot := range placement.Slots {
		servers[slot.ServerID] = true
	}
	if hasLine && line.Assigned {
		servers[h.workspaceSourceHost(volumeID, line.ReplicaID, line.Epoch)] = true
	}
	for _, v := range h.topo.Volumes {
		if v.VolumeID == volumeID {
			for _, slot := range v.Slots {
				servers[slot.ServerID] = true
			}
		}
	}
	ids := make([]string, 0, len(servers))
	for s := range servers {
		if s != "" {
			ids = append(ids, s)
		}
	}
	sort.Strings(ids)
	var out []ops.ObservationCondition
	for _, s := range ids {
		if reads, ok := h.reads.entry(s, volumeID, h.servedBy(s)); ok && reads < level {
			out = append(out, ops.ObservationCondition{
				Type:     "HolderReadsFormat",
				Status:   "false",
				Reason:   ops.ReasonBinaryTooOld,
				Severity: "error",
				Message:  fmt.Sprintf("node %s's process for this volume reads format level %d; the cluster's format level is %d: no grant (binary_too_old)", s, reads, level),
			})
		}
	}
	return out
}

func (h *Host) observationReplicas(volumeID string, placement lifecycle.PlacementIntent, line authority.AuthorityBasis, hasLine bool) []ops.ReplicaEvidence {
	slots := placement.Slots
	if len(slots) == 0 {
		for _, v := range h.topo.Volumes {
			if v.VolumeID != volumeID {
				continue
			}
			for _, slot := range v.Slots {
				slots = append(slots, lifecycle.PlacementSlotIntent{
					ServerID:  slot.ServerID,
					ReplicaID: slot.ReplicaID,
					Source:    lifecycle.PlacementSourceExistingReplica,
				})
			}
		}
	}
	out := make([]ops.ReplicaEvidence, 0, len(slots))
	for _, slot := range slots {
		replicaID := slot.ReplicaID
		if replicaID == "" {
			replicaID = "unknown"
		}
		replica := ops.ReplicaEvidence{
			ReplicaID:       replicaID,
			ServerID:        slot.ServerID,
			KubernetesNode:  slot.ServerID,
			Role:            "unknown",
			ReplicationRole: "unavailable",
		}
		if id, ok := h.AttestedStore(volumeID, replicaID); ok {
			replica.StoreAttested, replica.StoreID = true, hex.EncodeToString(id[:])
		}
		if hasLine && line.Assigned && replicaID == line.ReplicaID {
			replica.Role = "primary"
			replica.ReplicationRole = "primary"
		}
		fact, ok := h.ObservationHost().Store().SlotFact(volumeID, replicaID)
		if hasLine && line.Assigned && replicaID == line.ReplicaID {
			// the whole primary row is the line's server: its identity, evidence and frontend
			// (INV-AUTH-HOLDER-IDENTITY-001); never placement's server carrying the holder's frontend
			var holder string
			holder, fact, ok = h.holderSlotFact(volumeID, replicaID, line.Epoch)
			replica.ServerID, replica.KubernetesNode = holder, holder
		}
		if ok {
			replica.Observed = true
			replica.CandidateReady = fact.ReadyForPrimary
			replica.CandidateReadyReason = candidateReason(fact.ReadyForPrimary)
			if replica.Role != "primary" {
				if fact.ReadyForPrimary {
					replica.Role = "candidate"
					replica.ReplicationRole = "replica_ready"
				} else {
					replica.ReplicationRole = "not_ready"
				}
			}
			if len(fact.Frontends) > 0 {
				replica.FrontendProtocol = fact.Frontends[0].Protocol
				replica.FrontendTransport = fact.Frontends[0].Transport
				replica.FrontendAddr = fact.Frontends[0].Addr
				replica.FrontendNQN = fact.Frontends[0].NQN
				replica.FrontendNSID = fact.Frontends[0].NSID
			}
		} else {
			replica.CandidateReadyReason = ops.ReasonStatusEndpointUnreachable
			replica.Conditions = append(replica.Conditions, ops.ObservationCondition{
				Type:     "ReplicaObserved",
				Status:   "false",
				Reason:   ops.ReasonStatusEndpointUnreachable,
				Severity: "warning",
				Message:  "no fresh heartbeat observation for this placement slot",
			})
		}
		out = append(out, replica)
	}
	sort.SliceStable(out, func(i, j int) bool {
		return out[i].ReplicaID < out[j].ReplicaID
	})
	return out
}

func clusterStatus(volumes []ops.VolumeEvidence, nodes []ops.NodeEvidence) string {
	status := ops.ObservationStatusOK
	for _, node := range nodes {
		for _, condition := range node.Conditions {
			if condition.Severity == "error" {
				return ops.ObservationStatusBlocked
			}
			if condition.Severity == "warning" {
				status = ops.ObservationStatusDegraded
			}
		}
	}
	for _, volume := range volumes {
		switch volume.Status {
		case ops.ObservationStatusBlocked, ops.ObservationStatusInvalid:
			return ops.ObservationStatusBlocked
		case ops.ObservationStatusDegraded, ops.ObservationStatusRecovering, ops.ObservationStatusUnavailable:
			status = ops.ObservationStatusDegraded
		}
	}
	return status
}

func desiredReplicaCount(rf int, placement lifecycle.PlacementIntent) int {
	if placement.DesiredRF > 0 {
		return placement.DesiredRF
	}
	if len(placement.Slots) > 0 {
		return len(placement.Slots)
	}
	return rf
}

func countObservedReplicas(replicas []ops.ReplicaEvidence) int {
	n := 0
	for _, replica := range replicas {
		if replica.Observed {
			n++
		}
	}
	return n
}

func serverForReplica(placement lifecycle.PlacementIntent, replicaID string) string {
	for _, slot := range placement.Slots {
		if slot.ReplicaID == replicaID {
			return slot.ServerID
		}
	}
	return ""
}

func publishTargetForReplica(replicas []ops.ReplicaEvidence, replicaID string) string {
	for _, replica := range replicas {
		if replica.ReplicaID == replicaID {
			return replica.FrontendAddr
		}
	}
	return ""
}

func replicaEvidenceByID(replicas []ops.ReplicaEvidence, replicaID string) (ops.ReplicaEvidence, bool) {
	for _, replica := range replicas {
		if replica.ReplicaID == replicaID {
			return replica, true
		}
	}
	return ops.ReplicaEvidence{}, false
}

func candidateReason(ready bool) string {
	if ready {
		return ops.ReasonCandidateCoversRequiredFrontier
	}
	return ops.ReasonNoPromotionReadyCandidate
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func hostFromAddr(addr string) string {
	if addr == "" {
		return ""
	}
	host, _, err := net.SplitHostPort(addr)
	if err == nil {
		return host
	}
	return addr
}

func nodeHeartbeat(node lifecycle.NodeRegistration, lastHeartbeat func(string) (time.Time, bool)) time.Time {
	if lastHeartbeat != nil {
		if at, ok := lastHeartbeat(node.ServerID); ok && at.After(node.SeenAt) {
			return at
		}
	}
	return node.SeenAt
}
