package ops

import (
	"path/filepath"
	"testing"
	"time"
)

func TestDeleteSafety_UntimedCleanupCannotProveFreshness(t *testing.T) {
	now := time.Date(2026, 11, 17, 0, 0, 0, 0, time.UTC)
	for _, tt := range []struct {
		name                    string
		cleanupAt, evaluationAt time.Time
	}{
		{"cleanup_time_missing", time.Time{}, now},
		{"evaluation_time_missing", now, time.Time{}},
		{"both_times_missing", time.Time{}, time.Time{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			decision := EvaluateSwBlockVolumeDeleteSafety(SwBlockVolumeDeleteSafetyFacts{
				DeleteRequested: true, FinalizerPresent: true, ObservedAt: tt.evaluationAt, MaxEvidenceAge: 15 * time.Minute,
				Cleanup: &CleanupEvidence{Status: ObservationStatusOK, ObservedAt: tt.cleanupAt, EvidenceRef: "cleanup-summary.txt"},
			})
			if decision.FinalizerReleaseAllowed || decision.Decision != ManagedVolumeActionDecisionUnknown {
				t.Fatalf("missing timestamp accepted as fresh: %+v; require UNKNOWN and no finalizer release", decision)
			}
			if decision.Reason != ReasonCleanupEvidenceStale || !stringSliceContains(decision.MissingFacts, "cleanup.freshness") || decision.SafeNextAction != ManagedVolumeActionVerifyCleanup {
				t.Fatalf("missing freshness must request cleanup verification: %+v", decision)
			}
		})
	}
}

// Exercise the bundle reader used by the Kubernetes status projection, not just
// the evaluator: an absent timestamp must survive parsing as unknown freshness.
func TestObservationBundle_UntimedCleanupCannotReportReleasable(t *testing.T) {
	dir := t.TempDir()
	writeProductClusterEvidence(t, dir, []VolumeEvidence{{VolumeID: "pvc-untimed", Status: ObservationStatusOK}})
	mustWrite(t, filepath.Join(dir, ObservationCleanupSummaryArtifact), "cleanup_status=ok")
	mustWrite(t, filepath.Join(dir, ObservationDeleteSafetyArtifact), "volume_id=pvc-untimed\ndelete_requested=true\nfinalizer_present=true")
	cluster, err := BuildObservationFromBundle(ObservationBundleOptions{Dir: dir, VolumeID: "pvc-untimed"})
	if err != nil {
		t.Fatal(err)
	}
	managed := managedProjectionForVolume(cluster.ManagedVolumes, "pvc-untimed")
	if managed.DeleteSafety == nil || managed.DeleteSafety.FinalizerReleaseAllowed || managed.DeleteSafety.Decision != ManagedVolumeActionDecisionUnknown || managed.ReasonCode != ReasonCleanupEvidenceStale {
		t.Fatalf("untimed cleanup must project UNKNOWN, not releasable: %+v", managed)
	}
	snapshot := BuildOperatorFoundationSnapshot(cluster)
	if len(snapshot.Volumes) != 1 || snapshot.Volumes[0].Status.DeleteSafety == nil || snapshot.Volumes[0].Status.DeleteSafety.Decision != ManagedVolumeActionDecisionUnknown || snapshot.Volumes[0].Status.DeleteSafety.FinalizerReleaseAllowed {
		t.Fatalf("Kubernetes snapshot must retain UNKNOWN delete safety: %+v", snapshot.Volumes)
	}
}
