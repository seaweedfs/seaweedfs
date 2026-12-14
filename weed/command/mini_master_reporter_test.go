package command

import "testing"

// A single-master mini names its embedded volume server only as the reporter
// whose inventory lifts the post-mint hold; it must not pin it as the only
// admitted one, or volume servers added to the mini are refused.
func TestMiniSingleMasterAdmitsOutsideVolumeServers(t *testing.T) {
	oldPeers, oldIp, oldPort := *miniMasterOptions.peers, *miniIp, *miniOptions.v.port
	oldExpected := miniMasterOptions.expectedReporterAddr
	defer func() {
		*miniMasterOptions.peers, *miniIp, *miniOptions.v.port = oldPeers, oldIp, oldPort
		miniMasterOptions.expectedReporterAddr = oldExpected
	}()
	*miniIp, *miniOptions.v.port = "10.0.0.1", 8080

	*miniMasterOptions.peers = "none"
	setMiniExpectedReporter()
	if miniMasterOptions.releaseAllocOnFirstReport || miniMasterOptions.singleReporterAddr != "" {
		t.Fatalf("single-master mini pins its embedded volume server: release=%v reporter=%q", miniMasterOptions.releaseAllocOnFirstReport, miniMasterOptions.singleReporterAddr)
	}
	if got := miniMasterOptions.expectedReporterAddr; got != "10.0.0.1:8080" {
		t.Fatalf("expected reporter = %q, want 10.0.0.1:8080", got)
	}

	*miniMasterOptions.peers = "10.0.0.1:9333,10.0.0.2:9333,10.0.0.3:9333"
	setMiniExpectedReporter()
	if got := miniMasterOptions.expectedReporterAddr; got != "" {
		t.Fatalf("multi-master mini kept expected reporter %q", got)
	}
}
