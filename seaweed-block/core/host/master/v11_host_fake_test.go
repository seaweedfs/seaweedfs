package master

import "github.com/seaweedfs/seaweed-block/core/authority"

// ingestV11 ingests obs as a v1.1 volume host's heartbeat delivers it: the
// facts, and the reads_level (1) of each slot's process, which the
// heartbeat carries and a direct ingest skips. A new cluster starts at
// format level 1 (r2.869), where a server with no reported level counts as
// old; the tests' fake hosts are v1.1 hosts unless a test says otherwise.
func ingestV11(h *Host, obs authority.Observation) error {
	server := obs.ServerID
	if len(obs.Slots) == 0 {
		h.reads.note(server, "", "", 1)
	}
	for _, s := range obs.Slots {
		process := s.Incarnation
		if process == "" {
			process = s.DataAddr
		}
		h.reads.note(server, s.VolumeID, process, 1)
	}
	return h.ObservationHost().Ingest(obs)
}
