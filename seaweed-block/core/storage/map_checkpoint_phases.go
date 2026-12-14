package storage

import "time"

// MapCheckpointPhases describes the latest completed map preparation or
// publication. Intervals are disjoint nanoseconds; time held by the caller
// between prepare and publish is excluded. Error is empty on success.
type MapCheckpointPhases struct {
	AtNs               int64  `json:"atNs"`
	CaptureNs          int64  `json:"captureNs"`
	WALSyncNs          int64  `json:"walSyncNs"`
	ExtentSyncNs       int64  `json:"extentSyncNs"`
	PrepareNs          int64  `json:"prepareNs"`
	PublishNs          int64  `json:"publishNs"`
	TotalNs            int64  `json:"totalNs"`
	ComparedEntryPages uint64 `json:"comparedEntryPages"`
	WrittenPages       uint64 `json:"writtenPages"`
	Error              string `json:"error"`
}

// StoreStopPhases describes the first Close, including waits and cleanup on
// error. TotalNs also includes coordination not assigned to a named phase.
type StoreStopPhases struct {
	AtNs            int64  `json:"atNs"`
	TotalNs         int64  `json:"totalNs"`
	ChunkCloseNs    int64  `json:"chunkCloseNs"`
	LifecycleWaitNs int64  `json:"lifecycleWaitNs"`
	FlusherStopNs   int64  `json:"flusherStopNs"`
	CommitterStopNs int64  `json:"committerStopNs"`
	MapCloseNs      int64  `json:"mapCloseNs"`
	FileCloseNs     int64  `json:"fileCloseNs"`
	Error           string `json:"error"`
}

func (m *chunkLSNMapV3) recordCheckpointPhases(phases MapCheckpointPhases, err error) {
	phases.AtNs = time.Now().UnixNano()
	phases.TotalNs = phases.CaptureNs + phases.WALSyncNs + phases.ExtentSyncNs + phases.PrepareNs + phases.PublishNs
	if err != nil {
		phases.Error = err.Error()
	}
	m.lastCheckpoint.Store(&phases)
}
