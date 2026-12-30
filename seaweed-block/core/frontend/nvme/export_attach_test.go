package nvme

// UseTestRights is UseRights with step run around each step on the record and
// before the door opens (test-only).
func UseTestRights(t *Target, gate VolumeGate, dir, volume, copyID string, step func(string) error) {
	t.useRights(&hostRights{gate: gate, dir: dir, volume: volume, copyID: copyID, testStep: step})
}
