//go:build race

package storage

// raceDetector: this test binary runs under the race detector, which slows
// the large-volume passes several fold.
const raceDetector = true
