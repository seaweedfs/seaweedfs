//go:build !race

package storage

// raceDetector: this test binary runs without the race detector.
const raceDetector = false
