//go:build swblock_lab_bigvol

package storage

// chunkV11FormatBuild is true in a lab build: the draft v1.1 store format is
// exercised on lab volumes. Never a release build (CI refuses the tag in
// every image and release build).
const chunkV11FormatBuild = true
