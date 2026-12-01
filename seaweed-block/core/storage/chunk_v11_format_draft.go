//go:build swblock_v11_format

package storage

// chunkV11FormatBuild is true in a build with the swblock_v11_format tag: the
// draft v1.1 store format is exercised on lab volumes. Never a release build
// (CI refuses the tag in every image and release build). It is independent of
// swblock_lab_bigvol, which lifts only the create cap.
const chunkV11FormatBuild = true
