//go:build !swblock_v11_format

package storage

// chunkV11FormatBuild is false in a release build: the v1.1 store format
// (chunk record pages, the coverage map and the chunk-state marker) is not
// final, so no release binary upgrades a user's store to it; the v1.0 path
// (.chunkpresence) stays. One later change declares the format, removes this
// guard and fixes the version.
const chunkV11FormatBuild = false
