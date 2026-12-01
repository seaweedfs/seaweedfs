package storage

// chunkV11Format says whether a chunk layer upgrades its store to the draft
// v1.1 format at attach and opens it from the chunk record. It is the
// build's constant; this package's tests turn it on for the tests that
// exercise the format.
var chunkV11Format = chunkV11FormatBuild

// ChunkV11Format reports whether this build (or test) runs the draft v1.1
// format: what a chunk store's HEAD writer uses to decide whether it may
// write v1.1 HEAD fields.
func ChunkV11Format() bool { return chunkV11Format }
