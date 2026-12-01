package storage

// chunkV11Format says whether a chunk layer upgrades its store to the draft
// v1.1 format at attach and opens it from the chunk record. It is the
// build's constant; this package's tests turn it on for the tests that
// exercise the format.
var chunkV11Format = chunkV11FormatBuild
