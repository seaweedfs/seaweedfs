// Package faultseam is a TEST SEAM that production never sets. Its hooks
// let a test process inject a WAL fsync failure and hold the WAL fault
// marker's write, so a test can observe the hung-marker exit and the
// no-reply property end to end. Every hook is nil in production, where the
// only cost is a nil check at the two read points (the WAL fsync of a store
// and the fault marker's write). The hooks are assigned only in _test.go
// files (a guard test fails on any other assignment in the module), and no
// package may build behaviour on them.
package faultseam

// WALFsync, when set, runs before each WAL fsync of a store at path; a
// non-nil error is the fsync's result (the real fsync is not run).
var WALFsync func(path string) error

// MarkerWrite, when set, runs before the WAL fault marker at path is written
// (it may block, to hold the marker before it is durable).
var MarkerWrite func(path string)

// EnrollStep, when set, runs after each write step of an offline enrollment
// of the store ("cell-written" after the first cell write, "published-1"
// after the first slot publication, "slot-2-written" after the second slot
// is written and before its intent is retired); a non-nil error fails the
// enrollment there, as a crash or an I/O error at that point would.
var EnrollStep func(step string) error

// BootID, when set, is the host's boot identity for the storage layer in
// place of the kernel's (it lets a test model a later boot in one process).
var BootID func() (string, error)

// DurableDirSync, when set, runs before the directory sync of a durable
// record write (a fault marker, a clear record) with the record's bytes; a
// non-nil error is the sync's result (the real sync is not run).
var DurableDirSync func(dir string, data []byte) error
