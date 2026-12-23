// Package block12 holds the reasons a test is skipped for Block 1.2's named
// volumes. Only tests import it.
package block12

// TakeoverSkip marks a test whose subject is taking or deleting a live
// record on the strength of a lapsed lease, which Block 1.2 removes.
const TakeoverSkip = "block12: lease-based takeover or delete over a Live record is removed"

// NotHolderWriterSkip marks a test in which a writer other than the holder
// process (another process, or a second catalog standing for one) writes the
// Live record. The holder is the record's only writer: such a write stops
// the holder or is refused.
const NotHolderWriterSkip = "block12: a writer of a Live record that is not the holder"
