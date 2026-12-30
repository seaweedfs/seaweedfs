package nvme

// SetTestBeforeEntry runs f in every I/O Connect, after it found its controller
// and before its session is connected (test-only; set before Start).
func SetTestBeforeEntry(t *Target, f func(qid uint16)) { t.testBeforeEntry = f }
