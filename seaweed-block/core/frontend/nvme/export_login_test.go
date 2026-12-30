package nvme

// SetTestNextControllerID makes id the number of the next controller, as after
// 65,535 logins (test-only).
func SetTestNextControllerID(t *Target, id uint16) {
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	t.nextCntlID = id
}

// HoldLoginTimer keeps the time limit of every login from counting until the
// target closes (test-only; set before Start).
func HoldLoginTimer(t *Target) { t.testBeforeLoginLate = func() { <-t.closed } }
