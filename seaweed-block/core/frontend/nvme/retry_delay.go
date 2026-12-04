package nvme

// completionStatus adds negotiated retry delay without changing the error class
// or DNR. Every transient namespace-not-ready result uses the readiness delay;
// selecting the shorter class would require a proved sub-500 ms bound.
func (s *Session) completionStatus(r IOResult) uint16 {
	status := r.completionStatus()
	if r.retryable && r.SCT == SCTGeneric && r.SC == SCNamespaceNotReady && s.ctrl != nil && s.ctrl.getACRE() {
		status |= 2 << 12
	}
	return status
}
