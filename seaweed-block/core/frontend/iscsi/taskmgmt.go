package iscsi

// Task management functions (RFC 7143 §11.5.1).
const (
	TMFAbortTask        uint8 = 1
	TMFAbortTaskSet     uint8 = 2
	TMFClearACA         uint8 = 3
	TMFClearTaskSet     uint8 = 4
	TMFLogicalUnitReset uint8 = 5
	TMFTargetWarmReset  uint8 = 6
	TMFTargetColdReset  uint8 = 7
	TMFTaskReassign     uint8 = 8
)

// Task management responses (RFC 7143 §11.6.1).
const (
	TMFRespComplete             uint8 = 0
	TMFRespTaskDoesNotExist     uint8 = 1
	TMFRespLUNDoesNotExist      uint8 = 2
	TMFRespReassignNotSupported uint8 = 4
	TMFRespNotSupported         uint8 = 5
)

// handleTaskMgmt answers a Task Management Function Request.
//
// The session runs one command at a time in the order received, so every
// command sent before the request has completed and its status is on the
// wire: nothing is left to abort, and no status of an affected command can
// follow the response. A request that arrives while a write waits for its
// Data-Out is queued behind that write. Commands of other sessions are not
// touched.
func (s *Session) handleTaskMgmt(req *PDU) error {
	var response uint8
	switch req.OpSpecific1() & 0x7f {
	case TMFAbortTask:
		// The task has completed, or never arrived on this session.
		response = TMFRespTaskDoesNotExist
	case TMFAbortTaskSet, TMFLogicalUnitReset:
		response = TMFRespComplete
		if req.LUN() != 0 {
			response = TMFRespLUNDoesNotExist
		}
	case TMFTaskReassign:
		response = TMFRespReassignNotSupported
	default:
		response = TMFRespNotSupported
	}

	resp := &PDU{}
	resp.SetOpcode(OpSCSITaskResp)
	resp.BHS[1] = FlagF
	resp.BHS[2] = response
	resp.SetInitiatorTaskTag(req.InitiatorTaskTag())
	s.statSN++
	resp.SetStatSN(s.statSN)
	// An immediate request does not use up its CmdSN.
	expCmdSN := req.CmdSN()
	if !req.Immediate() {
		expCmdSN++
	}
	resp.SetExpCmdSN(expCmdSN)
	resp.SetMaxCmdSN(expCmdSN + 31)
	return WritePDU(s.conn, resp)
}
