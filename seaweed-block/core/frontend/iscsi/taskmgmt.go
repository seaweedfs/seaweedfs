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
