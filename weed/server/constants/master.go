package constants

import "time"

// MasterPulsePeriod is how often a leading master pulses each KeepConnected
// client stream and each volume server heartbeat stream, so that the other
// end can tell a leader with nothing to say from one that stopped answering.
const MasterPulsePeriod = 5 * time.Second
