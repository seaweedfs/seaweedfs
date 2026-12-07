package weedtest

import "time"

// MasterSettled reports why the weed master at masterHTTP (host:port) is
// not settled, or "" when it is: it reports a leader and its topology
// lists a data node in every rack of racks. A witness that judges the
// store's answers starts only on a settled master: a call that waits out
// its deadline before then is setup, not evidence.
func MasterSettled(masterHTTP string, racks []string) string {
	return "" // stub
}

// settledFrom is MasterSettled's decision from the master's /cluster/status
// and /dir/status bodies.
func settledFrom(clusterStatus, dirStatus []byte, racks []string) string {
	return "" // stub
}

// AwaitMasterSettled polls MasterSettled every 500 ms until it is settled
// or bound passes: "" when settled, otherwise the last reason.
func AwaitMasterSettled(masterHTTP string, racks []string, bound time.Duration) string {
	return "" // stub
}
