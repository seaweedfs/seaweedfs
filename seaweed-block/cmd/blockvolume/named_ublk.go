package main

// namedUblkNote is the ONE sentence a named volume started on ublk says, in
// its ublk start line and in its ublk status (Block 1.2): the ublk
// device has no user recovery, so a restart of this process is not a pause
// for the guest. No rule and no refusal come with it.
const namedUblkNote = "on ublk any exit of this process is an I/O error to the guest's file system and needs an operator step"

// ublkNote is what this process says about serving on ublk: the sentence for
// a named volume, nothing for any other.
func ublkNote(f flags) string {
	if f.namedVolume != "" {
		return namedUblkNote
	}
	return ""
}

// ublkReady is the ublk start line.
func ublkReady(f flags, device string) ublkReadyLine {
	return ublkReadyLine{Component: "blockvolume", Phase: "ublk-ready", Device: device, Note: ublkNote(f)}
}
