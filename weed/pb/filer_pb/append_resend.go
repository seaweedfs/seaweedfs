package filer_pb

// CapabilityAppendResend is the capability a filer reports when AppendToEntry
// takes resend_chunks (see AppendResendMissing) and drops the chunks of an
// ordinary append that are in the entry already, as for a first send that
// arrives after its resend. There a fold since is searched by the chunks'
// write time (ModifiedTsNs): chunks without one are looked for at top level
// only. Only resend_checked in a reply says that the filer that stored it
// checked a resend.
const CapabilityAppendResend = "append-resend"

// FileIdOf returns c's file id without filling it in: c may be shared with a
// reader, and GetFileIdString writes FileId.
func FileIdOf(c *FileChunk) string {
	if id := c.FileId; id != "" {
		return id
	}
	if fid := c.Fid; fid != nil {
		return fid.toFileIdString()
	}
	return ""
}

// ListedFileIds returns the set of file ids chunks lists at top level. A chunk
// without an id is left out, so it never matches another one.
func ListedFileIds(chunks []*FileChunk) map[string]struct{} {
	listed := make(map[string]struct{}, len(chunks))
	for _, c := range chunks {
		if id := FileIdOf(c); id != "" {
			listed[id] = struct{}{}
		}
	}
	return listed
}

// AppendRunUnlisted returns the part of an append run that listed does not
// hold, for a resend after an attempt whose outcome is unknown. File ids are
// unique, so a listed id means that chunk landed. A run that grew after the
// failed attempt has the landed chunks as its leading part; only the rest is
// returned, and the filer lays it at the end of file with its spacing intact.
// If a listed chunk follows an unlisted one, run is returned whole with
// interleaved set: cutting a hole out of the middle would shift the rest. An
// empty result means every chunk landed. run must be sorted by offset.
func AppendRunUnlisted(run []*FileChunk, listed map[string]struct{}) (unlisted []*FileChunk, interleaved bool) {
	landed := 0
	for landed < len(run) {
		if _, ok := listed[FileIdOf(run[landed])]; !ok {
			break
		}
		landed++
	}
	for _, c := range run[landed:] {
		if _, ok := listed[FileIdOf(c)]; ok {
			return run, true
		}
	}
	return run[landed:], false
}

// AppendResendMissing returns the part of a resent run that listed, every file
// id of the entry at top level or in a manifest, does not hold. rewritten is
// true when the record may be in the entry under other ids: listed lacks an id
// of base, the top-level chunks of the entry the run was first sent over, or
// holds ids other than the run's when base is empty, or a listed chunk of the
// run follows an unlisted one. A rewritten resend is not stored.
func AppendResendMissing(run []*FileChunk, base []string, listed map[string]struct{}) (missing []*FileChunk, rewritten bool) {
	missing, interleaved := AppendRunUnlisted(run, listed)
	if len(missing) == 0 {
		return nil, false
	}
	if interleaved {
		return nil, true
	}
	for _, id := range base {
		if _, ok := listed[id]; !ok {
			return nil, true
		}
	}
	if len(base) == 0 && len(listed) > len(run)-len(missing) {
		return nil, true
	}
	return missing, false
}
