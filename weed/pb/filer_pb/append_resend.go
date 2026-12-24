package filer_pb

// CapabilityAppendResend is the capability a filer reports when AppendToEntry
// drops the chunks of an append that are in the entry already. A mount that
// lost the reply of one may then send it again, and the record lands once.
// A fold since is searched by the chunks' write time (ModifiedTsNs): chunks
// without one are looked for at top level only.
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
