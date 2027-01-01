package constants

// Filer error messages — shared between filer (producing) and S3 API (matching).
// These cross a gRPC boundary as strings in CreateEntryResponse.Error, so typed
// errors cannot be used. Keeping the strings in one place prevents mismatches.
const (
	ErrMsgOperationNotPermitted = "operation not permitted"
	ErrMsgHoldsWriteOnce        = "the entry is or holds a write-once file"
	ErrMsgBadDigest             = "The Content-Md5 you specified did not match what we received."
	ErrMsgEntryNameTooLong      = "entry name too long"
	// Unsupported write-mode combinations; deterministic client errors.
	ErrMsgAppendSaveInsideChunked = "append saved inside the entry to a chunked file is not supported"
	ErrMsgAppendInlineMode        = "append to inline content with this storage mode is not supported"
	ErrMsgOffsetWriteInline       = "offset write to inline small file is not supported yet"
	ErrMsgPartialWriteRemoteOnly  = "append or offset write to a remote-only entry is not supported; cache it first"
	ErrMsgPartialWriteEncrypted   = "append or offset write to an S3 encrypted object is not supported"
	// Prefix of the error for a malformed or disallowed ?offset.
	ErrMsgInvalidOffset = "invalid 'offset'"
	// Prefix of the error for a saveInside body over the inline size bound.
	ErrMsgSaveInsideTooLarge = "content saved inside the entry is too large"
	// Suffix appended to a path, e.g. "/buckets/b/foo/bar is a file"
	ErrMsgIsAFile = " is a file"
	// Prefix + suffix, e.g. "existing /buckets/b/foo is a directory"
	ErrMsgExistingPrefix = "existing "
	ErrMsgIsADirectory   = " is a directory"
)
