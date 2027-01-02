package weed_server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// conditionIsSet reports whether a condition asks for any check at all.
func conditionIsSet(cond *filer_pb.WriteCondition) bool {
	return cond != nil && len(cond.Clauses) > 0
}

// onlyIfNotExists reports whether cond asks for an empty path, and nothing else.
func onlyIfNotExists(cond *filer_pb.WriteCondition) bool {
	return conditionIsSet(cond) && !slices.ContainsFunc(cond.Clauses, func(c *filer_pb.WriteCondition_Clause) bool {
		return c.Kind != filer_pb.WriteCondition_IF_NOT_EXISTS
	})
}

// writeConditionSatisfied reports whether the precondition holds against the
// current entry (nil if absent), evaluated under the path lock. Every clause
// must hold (logical AND).
func writeConditionSatisfied(cond *filer_pb.WriteCondition, current *filer.Entry) bool {
	for _, c := range cond.Clauses {
		if !clauseSatisfied(c, current) {
			return false
		}
	}
	return true
}

// withConditionKept is for a create whose condition held on the entry at its path. It
// fails with ErrPreconditionFailed if another filer takes that entry away before the
// write, unless the condition also holds without an entry.
func withConditionKept(ctx context.Context, cond *filer_pb.WriteCondition) context.Context {
	if !conditionIsSet(cond) || writeConditionSatisfied(cond, nil) {
		return ctx
	}
	return filer.WithReplacedRequired(ctx)
}

// findEntryUnderCondition returns the entry at path, nil if there is none, or
// ErrPreconditionFailed if it does not meet condition. Without a condition it
// does not look. The caller holds the path.
func (fs *FilerServer) findEntryUnderCondition(ctx context.Context, path util.FullPath, condition *filer_pb.WriteCondition) (*filer.Entry, error) {
	if !conditionIsSet(condition) {
		return nil, nil
	}
	current, err := fs.filer.FindEntry(ctx, path)
	if errors.Is(err, filer_pb.ErrNotFound) {
		current = nil
	} else if err != nil {
		return nil, fmt.Errorf("find entry %s: %w", path, err)
	}
	if !writeConditionSatisfied(condition, current) {
		return nil, filer_pb.ErrPreconditionFailed
	}
	return current, nil
}

// clauseSatisfied evaluates one primitive against the current entry. For the
// ETag kinds, etags is a set: IF_ETAG_MATCH holds when the current ETag equals
// any member, IF_ETAG_NOT_MATCH when it equals none. The IF_EXTENDED_* kinds are
// generic guards on an extended attribute used to enforce object-lock (legal
// hold and retention) without S3 knowledge in the filer.
func clauseSatisfied(c *filer_pb.WriteCondition_Clause, current *filer.Entry) bool {
	exists := current != nil
	switch c.Kind {
	case filer_pb.WriteCondition_NONE:
		return true
	case filer_pb.WriteCondition_IF_NOT_EXISTS:
		return !exists
	case filer_pb.WriteCondition_IF_EXISTS:
		return exists
	case filer_pb.WriteCondition_IF_OBJECT_EXISTS:
		return exists && (!current.IsDirectory() || current.ToProtoEntry().IsDirectoryKeyObject())
	case filer_pb.WriteCondition_IF_ETAG_MATCH:
		return exists && etagInSet(storedEntryETag(current), c.Etags, c.AllowWeak)
	case filer_pb.WriteCondition_IF_ETAG_NOT_MATCH:
		return !exists || !etagInSet(storedEntryETag(current), c.Etags, c.AllowWeak)
	case filer_pb.WriteCondition_IF_UNMODIFIED_SINCE:
		return !exists || current.Attr.Mtime.Unix() <= c.UnixTime
	case filer_pb.WriteCondition_IF_MODIFIED_SINCE:
		return !exists || current.Attr.Mtime.Unix() > c.UnixTime
	case filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL:
		if !exists {
			return true
		}
		v, ok := current.Extended[c.ExtKey]
		return !ok || string(v) != c.ExtValue
	case filer_pb.WriteCondition_IF_EXTENDED_TIME_ELAPSED:
		if !exists {
			return true
		}
		// An optional gate scopes the guard: when gate_key is set, the time check
		// only applies if extended[gate_key] == gate_value. This lets the gateway
		// express governance bypass (enforce retention only for COMPLIANCE mode)
		// without reading the entry — the filer decides under the lock.
		if c.GateKey != "" {
			gv, gok := current.Extended[c.GateKey]
			if !gok || string(gv) != c.GateValue {
				return true
			}
		}
		v, ok := current.Extended[c.ExtKey]
		if !ok {
			return true
		}
		deadline, err := strconv.ParseInt(strings.TrimSpace(string(v)), 10, 64)
		if err != nil {
			// An unparseable retention deadline is treated as still in force, so
			// a malformed attribute fails safe (write blocked) rather than open.
			return false
		}
		return deadline <= time.Now().Unix()
	case filer_pb.WriteCondition_IF_CHUNKS_EQUAL:
		return chunkFidsEqual(current, c.Fids)
	case filer_pb.WriteCondition_IF_ENTRY_EQUAL:
		if !exists || c.ExpectedEntry == nil {
			return !exists && c.ExpectedEntry == nil
		}
		// Compare both sides in serialized, normalized form on clones: chunks
		// are matched by their fid only — the stored entry may carry the
		// restored file_id while an expected one built from a metadata event
		// does not — and a store that does not decode through FromPbEntry
		// keeps the FileSize it was given.
		expected := proto.Clone(c.ExpectedEntry).(*filer_pb.Entry)
		filer_pb.BeforeEntrySerialization(expected.Chunks)
		actual := proto.Clone(current.ToProtoEntry()).(*filer_pb.Entry)
		filer_pb.BeforeEntrySerialization(actual.Chunks)
		// A filer or a client from before commit stamps hands an entry on
		// without its stamp: the rest of the entry decides then.
		if expected.CommitTsNs == 0 {
			actual.CommitTsNs = 0
		}
		// Nor does indexing a file change it, but for its stamp.
		if a, b := actual.GetAttributes(), expected.GetAttributes(); a.GetIndexed() != b.GetIndexed() || a.GetIndexedFromRoot() != b.GetIndexedFromRoot() {
			actual.CommitTsNs, expected.CommitTsNs = 0, 0
		}
		// Either form of no ctime, read from any filer, is the mtime.
		actual, expected = filer.FromPbEntry("", actual).ToProtoEntry(), filer.FromPbEntry("", expected).ToProtoEntry()
		for _, attr := range []*filer_pb.FuseAttributes{actual.Attributes, expected.Attributes} {
			if attr != nil {
				attr.Ctime, attr.CtimeNs = filer.CtimeOf(attr)
				attr.Indexed, attr.IndexedFromRoot = false, false
			}
		}
		return proto.Equal(actual, expected)
	case filer_pb.WriteCondition_IF_INODE:
		return exists && current.Attr.Inode == c.Inode
	case filer_pb.WriteCondition_IF_EXTENDED_EXISTS, filer_pb.WriteCondition_IF_EXTENDED_NOT_EXISTS:
		hasKey := false
		if exists {
			_, hasKey = current.Extended[c.ExtKey]
		}
		return hasKey == (c.Kind == filer_pb.WriteCondition_IF_EXTENDED_EXISTS)
	default:
		// An unrecognized clause kind (e.g. from a newer client) must not be
		// treated as satisfied, which would silently bypass the guard. Fail
		// closed so the write is blocked rather than slipping through.
		return false
	}
}

// chunkFidsEqual compares the stored chunk fids (absent entry = none) against
// expected as multisets; chunk order carries no meaning for needle liveness.
func chunkFidsEqual(current *filer.Entry, expected []string) bool {
	var chunks []*filer_pb.FileChunk
	if current != nil {
		chunks = current.GetChunks()
	}
	if len(chunks) != len(expected) {
		return false
	}
	counts := make(map[string]int, len(expected))
	for _, fid := range expected {
		counts[fid]++
	}
	for _, chunk := range chunks {
		fid := chunk.GetFileIdString()
		if counts[fid] == 0 {
			return false
		}
		counts[fid]--
	}
	return true
}

// etagInSet reports whether stored matches any candidate. A strong comparison
// (allowWeak false) treats a weak ETag as never equal; a weak comparison
// ignores the W/ marker on both sides.
func etagInSet(stored string, candidates []string, allowWeak bool) bool {
	for _, c := range candidates {
		if etagEqual(stored, c, allowWeak) {
			return true
		}
	}
	return false
}

func etagEqual(stored, expected string, allowWeak bool) bool {
	sv, sWeak := canonicalETag(stored)
	ev, eWeak := canonicalETag(expected)
	// RFC 7232 strong comparison: a weak ETag on either side never matches.
	if !allowWeak && (sWeak || eWeak) {
		return false
	}
	return sv == ev
}

// canonicalETag splits off the weak (W/) marker before stripping quotes, so a
// weak ETag like W/"abc" yields ("abc", true).
func canonicalETag(etag string) (value string, weak bool) {
	etag = strings.TrimSpace(etag)
	if strings.HasPrefix(etag, "W/") {
		return strings.Trim(etag[len("W/"):], `"`), true
	}
	return strings.Trim(etag, `"`), false
}

// storedEntryETag mirrors the S3 gateway's ETag precedence — the stored
// Seaweed ETag extended attribute, then the remote ETag while the entry still
// holds the remote bytes, then Md5, then the MD5 of inline content, then the
// chunk hash — so conditional comparisons match what the gateway computes,
// without coupling the filer to S3 request handling.
func storedEntryETag(entry *filer.Entry) string {
	if v, ok := entry.Extended[s3_constants.ExtETagKey]; ok && len(v) > 0 {
		return normalizeETag(string(v))
	}
	if remote := entry.Remote; remote != nil && remote.RemoteETag != "" &&
		entry.FileSize == uint64(remote.RemoteSize) &&
		(remote.LastLocalSyncTsNs > 0 || (len(entry.GetChunks()) == 0 && len(entry.Content) == 0)) &&
		!filer_pb.IsRemoteCut(entry.Extended, remote) {
		return normalizeETag(remote.RemoteETag)
	}
	if len(entry.Md5) > 0 {
		return fmt.Sprintf("%x", entry.Md5)
	}
	if len(entry.GetChunks()) == 0 {
		etag, _ := filer.ETagOfInlineContent(entry.ToProtoEntry())
		return etag
	}
	return normalizeETag(filer.ETagChunks(entry.GetChunks()))
}

func normalizeETag(etag string) string {
	return strings.Trim(etag, `"`)
}
