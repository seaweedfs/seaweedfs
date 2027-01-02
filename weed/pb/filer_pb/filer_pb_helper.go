package filer_pb

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/viant/ptrie"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const cutoffTimeNewEmptyDir = 3

func (entry *Entry) IsInRemoteOnly() bool {
	return len(entry.GetChunks()) == 0 && entry.RemoteEntry != nil && entry.RemoteEntry.RemoteSize > 0 &&
		!IsRemoteCut(entry.Extended, entry.RemoteEntry)
}

// IsInlineFile reports whether all of the file's data is its content: a size
// past the content reads as zeros, as no chunk or remote object follows it.
func (entry *Entry) IsInlineFile() bool {
	return len(entry.GetContent()) > 0 && len(entry.GetChunks()) == 0 && !entry.IsInRemoteOnly()
}

// ExtRemoteCutKey names the remote stamp a truncate to zero cut: while the
// entry still carries that stamp, its content is local and empty or zeros,
// not the remote object.
const ExtRemoteCutKey = "Seaweed-X-Remote-Cut"

func remoteStampId(remote *RemoteEntry) []byte {
	return fmt.Appendf(nil, "%s:%d:%d", remote.RemoteETag, remote.RemoteMtime, remote.RemoteSize)
}

func IsRemoteCut(extended map[string][]byte, remote *RemoteEntry) bool {
	cut, found := extended[ExtRemoteCutKey]
	return found && remote != nil && string(cut) == string(remoteStampId(remote))
}

// MarkRemoteCut records that the entry's local copy was cut, so a later
// grow back to the remote size is not read as a dropped local copy.
func (entry *Entry) MarkRemoteCut() {
	if entry.RemoteEntry == nil || entry.RemoteEntry.RemoteSize == 0 {
		return
	}
	if entry.Extended == nil {
		entry.Extended = make(map[string][]byte)
	}
	entry.Extended[ExtRemoteCutKey] = remoteStampId(entry.RemoteEntry)
}

// SSEType reports which S3 server-side encryption the stored bytes use,
// from the object metadata or any chunk, or SSEType_NONE for plain data.
// Only the S3 gateway holds the keys, so other readers must not serve the
// bytes of an encrypted entry. An algorithm header without its key is a
// leftover and means plain data. Any type other than SSE-S3 wins, since
// only SSE-S3 has a reader outside S3 (a mount's -sseS3Read).
func (entry *Entry) SSEType() SSEType {
	metadata := entry.GetExtended()
	algorithm := string(metadata[s3_constants.AmzServerSideEncryption])
	_, sseC := metadata[s3_constants.SeaweedFSSSEIV]
	_, sseKMS := metadata[s3_constants.SeaweedFSSSEKMSKey]
	_, sseS3 := metadata[s3_constants.SeaweedFSSSES3Key]
	sse := SSEType_NONE
	switch {
	case sseC && metadata[s3_constants.AmzServerSideEncryptionCustomerAlgorithm] != nil:
		sse = SSEType_SSE_C
	case sseKMS && algorithm == s3_constants.SSEAlgorithmKMS:
		sse = SSEType_SSE_KMS
	case sseS3 && algorithm == s3_constants.SSEAlgorithmAES256:
		sse = SSEType_SSE_S3
	}
	for _, chunk := range entry.GetChunks() {
		if t := chunk.GetSseType(); t != SSEType_NONE && (sse == SSEType_NONE || sse == SSEType_SSE_S3) {
			sse = t
		}
	}
	return sse
}

// ClearSSE drops the S3 encryption markers. Call it when the encrypted
// payload is gone, such as a truncate to zero, so the plain data written
// afterwards is not taken for ciphertext.
func (entry *Entry) ClearSSE() {
	for _, key := range []string{
		s3_constants.SeaweedFSSSEIV,
		s3_constants.AmzServerSideEncryptionCustomerAlgorithm,
		s3_constants.AmzServerSideEncryptionCustomerKeyMD5,
		s3_constants.SeaweedFSSSEKMSKey,
		s3_constants.AmzServerSideEncryptionAwsKmsKeyId,
		s3_constants.SeaweedFSSSES3Key,
		s3_constants.AmzServerSideEncryption,
	} {
		delete(entry.Extended, key)
	}
}

// S3ContentDigestKeys are the extended attributes in which the S3 gateway
// stores digests of the object's bytes: the ETag it reports ahead of
// Attributes.Md5, and an additional checksum (CRC32, SHA256, ...).
var S3ContentDigestKeys = []string{
	s3_constants.ExtETagKey,
	s3_constants.ExtChecksumAlgorithm,
	s3_constants.ExtChecksumValue,
	s3_constants.ExtChecksumType,
}

// ClearContentDigest drops every stored digest of the entry's content: the
// whole-content MD5 and the S3 ETag and checksum. Call it when the bytes
// change. The S3 ETag is read before Attributes.Md5 (s3api objectETag), so
// clearing only the MD5 left S3 reporting the old content's ETag.
func (entry *Entry) ClearContentDigest() {
	if entry.Attributes != nil {
		entry.Attributes.Md5 = nil
	}
	for _, key := range S3ContentDigestKeys {
		delete(entry.Extended, key)
	}
}

func (entry *Entry) IsDirectoryKeyObject() bool {
	// Also true for a file promoted to a directory by a child write, which keeps its
	// chunks/content, or its remote entry when the file was tiered to remote storage.
	return entry.IsDirectory &&
		((entry.Attributes != nil && entry.Attributes.Mime != "") || len(entry.GetChunks()) > 0 || len(entry.GetContent()) > 0 || entry.IsInRemoteOnly() || entry.IsPrefixObject())
}

// ClearDirectoryKeyObject takes the object off the entry of a directory that
// stays for what is in it.
func (entry *Entry) ClearDirectoryKeyObject() {
	if entry == nil {
		return
	}
	if entry.Attributes == nil {
		entry.Attributes = &FuseAttributes{}
	}

	entry.Attributes.Mime = ""
	entry.Attributes.Md5 = nil
	entry.Attributes.FileSize = 0
	entry.Content = nil
	entry.Chunks = nil
	entry.RemoteEntry = nil // tells the filer that the object is deleted, not uncached

	if len(entry.Extended) == 0 {
		return
	}

	filtered := make(map[string][]byte)
	for k, v := range entry.Extended {
		lowerKey := strings.ToLower(k)
		if lowerKey == s3_constants.SeaweedFSPrefixObject {
			// The path is a plain directory again, not a key of its own.
			continue
		}
		if strings.HasPrefix(lowerKey, "xattr-") || strings.HasPrefix(lowerKey, s3_constants.SeaweedFSInternalPrefix) ||
			// The directory of the key "k.versions" also keeps the pointer to the latest version of "k".
			strings.HasPrefix(k, s3_constants.ExtLatestVersionPrefix) || k == s3_constants.ExtNullVersionIsLatestKey {
			filtered[k] = v
		}
	}

	if len(filtered) == 0 {
		entry.Extended = nil
		return
	}
	entry.Extended = filtered
}

// IsPrefixObject reports whether the directory entry also holds the object named by its
// path without a trailing slash. The entry is marked, as an empty object leaves no other
// trace; a file promoted to a directory before promotions were marked is recognized by
// its data in chunks, which a directory never has of its own.
func (entry *Entry) IsPrefixObject() bool {
	if entry == nil || !entry.IsDirectory {
		return false
	}
	if _, marked := entry.Extended[s3_constants.SeaweedFSPrefixObject]; marked {
		return true
	}
	return len(entry.GetChunks()) > 0
}

// IsDirectoryMarker reports whether the directory entry is the object named by its path
// with a trailing slash. A file that was promoted to a directory without a mark still has
// its size, and a marker has none.
func (entry *Entry) IsDirectoryMarker() bool {
	return entry.IsDirectoryKeyObject() && !entry.IsPrefixObject() && !entry.IsInRemoteOnly() &&
		entry.GetAttributes().GetFileSize() == 0
}

// IsVersionsFolder reports whether the entry at "<key>.versions" only holds the versions
// of that key, so that it can go with the last one. The path is a key as well: a file, a
// directory marker or an object with keys below it is there for itself, and so is a table
// bucket's namespace of that name. Releases 3.98 to 4.03 gave the folder the type of a
// marker, but no owner or ETag. An empty marker of an older release looks the same, so the
// caller tells whether the entry heldVersion.
func (entry *Entry) IsVersionsFolder(heldVersion bool) bool {
	if entry == nil || !entry.IsDirectory || entry.IsCatalogRecord() {
		return false
	}
	if !entry.IsDirectoryKeyObject() {
		return true
	}
	if !heldVersion || entry.GetAttributes().GetMime() != s3_constants.FolderMimeType ||
		len(entry.GetContent()) > 0 || entry.IsInRemoteOnly() || entry.IsPrefixObject() {
		return false
	}
	for key := range entry.Extended {
		if !strings.HasPrefix(key, s3_constants.ExtLatestVersionPrefix) && key != s3_constants.ExtNullVersionIsLatestKey {
			return false
		}
	}
	return true
}

// IsCatalogRecord reports whether the directory is an S3 Tables namespace, table or
// view, which is stored in the attributes of its directory.
func (entry *Entry) IsCatalogRecord() bool {
	if entry == nil || !entry.IsDirectory {
		return false
	}
	for key := range entry.Extended {
		if strings.HasPrefix(key, s3_constants.ExtS3TablesPrefix) {
			return true
		}
	}
	return false
}

// IsKeptWhenEmpty reports whether the directory is there for itself, so that it stays
// when the last entry in it goes.
func (entry *Entry) IsKeptWhenEmpty() bool {
	return entry.IsDirectoryKeyObject() || entry.IsCatalogRecord()
}

// MarkPrefixObject turns a file entry into the directory entry that stores it, so keys
// nested under its key can be created beside it.
func (entry *Entry) MarkPrefixObject() {
	entry.IsDirectory = true
	if entry.Attributes != nil {
		// No type bit but the directory's: a copied symlink landing on a
		// directory would otherwise make a mount show it as a regular file.
		entry.Attributes.FileMode = entry.Attributes.FileMode&^uint32(os.ModeType) | uint32(os.ModeDir) | 0111
		entry.Attributes.SymlinkTarget = ""
	}
	if entry.Extended == nil {
		entry.Extended = make(map[string][]byte)
	}
	entry.Extended[s3_constants.SeaweedFSPrefixObject] = []byte("true")
}

func (entry *Entry) GetExpiryTime() (expiryTime int64) {
	// For S3 objects with lifecycle expiration, use Mtime (modification time)
	// For regular TTL entries, use Crtime (creation time) for backward compatibility
	if entry.Extended != nil {
		if _, hasS3Expiry := entry.Extended[s3_constants.SeaweedFSExpiresS3]; hasS3Expiry {
			// S3 lifecycle expiration: base TTL on modification time
			expiryTime = entry.Attributes.Mtime
			if expiryTime == 0 {
				expiryTime = entry.Attributes.Crtime
			}
			expiryTime += int64(entry.Attributes.TtlSec)
			return expiryTime
		}
	}

	// Regular TTL expiration: base on creation time only
	expiryTime = entry.Attributes.Crtime + int64(entry.Attributes.TtlSec)
	return expiryTime
}

func (entry *Entry) IsExpired() bool {
	return entry != nil && entry.Attributes != nil && entry.Attributes.TtlSec > 0 &&
		time.Now().Unix() >= entry.GetExpiryTime()
}

func (entry *Entry) FileMode() (fileMode os.FileMode) {
	if entry != nil && entry.Attributes != nil {
		fileMode = os.FileMode(entry.Attributes.FileMode)
	}
	return
}

func (entry *Entry) IsOlderDir() bool {
	return entry.IsDirectory && entry.Attributes != nil && entry.Attributes.Mime == "" && entry.Attributes.GetCrtime() <= time.Now().Unix()-cutoffTimeNewEmptyDir
}

func ToFileIdObject(fileIdStr string) (*FileId, error) {
	t, err := needle.ParseFileIdFromString(fileIdStr)
	if err != nil {
		return nil, err
	}
	return &FileId{
		VolumeId: uint32(t.VolumeId),
		Cookie:   uint32(t.Cookie),
		FileKey:  uint64(t.Key),
	}, nil

}

func (fid *FileId) toFileIdString() string {
	return needle.NewFileId(needle.VolumeId(fid.VolumeId), fid.FileKey, fid.Cookie).String()
}

func (c *FileChunk) GetFileIdString() string {
	if c.FileId != "" {
		return c.FileId
	}
	if c.Fid != nil {
		c.FileId = c.Fid.toFileIdString()
		return c.FileId
	}
	return ""
}

func (c *FileChunk) GetSourceFileIdString() string {
	if c.SourceFileId != "" {
		return c.SourceFileId
	}
	if c.SourceFid != nil {
		c.SourceFileId = c.SourceFid.toFileIdString()
		return c.SourceFileId
	}
	return ""
}

// FileIdsString lists chunks by file id only, for logging that must not print
// per-chunk fields like CipherKey.
func FileIdsString(chunks []*FileChunk) []string {
	fileIds := make([]string, 0, len(chunks))
	for _, chunk := range chunks {
		fileIds = append(fileIds, chunk.GetFileIdString())
	}
	return fileIds
}

func BeforeEntrySerialization(chunks []*FileChunk) {

	for _, chunk := range chunks {

		if chunk.FileId != "" {
			if fid, err := ToFileIdObject(chunk.FileId); err == nil {
				chunk.Fid = fid
				chunk.FileId = ""
			}
		}

		if chunk.SourceFileId != "" {
			if fid, err := ToFileIdObject(chunk.SourceFileId); err == nil {
				chunk.SourceFid = fid
				chunk.SourceFileId = ""
			}
		}

	}
}

func AfterEntryDeserialization(chunks []*FileChunk) {

	for _, chunk := range chunks {

		if chunk.Fid != nil && chunk.FileId == "" {
			chunk.FileId = chunk.Fid.toFileIdString()
		}

		if chunk.SourceFid != nil && chunk.SourceFileId == "" {
			chunk.SourceFileId = chunk.SourceFid.toFileIdString()
		}

	}
}

func CreateEntry(ctx context.Context, client SeaweedFilerClient, request *CreateEntryRequest) error {
	_, err := CreateEntryWithResponse(ctx, client, request)
	return err
}

func CreateEntryWithResponse(ctx context.Context, client SeaweedFilerClient, request *CreateEntryRequest) (*CreateEntryResponse, error) {
	resp, err := client.CreateEntry(ctx, request)
	if err != nil {
		glog.V(1).InfofCtx(ctx, "create entry %s/%s %v: %v", request.Directory, request.Entry.Name, request.OExcl, err)
		if st, ok := status.FromError(err); ok && st.Code() == codes.Unknown {
			if readOnly := LegacyReadOnlyError(st.Message()); readOnly != nil {
				return nil, fmt.Errorf("CreateEntry %s/%s: %w", request.Directory, request.Entry.Name, readOnly)
			}
		}
		return nil, fmt.Errorf("CreateEntry: %w", err)
	}
	if err = CreateEntryResponseError(resp, request.Directory, request.Entry.Name); err != nil {
		glog.V(1).InfofCtx(ctx, "create entry %s/%s %v: %v (code %v)", request.Directory, request.Entry.Name, request.OExcl, resp.Error, resp.ErrorCode)
		return nil, err
	}
	return resp, nil
}

// CreateEntryResponseError returns the refusal resp reports for a create of
// directory/name, or nil.
func CreateEntryResponseError(resp *CreateEntryResponse, directory, name string) error {
	if sentinel := FilerErrorToSentinel(resp.GetErrorCode()); sentinel != nil {
		return fmt.Errorf("CreateEntry %s/%s: %w", directory, name, sentinel)
	}
	// Filers before the error codes send only the text, "EEXIST: entry <path> already exists".
	if resp.GetErrorCode() == FilerError_OK && strings.HasPrefix(resp.GetError(), "EEXIST: ") {
		return fmt.Errorf("CreateEntry %s/%s: %w", directory, name, ErrEntryAlreadyExists)
	}
	if resp.GetErrorCode() != FilerError_OK || resp.GetError() != "" {
		return fmt.Errorf("CreateEntry: %w", errors.New(resp.GetError()))
	}
	return nil
}

// SnapshotExtended clones extended attributes for use as an UpdateEntry
// ExpectedExtended precondition. Listed keys are asserted even when absent,
// so a concurrent add still fails the precondition.
func SnapshotExtended(extended map[string][]byte, keys ...string) map[string][]byte {
	expected := make(map[string][]byte, len(extended)+len(keys))
	for k, v := range extended {
		expected[k] = v
	}
	for _, k := range keys {
		if _, ok := expected[k]; !ok {
			expected[k] = nil
		}
	}
	return expected
}

func UpdateEntry(ctx context.Context, client SeaweedFilerClient, request *UpdateEntryRequest) error {
	_, err := UpdateEntryWithResponse(ctx, client, request)
	return err
}

func UpdateEntryWithResponse(ctx context.Context, client SeaweedFilerClient, request *UpdateEntryRequest) (*UpdateEntryResponse, error) {
	resp, err := client.UpdateEntry(ctx, request)
	if err != nil {
		glog.V(1).InfofCtx(ctx, "update entry %s/%s :%v", request.Directory, request.Entry.Name, err)
		return nil, fmt.Errorf("UpdateEntry: %w", err)
	}
	return resp, nil
}

const (
	// maxMutateEntryAttempts is enough for a few dozen writers of one entry.
	maxMutateEntryAttempts = 30
	maxMutateEntryWait     = 500 * time.Millisecond
)

// MutateEntry applies mutate to an entry and writes it back. The write lands only
// over the entry that mutate was given, its content and quota included; if another
// one came first, mutate runs again on that.
func MutateEntry(ctx context.Context, client SeaweedFilerClient, dir, name string, mutate func(entry *Entry) error) error {
	for attempt := 1; ; attempt++ {
		resp, err := LookupEntry(ctx, client, &LookupDirectoryEntryRequest{Directory: dir, Name: name})
		if err != nil {
			return err
		}
		entry := proto.Clone(resp.Entry).(*Entry)
		if entry.Extended == nil {
			entry.Extended = make(map[string][]byte)
		}
		if err := mutate(entry); err != nil {
			return err
		}
		// Without a log position the entry may come from a replica that is behind:
		// the write finds out whether it is the current one.
		if proto.Equal(entry, resp.Entry) && resp.LogTsNs != 0 {
			return nil
		}
		err = UpdateEntry(ctx, client, &UpdateEntryRequest{
			Directory: dir,
			Entry:     entry,
			Condition: &WriteCondition{Clauses: []*WriteCondition_Clause{
				{Kind: WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: resp.Entry},
			}},
		})
		switch status.Code(err) {
		case codes.NotFound:
			return fmt.Errorf("%w: %s/%s", ErrNotFound, dir, name)
		case codes.FailedPrecondition:
			if coded := FilerErrorFromStatus(err); errors.Is(coded, ErrStoreNotShared) || errors.Is(coded, ErrLockNotHeld) {
				return fmt.Errorf("write %s/%s: %w", dir, name, coded)
			}
			if attempt == maxMutateEntryAttempts {
				return fmt.Errorf("%s/%s keeps changing: %w", dir, name, err)
			}
			// Those that failed together would read and fail together again. Longer
			// each time, for a replica that is behind.
			wait := min(time.Millisecond<<attempt, maxMutateEntryWait)
			select {
			case <-time.After(wait/2 + rand.N(wait/2)):
			case <-ctx.Done():
				return ctx.Err()
			}
			continue
		}
		return err
	}
}

func LookupEntry(ctx context.Context, client SeaweedFilerClient, request *LookupDirectoryEntryRequest) (*LookupDirectoryEntryResponse, error) {
	resp, err := client.LookupDirectoryEntry(ctx, request)
	if err != nil {
		if IsLookupMiss(err) {
			return nil, ErrNotFound
		}
		glog.V(3).InfofCtx(ctx, "read %s/%v: %v", request.Directory, request.Name, err)
		return nil, fmt.Errorf("LookupEntry1: %w", err)
	}
	if resp.Entry == nil {
		return nil, ErrNotFound
	}
	return resp, nil
}

// IsLookupMiss reports whether a lookup's error is the filer's answer that
// nothing is there. The filer converts its own miss to codes.NotFound; a raw
// sentinel crossing gRPC arrives as codes.Unknown carrying only its text. The
// same text on any other status is a failed read, not a miss.
func IsLookupMiss(err error) bool {
	if err == nil {
		return false
	}
	if st, ok := util.ServerStatus(err); ok {
		return st.Code() == codes.NotFound ||
			st.Code() == codes.Unknown && strings.Contains(st.Message(), ErrNotFound.Error())
	}
	return strings.Contains(err.Error(), ErrNotFound.Error())
}

var ErrNotFound = errors.New("filer: no entry is found in filer store")

// Sentinel errors for filer entry operations.
// These are set by the filer and reconstructed from FilerError codes after
// crossing the gRPC boundary, so consumers can use errors.Is() instead of
// parsing error strings.
var (
	ErrEntryNameTooLong    = errors.New("entry name too long")
	ErrParentIsFile        = errors.New("parent path is a file")
	ErrExistingIsDirectory = errors.New("existing entry is a directory")
	ErrExistingIsFile      = errors.New("existing entry is a file")
	ErrEntryAlreadyExists  = errors.New("entry already exists")
	ErrReadOnly            = errors.New("read only")
	ErrPreconditionFailed  = errors.New("precondition failed")
	ErrTtlNotAllowed       = errors.New("ttl not allowed")
	ErrLockNotHeld         = errors.New("lock not held")
	ErrStoreNotShared      = errors.New("store not shared")
	ErrBucketNameTaken     = errors.New("bucket name is taken")
	ErrBucketDeleted       = errors.New("the bucket was deleted before the write")
)

// NotWriteOwnerReason marks a routed write refused by a filer whose own ring
// names another write owner for the key. Nothing was applied.
const NotWriteOwnerReason = "NOT_WRITE_OWNER"

// NotWriteOwnerMessage starts that refusal's message, which is all a stream
// reply keeps of it.
const NotWriteOwnerMessage = "not the write owner of "

// IsNotWriteOwner reports whether err is a filer's NOT_WRITE_OWNER refusal.
func IsNotWriteOwner(err error) bool {
	st, ok := util.ServerStatus(err)
	if !ok || st.Code() != codes.Unavailable {
		return false
	}
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.GetReason() == NotWriteOwnerReason {
			return true
		}
	}
	return false
}

// FilerErrorToSentinel maps a proto FilerError code to its sentinel error.
// Returns nil for OK or unknown codes.
func FilerErrorToSentinel(code FilerError) error {
	switch code {
	case FilerError_ENTRY_NAME_TOO_LONG:
		return ErrEntryNameTooLong
	case FilerError_PARENT_IS_FILE:
		return ErrParentIsFile
	case FilerError_EXISTING_IS_DIRECTORY:
		return ErrExistingIsDirectory
	case FilerError_EXISTING_IS_FILE:
		return ErrExistingIsFile
	case FilerError_ENTRY_ALREADY_EXISTS:
		return ErrEntryAlreadyExists
	case FilerError_READ_ONLY:
		return ErrReadOnly
	case FilerError_PRECONDITION_FAILED:
		return ErrPreconditionFailed
	case FilerError_TTL_NOT_ALLOWED:
		return ErrTtlNotAllowed
	case FilerError_LOCK_NOT_HELD:
		return ErrLockNotHeld
	case FilerError_STORE_NOT_SHARED:
		return ErrStoreNotShared
	case FilerError_BUCKET_NAME_TAKEN:
		return ErrBucketNameTaken
	case FilerError_BUCKET_DELETED:
		return ErrBucketDeleted
	default:
		return nil
	}
}

// AssignVolumeResponseError returns the failure resp reports, or nil. The error
// keeps the filer's text and, when error_code is set, unwraps to its sentinel so
// callers can match it with errors.Is.
func AssignVolumeResponseError(resp *AssignVolumeResponse) error {
	if resp.Error == "" && resp.ErrorCode == FilerError_OK {
		return nil
	}
	return &codedError{msg: resp.Error, sentinel: FilerErrorToSentinel(resp.ErrorCode)}
}

// IsFilerVerdict reports whether err carries a sentinel that a filer response
// code maps to (see FilerErrorToSentinel). The filer answered over a working
// channel, so the failure is neither transient nor a broken connection,
// whatever its message says. The message names a path, which can contain a
// word such as "transport" that text-based classifiers take for a network
// failure.
func IsFilerVerdict(err error) bool {
	if err == nil {
		return false
	}
	for code := range FilerError_name {
		if sentinel := FilerErrorToSentinel(FilerError(code)); sentinel != nil && errors.Is(err, sentinel) {
			return true
		}
	}
	return false
}

// LegacyReadOnlyError returns an error matching ErrReadOnly when msg is how an
// older filer refused a create on a read-only path, or nil otherwise. Such a
// filer has no FilerError_READ_ONLY in CreateEntryResponse. It fails the create
// with a status-less error instead: codes.Unknown over unary gRPC, or a bare
// message over StreamMutateEntry. The text is the only thing left to match.
func LegacyReadOnlyError(msg string) error {
	if msg != ErrReadOnly.Error() && !strings.HasPrefix(msg, ErrReadOnly.Error()+": ") {
		return nil
	}
	return &codedError{msg: msg, sentinel: ErrReadOnly}
}

// codedError is a filer error message paired with the sentinel of the code
// sent alongside it (nil for OK or an unknown code).
// FilerErrorFromStatus returns err unwrapping to the sentinel of the FilerError
// a filer named as the reason of a gRPC status, for RPCs whose responses carry
// no error code, or err itself otherwise.
func FilerErrorFromStatus(err error) error {
	st, ok := util.ServerStatus(err)
	if !ok {
		return err
	}
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.GetDomain() == "seaweedfs" {
			if sentinel := FilerErrorToSentinel(FilerError(FilerError_value[info.GetReason()])); sentinel != nil {
				return &codedError{msg: st.Message(), sentinel: sentinel}
			}
		}
	}
	return err
}

type codedError struct {
	msg      string
	sentinel error
}

func (e *codedError) Error() string { return e.msg }
func (e *codedError) Unwrap() error { return e.sentinel }

func IsEmpty(event *SubscribeMetadataResponse) bool {
	return event.EventNotification.NewEntry == nil && event.EventNotification.OldEntry == nil
}

func IsCreate(event *SubscribeMetadataResponse) bool {
	return event.EventNotification.NewEntry != nil && event.EventNotification.OldEntry == nil
}

func IsUpdate(event *SubscribeMetadataResponse) bool {
	return event.EventNotification.NewEntry != nil &&
		event.EventNotification.OldEntry != nil &&
		event.Directory == MetadataEventTargetDirectory(event) &&
		event.EventNotification.NewEntry.Name == event.EventNotification.OldEntry.Name
}

func IsDelete(event *SubscribeMetadataResponse) bool {
	return event.EventNotification.NewEntry == nil && event.EventNotification.OldEntry != nil
}

func IsRename(event *SubscribeMetadataResponse) bool {
	return event.EventNotification.NewEntry != nil &&
		event.EventNotification.OldEntry != nil &&
		(event.Directory != MetadataEventTargetDirectory(event) ||
			event.EventNotification.NewEntry.Name != event.EventNotification.OldEntry.Name)
}

func MetadataEventSourceDirectory(event *SubscribeMetadataResponse) string {
	if event == nil {
		return ""
	}
	return event.Directory
}

// IsCleanlyPlaced reports whether dir and the name of entry are the one spelling
// of its path. Earlier filers took an upload to "/a/%2Fb" as an entry "b" of
// "/a/", which dir and name would bring to "/a/b" elsewhere.
func (entry *Entry) IsCleanlyPlaced(dir string) bool {
	return util.FullPath(dir).IsClean() && (entry.GetName() != "" || dir == "/")
}

// HasCleanPaths reports whether the entries of an event are cleanly placed.
func HasCleanPaths(event *SubscribeMetadataResponse) bool {
	message := event.GetEventNotification()
	return (message.GetOldEntry() == nil || message.OldEntry.IsCleanlyPlaced(event.Directory)) &&
		(message.GetNewEntry() == nil || message.NewEntry.IsCleanlyPlaced(MetadataEventTargetDirectory(event)))
}

func MetadataEventTargetDirectory(event *SubscribeMetadataResponse) string {
	if event == nil {
		return ""
	}
	if event.EventNotification != nil && event.EventNotification.NewParentPath != "" {
		return event.EventNotification.NewParentPath
	}
	return event.Directory
}

func metadataEventSourceEntryName(event *SubscribeMetadataResponse) string {
	if event == nil || event.EventNotification == nil {
		return ""
	}
	if event.EventNotification.OldEntry != nil {
		return event.EventNotification.OldEntry.Name
	}
	if event.EventNotification.NewEntry != nil {
		return event.EventNotification.NewEntry.Name
	}
	return ""
}

func metadataEventTargetEntryName(event *SubscribeMetadataResponse) string {
	if event == nil || event.EventNotification == nil {
		return ""
	}
	if event.EventNotification.NewEntry != nil {
		return event.EventNotification.NewEntry.Name
	}
	if event.EventNotification.OldEntry != nil {
		return event.EventNotification.OldEntry.Name
	}
	return ""
}

func MetadataEventSourceFullPath(event *SubscribeMetadataResponse) string {
	return util.Join(MetadataEventSourceDirectory(event), metadataEventSourceEntryName(event))
}

func MetadataEventTargetFullPath(event *SubscribeMetadataResponse) string {
	return util.Join(MetadataEventTargetDirectory(event), metadataEventTargetEntryName(event))
}

func MetadataEventTouchesDirectory(event *SubscribeMetadataResponse, dir string) bool {
	if MetadataEventSourceDirectory(event) == dir {
		return true
	}
	return event != nil &&
		event.EventNotification != nil &&
		event.EventNotification.NewEntry != nil &&
		MetadataEventTargetDirectory(event) == dir
}

func MetadataEventMatchesSubscription(event *SubscribeMetadataResponse, pathPrefix string, pathPrefixes []string, directories []string) bool {
	if event == nil {
		return false
	}

	if metadataEventMatchesPath(MetadataEventSourceFullPath(event), MetadataEventSourceDirectory(event), pathPrefix, pathPrefixes, directories) {
		return true
	}

	return event.EventNotification != nil &&
		event.EventNotification.NewEntry != nil &&
		metadataEventMatchesPath(MetadataEventTargetFullPath(event), MetadataEventTargetDirectory(event), pathPrefix, pathPrefixes, directories)
}

func metadataEventMatchesPath(fullPath, dirPath, pathPrefix string, pathPrefixes []string, directories []string) bool {
	if hasPrefixIn(fullPath, pathPrefixes) {
		return true
	}
	if matchByDirectory(dirPath, directories) {
		return true
	}
	return strings.HasPrefix(fullPath, pathPrefix)
}

// MetadataDirectoryMayMatchSubscription reports whether an event in dir could
// match the subscription, before the event is decoded. It errs toward true.
func MetadataDirectoryMayMatchSubscription(dir []byte, pathPrefix string, pathPrefixes []string, directories []string) bool {
	if pathPrefix == "" || len(dir) == 0 || directoryMayHavePrefix(dir, pathPrefix) {
		return true
	}
	for _, p := range pathPrefixes {
		if directoryMayHavePrefix(dir, p) {
			return true
		}
	}
	for _, d := range directories {
		if string(dir) == d {
			return true
		}
	}
	// matching cleans the joined path, so only a clean dir can be ruled out
	for i := 0; i+1 < len(dir); i++ {
		if dir[i] != '/' {
			continue
		}
		// an empty name, "." or "..", but not a hidden one like ".cache"
		end := i + 1
		for end < len(dir) && end < i+3 && dir[end] == '.' {
			end++
		}
		if end == len(dir) || dir[end] == '/' {
			return true
		}
	}
	return false
}

// directoryMayHavePrefix reports whether some path dir/<name> can start with
// prefix: dir+"/" and prefix agree on their common length.
func directoryMayHavePrefix(dir []byte, prefix string) bool {
	n := min(len(dir), len(prefix))
	if string(dir[:n]) != prefix[:n] {
		return false
	}
	if len(prefix) <= len(dir) || dir[len(dir)-1] == '/' {
		return true
	}
	return prefix[len(dir)] == '/'
}

func hasPrefixIn(text string, prefixes []string) bool {
	for _, p := range prefixes {
		if strings.HasPrefix(text, p) {
			return true
		}
	}
	return false
}

func matchByDirectory(dirPath string, directories []string) bool {
	for _, dir := range directories {
		if dirPath == dir {
			return true
		}
	}
	return false
}

var _ = ptrie.KeyProvider(&FilerConf_PathConf{})

func (fp *FilerConf_PathConf) Key() interface{} {
	key, _ := proto.Marshal(fp)
	return string(key)
}

// PlacementOnlyKey asks AssignVolume to resolve the storage rule without
// allocating a file ID. Older filers return a full assignment, also usable.
const PlacementOnlyKey = "weed-placement-only"

// RequireBucketKey has CreateEntry and ObjectTransaction answer BUCKET_DELETED
// when the bucket of a new entry is missing, instead of making the bucket.
// Nothing was stored then.
// Older filers ignore it.
const RequireBucketKey = "weed-require-bucket"

func WithBucketRequired(ctx context.Context) context.Context {
	if md, _ := metadata.FromOutgoingContext(ctx); len(md.Get(RequireBucketKey)) > 0 {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, RequireBucketKey, "true")
}

// BucketInodeKey carries the inode of the bucket (ShownInode) that the caller decided
// a write for. CreateEntry, ObjectTransaction and AtomicRenameEntry answer as for
// RequireBucketKey when the bucket at the path of the new entry has another one: it
// was deleted and made again.
// Older filers ignore it.
const BucketInodeKey = "weed-bucket-inode"

func WithBucketInode(ctx context.Context, inode uint64) context.Context {
	return metadata.AppendToOutgoingContext(ctx, BucketInodeKey, strconv.FormatUint(inode, 10))
}

// BucketInode returns what the caller that ctx serves sent as BucketInodeKey, or 0.
func BucketInode(ctx context.Context) uint64 {
	v := metadata.ValueFromIncomingContext(ctx, BucketInodeKey)
	if len(v) == 0 {
		return 0
	}
	inode, _ := strconv.ParseUint(v[0], 10, 64)
	return inode
}

// BucketRequired reports whether the caller that ctx serves sent RequireBucketKey.
func BucketRequired(ctx context.Context) bool {
	v := metadata.ValueFromIncomingContext(ctx, RequireBucketKey)
	return len(v) > 0 && v[0] == "true"
}
