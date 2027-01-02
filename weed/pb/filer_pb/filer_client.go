package filer_pb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var (
	OS_UID = uint32(os.Getuid())
	OS_GID = uint32(os.Getgid())
)

type FilerClient interface {
	WithFilerClient(streamingMode bool, fn func(SeaweedFilerClient) error) error // 15 implementation
	AdjustedUrl(location *Location) string
	GetDataCenter() string
}

// GetEntry returns the entry together with the log position the filer stamped
// for it and the signature of the filer that stamped it — positions are only
// comparable within one filer's clock. Both are zero against a filer that does
// not stamp them.
func GetEntry(ctx context.Context, filerClient FilerClient, fullFilePath util.FullPath) (entry *Entry, logTsNs int64, logSignature int32, err error) {

	dir, name := fullFilePath.DirAndName()

	err = filerClient.WithFilerClient(false, func(client SeaweedFilerClient) error {

		request := &LookupDirectoryEntryRequest{
			Directory: dir,
			Name:      name,
		}

		// glog.V(3).Infof("read %s request: %v", fullFilePath, request)
		resp, err := LookupEntry(ctx, client, request)
		if err != nil {
			glog.V(3).InfofCtx(ctx, "read %s: %v", fullFilePath, err)
			return err
		}

		if resp.Entry == nil {
			// glog.V(3).Infof("read %s entry: %v", fullFilePath, entry)
			return nil
		}

		entry = resp.Entry
		logTsNs = resp.LogTsNs
		logSignature = resp.LogSignature
		return nil
	})

	return
}

// LogPosition returns how far into the metadata log the filer's reads go: they
// show every change up to there, and what they do not show yet comes after it.
// A client that keeps what it reads follows the log from the position it took
// before its first read. The time on its own clock is no such position: the
// clock can be ahead of the filer's, and the filer can still be behind other
// filers, whose changes keep the time they were made at.
//
// It comes with the lookup of "/", which is not stored. The lookup of another
// entry tells the position of its last change if that is later, and an earlier
// change to something else can still be on its way then. A client that may only
// read below dir lists dir instead: the position of a listing is not raised by
// what it shows. A filer that does not tell the position gives 0.
func LogPosition(ctx context.Context, client SeaweedFilerClient, dir util.FullPath) (tsNs int64, err error) {
	resp, err := client.LookupDirectoryEntry(ctx, &LookupDirectoryEntryRequest{Directory: "/"})
	if status.Code(err) == codes.PermissionDenied && dir != "/" {
		return DoSeaweedListWithSnapshot(ctx, client, dir, "", func(*Entry, bool) error { return nil }, "", false, 1, 0)
	}
	return resp.GetLogTsNs(), err
}

// ListSnapshotTsNsTrailerKey carries the listing snapshot in the ListEntries
// stream trailer, so empty listings can convey it without a response older
// consumers would mistake for an entry.
const ListSnapshotTsNsTrailerKey = "sw-list-snapshot-ts-ns"

// TraverseModeHeaderKey is gRPC metadata on a TraverseBfsMetadata stream. As
// request metadata, TraverseModeSnapshot asks for the entries from one store
// snapshot (any order, entry_ts_ns left 0) instead of a breadth-first walk.
// TraverseModeSnapshotAsListed asks for what a walk of that snapshot would give:
// each directory before what is in it, and no entry that has expired or whose
// directory is gone. As a
// response header it says what the filer did, TraverseModeSnapshot for both or
// TraverseModeBfs. An older filer sends none.
const (
	TraverseModeHeaderKey        = "sw-traverse-mode"
	TraverseModeSnapshot         = "snapshot"
	TraverseModeSnapshotAsListed = "snapshot-as-listed"
	TraverseModeBfs              = "bfs"
)

// FilerCopiesKey asks for a change to be answered once this many copies of the
// bucket have it: 0 for none, 1 if it is not set.
const FilerCopiesKey = "sw-filer-copies"

type EachEntryFunction func(entry *Entry, isLast bool) error

func ReadDirAllEntries(ctx context.Context, filerClient FilerClient, fullDirPath util.FullPath, prefix string, fn EachEntryFunction) (err error) {
	_, err = ReadDirAllEntriesWithSnapshot(ctx, filerClient, fullDirPath, prefix, fn)
	return err
}

func ReadDirAllEntriesWithSnapshot(ctx context.Context, filerClient FilerClient, fullDirPath util.FullPath, prefix string, fn EachEntryFunction) (snapshotTsNs int64, err error) {
	var counter uint32
	var startFrom string
	var counterFunc = func(entry *Entry, isLast bool) error {
		counter++
		startFrom = entry.Name
		return fn(entry, isLast)
	}

	var paginationLimit uint32 = 10000

	if snapshotTsNs, err = doListWithSnapshot(ctx, filerClient, fullDirPath, prefix, counterFunc, "", false, paginationLimit, 0); err != nil {
		return snapshotTsNs, err
	}

	for counter == paginationLimit {
		counter = 0
		lastStartFrom := startFrom
		if _, err = doListWithSnapshot(ctx, filerClient, fullDirPath, prefix, counterFunc, startFrom, false, paginationLimit, snapshotTsNs); err != nil {
			return snapshotTsNs, err
		}
		// A full page that ends on the name it started from would loop forever;
		// a store whose ordering does not advance past the cursor causes this.
		if counter == paginationLimit && startFrom == lastStartFrom {
			return snapshotTsNs, fmt.Errorf("list %s: pagination stuck at %q", fullDirPath, startFrom)
		}
	}

	return snapshotTsNs, nil
}

func List(ctx context.Context, filerClient FilerClient, parentDirectoryPath, prefix string, fn EachEntryFunction, startFrom string, inclusive bool, limit uint32) (err error) {
	_, err = doListWithSnapshot(ctx, filerClient, util.FullPath(parentDirectoryPath), prefix, fn, startFrom, inclusive, limit, 0)
	return err
}

// doListWithSnapshot lists one page. The filer client runs the listing again
// when a filer fails it midway; it then resumes after the last entry fn took.
func doListWithSnapshot(ctx context.Context, filerClient FilerClient, fullDirPath util.FullPath, prefix string, fn EachEntryFunction, startFrom string, inclusive bool, limit uint32, snapshotTsNs int64) (actualSnapshotTsNs int64, err error) {
	var taken uint32
	take := func(entry *Entry, isLast bool) error {
		if err := fn(entry, isLast); err != nil {
			return err
		}
		taken++
		startFrom, inclusive = entry.Name, false
		return nil
	}
	err = filerClient.WithFilerClient(false, func(client SeaweedFilerClient) error {
		remaining := limit
		// what was taken came with no position, and one for the rest covers none of it
		takenUnplaced := false
		if taken > 0 {
			snapshotTsNs = actualSnapshotTsNs
			takenUnplaced = snapshotTsNs == 0
			if limit != 0 {
				if remaining -= taken; remaining == 0 {
					return nil
				}
			}
		}
		actualSnapshotTsNs, err = DoSeaweedListWithSnapshot(ctx, client, fullDirPath, prefix, take, startFrom, inclusive, remaining, snapshotTsNs)
		if takenUnplaced {
			actualSnapshotTsNs = 0
		}
		return err
	})
	return actualSnapshotTsNs, err
}

func SeaweedList(ctx context.Context, client SeaweedFilerClient, parentDirectoryPath, prefix string, fn EachEntryFunction, startFrom string, inclusive bool, limit uint32) (err error) {
	return doSeaweedList(ctx, client, util.FullPath(parentDirectoryPath), prefix, fn, startFrom, inclusive, limit)
}

func doSeaweedList(ctx context.Context, client SeaweedFilerClient, fullDirPath util.FullPath, prefix string, fn EachEntryFunction, startFrom string, inclusive bool, limit uint32) (err error) {
	_, err = DoSeaweedListWithSnapshot(ctx, client, fullDirPath, prefix, fn, startFrom, inclusive, limit, 0)
	return err
}

func DoSeaweedListWithSnapshot(ctx context.Context, client SeaweedFilerClient, fullDirPath util.FullPath, prefix string, fn EachEntryFunction, startFrom string, inclusive bool, limit uint32, snapshotTsNs int64) (actualSnapshotTsNs int64, err error) {
	// Redundancy limit to make it correctly judge whether it is the last file.
	redLimit := limit

	if limit < math.MaxInt32 && limit != 0 {
		redLimit = limit + 1
	}
	if redLimit > math.MaxInt32 {
		redLimit = math.MaxInt32
	}
	request := &ListEntriesRequest{
		Directory:          string(fullDirPath),
		Prefix:             prefix,
		StartFromFileName:  startFrom,
		Limit:              redLimit,
		InclusiveStartFrom: inclusive,
		SnapshotTsNs:       snapshotTsNs,
		OmitChunks:         ChunksOmitted(ctx),
	}

	// Preserve the caller-requested snapshot so pagination uses the same
	// boundary across pages. For first requests (snapshotTsNs==0) we do NOT
	// synthesize a client-side timestamp — if the server returns no entries,
	// we return 0 so callers like CompleteDirectoryBuild know no server
	// snapshot was received and can replay all buffered events without
	// clock-skew-sensitive filtering.
	actualSnapshotTsNs = snapshotTsNs

	glog.V(4).InfofCtx(ctx, "read directory: %v", request)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := client.ListEntries(ctx, request)
	if err != nil {
		// fullDirPath is the caller's bucket and prefix; keep the status the filer
		// sent so a retry is decided on that rather than on this message
		return actualSnapshotTsNs, fmt.Errorf("list %s: %w", fullDirPath, err)
	}

	var prevEntry *Entry
	count := 0
	for {
		resp, recvErr := stream.Recv()
		if recvErr != nil {
			if recvErr == io.EOF {
				if prevEntry != nil {
					if err := fn(prevEntry, true); err != nil {
						return actualSnapshotTsNs, err
					}
				}
				// An empty listing carries no in-band snapshot (a snapshot-only
				// response would be read as an entry by older consumers); newer
				// filers send it in the stream trailer instead.
				if actualSnapshotTsNs == 0 {
					if values := stream.Trailer().Get(ListSnapshotTsNsTrailerKey); len(values) > 0 {
						if trailerTsNs, parseErr := strconv.ParseInt(values[0], 10, 64); parseErr == nil {
							actualSnapshotTsNs = trailerTsNs
						}
					}
				}
				break
			} else {
				return actualSnapshotTsNs, recvErr
			}
		}
		if resp.SnapshotTsNs != 0 {
			actualSnapshotTsNs = resp.SnapshotTsNs
		}
		if prevEntry != nil {
			if err := fn(prevEntry, false); err != nil {
				return actualSnapshotTsNs, err
			}
		}
		prevEntry = resp.Entry
		count++
		if limit != 0 && uint64(count) > uint64(limit) {
			prevEntry = nil
		}
	}

	return actualSnapshotTsNs, nil
}

func Exists(ctx context.Context, filerClient FilerClient, parentDirectoryPath string, entryName string, isDirectory bool) (exists bool, err error) {

	err = filerClient.WithFilerClient(false, func(client SeaweedFilerClient) error {

		request := &LookupDirectoryEntryRequest{
			Directory: parentDirectoryPath,
			Name:      entryName,
		}

		glog.V(4).InfofCtx(ctx, "exists entry %v/%v: %v", parentDirectoryPath, entryName, request)
		resp, err := LookupEntry(ctx, client, request)
		if err != nil {
			if err == ErrNotFound {
				exists = false
				return nil
			}
			glog.V(0).InfofCtx(ctx, "exists entry %v: %v", request, err)
			return fmt.Errorf("exists entry %s/%s: %v", parentDirectoryPath, entryName, err)
		}

		exists = resp.Entry.IsDirectory == isDirectory

		return nil
	})

	return
}

func Mkdir(ctx context.Context, filerClient FilerClient, parentDirectoryPath string, dirName string, fn func(entry *Entry)) error {
	return filerClient.WithFilerClient(false, func(client SeaweedFilerClient) error {
		return DoMkdir(ctx, client, parentDirectoryPath, dirName, fn)
	})
}

// MkdirExclusive is Mkdir that never replaces an entry already at the path:
// the create is O_EXCL and a taken name answers ErrEntryAlreadyExists. The
// taken name leaves the callback as a result, not an error: failover counts a
// callback error against the filer and retries on the next one.
func MkdirExclusive(ctx context.Context, filerClient FilerClient, parentDirectoryPath string, dirName string, fn func(entry *Entry)) error {
	var taken error
	err := filerClient.WithFilerClient(false, func(client SeaweedFilerClient) error {
		err := doMkdir(ctx, client, parentDirectoryPath, dirName, true, nil, fn)
		if errors.Is(err, ErrEntryAlreadyExists) || errors.Is(err, ErrBucketNameTaken) {
			taken = err
			return nil
		}
		return err
	})
	if err == nil {
		err = taken
	}
	return err
}

// MkdirIf is Mkdir whose create commits only while cond holds for the entry at
// the path; the filer evaluates it under the path lock. A failed condition
// answers ErrPreconditionFailed as a result, not an error: failover counts a
// callback error against the filer and retries on the next one.
func MkdirIf(ctx context.Context, filerClient FilerClient, parentDirectoryPath string, dirName string, cond *WriteCondition, fn func(entry *Entry)) error {
	var refused error
	err := filerClient.WithFilerClient(false, func(client SeaweedFilerClient) error {
		err := doMkdir(ctx, client, parentDirectoryPath, dirName, false, cond, fn)
		if errors.Is(err, ErrPreconditionFailed) {
			refused = err
			return nil
		}
		return err
	})
	if err == nil {
		err = refused
	}
	return err
}

func DoMkdir(ctx context.Context, client SeaweedFilerClient, parentDirectoryPath string, dirName string, fn func(entry *Entry)) error {
	return doMkdir(ctx, client, parentDirectoryPath, dirName, false, nil, fn)
}

func doMkdir(ctx context.Context, client SeaweedFilerClient, parentDirectoryPath string, dirName string, exclusive bool, cond *WriteCondition, fn func(entry *Entry)) error {
	entry := &Entry{
		Name:        dirName,
		IsDirectory: true,
		Attributes: &FuseAttributes{
			Mtime:    time.Now().Unix(),
			Crtime:   time.Now().Unix(),
			FileMode: uint32(0777 | os.ModeDir),
			Uid:      OS_UID,
			Gid:      OS_GID,
		},
	}

	if fn != nil {
		fn(entry)
	}

	request := &CreateEntryRequest{
		Directory: parentDirectoryPath,
		Entry:     entry,
		OExcl:     exclusive,
		Condition: cond,
	}

	glog.V(1).InfofCtx(ctx, "mkdir: %v", request)
	if err := CreateEntry(ctx, client, request); err != nil {
		// A failed condition is the answer the caller asked for, not a fault.
		if errors.Is(err, ErrPreconditionFailed) {
			glog.V(1).InfofCtx(ctx, "mkdir %v: %v", request, err)
		} else {
			glog.V(0).InfofCtx(ctx, "mkdir %v: %v", request, err)
		}
		return fmt.Errorf("mkdir %s/%s: %w", parentDirectoryPath, dirName, err)
	}

	return nil
}

func MkFile(ctx context.Context, filerClient FilerClient, parentDirectoryPath string, fileName string, chunks []*FileChunk, fn func(entry *Entry)) error {
	return MkFileIf(ctx, filerClient, parentDirectoryPath, fileName, nil, chunks, fn)
}

// MkFileIf creates the file only while cond holds for the entry at the path, as
// MkdirIf does a directory.
func MkFileIf(ctx context.Context, filerClient FilerClient, parentDirectoryPath string, fileName string, cond *WriteCondition, chunks []*FileChunk, fn func(entry *Entry)) error {
	var refused error
	err := filerClient.WithFilerClient(false, func(client SeaweedFilerClient) error {

		entry := &Entry{
			Name:        fileName,
			IsDirectory: false,
			Attributes: &FuseAttributes{
				Mtime:    time.Now().Unix(),
				Crtime:   time.Now().Unix(),
				FileMode: uint32(0770),
				Uid:      OS_UID,
				Gid:      OS_GID,
			},
			Chunks: chunks,
		}

		if fn != nil {
			fn(entry)
		}

		request := &CreateEntryRequest{
			Directory: parentDirectoryPath,
			Entry:     entry,
			Condition: cond,
		}

		glog.V(1).InfofCtx(ctx, "create file: %s/%s", parentDirectoryPath, fileName)
		if err := CreateEntry(ctx, client, request); err != nil {
			if errors.Is(err, ErrPreconditionFailed) {
				refused = fmt.Errorf("create file %s/%s: %w", parentDirectoryPath, fileName, err)
				return nil
			}
			glog.V(0).InfofCtx(ctx, "create file %s/%s: %v", parentDirectoryPath, fileName, err)
			return fmt.Errorf("create file %s/%s: %w", parentDirectoryPath, fileName, err)
		}

		return nil
	})
	if err == nil {
		err = refused
	}
	return err
}

func Remove(ctx context.Context, filerClient FilerClient, parentDirectoryPath, name string, isDeleteData, isRecursive, ignoreRecursiveErr, isFromOtherCluster bool, signatures []int32) error {
	_, err := RemoveWithResponse(ctx, filerClient, parentDirectoryPath, name, isDeleteData, isRecursive, ignoreRecursiveErr, isFromOtherCluster, signatures)
	return err
}

func DoRemove(ctx context.Context, client SeaweedFilerClient, parentDirectoryPath string, name string, isDeleteData bool, isRecursive bool, ignoreRecursiveErr bool, isFromOtherCluster bool, signatures []int32) error {
	_, err := DoRemoveWithResponse(ctx, client, parentDirectoryPath, name, isDeleteData, isRecursive, ignoreRecursiveErr, isFromOtherCluster, signatures)
	return err
}

func RemoveWithResponse(ctx context.Context, filerClient FilerClient, parentDirectoryPath, name string, isDeleteData, isRecursive, ignoreRecursiveErr, isFromOtherCluster bool, signatures []int32) (*DeleteEntryResponse, error) {
	var resp *DeleteEntryResponse
	err := filerClient.WithFilerClient(false, func(client SeaweedFilerClient) error {
		var innerErr error
		resp, innerErr = DoRemoveWithResponse(ctx, client, parentDirectoryPath, name, isDeleteData, isRecursive, ignoreRecursiveErr, isFromOtherCluster, signatures)
		return innerErr
	})
	return resp, err
}

func DoRemoveWithResponse(ctx context.Context, client SeaweedFilerClient, parentDirectoryPath string, name string, isDeleteData bool, isRecursive bool, ignoreRecursiveErr bool, isFromOtherCluster bool, signatures []int32) (*DeleteEntryResponse, error) {
	deleteEntryRequest := &DeleteEntryRequest{
		Directory:            parentDirectoryPath,
		Name:                 name,
		IsDeleteData:         isDeleteData,
		IsRecursive:          isRecursive,
		IgnoreRecursiveError: ignoreRecursiveErr,
		IsFromOtherCluster:   isFromOtherCluster,
		Signatures:           signatures,
	}
	return DoRemoveRequest(ctx, client, deleteEntryRequest)
}

func DoRemoveRequest(ctx context.Context, client SeaweedFilerClient, deleteEntryRequest *DeleteEntryRequest) (*DeleteEntryResponse, error) {
	if resp, err := client.DeleteEntry(ctx, deleteEntryRequest); err != nil {
		if strings.Contains(err.Error(), ErrNotFound.Error()) {
			return nil, nil
		}
		return nil, err
	} else {
		if resp.Error != "" {
			if strings.Contains(resp.Error, ErrNotFound.Error()) {
				return nil, nil
			}
			return nil, errors.New(resp.Error)
		}
		return resp, nil
	}
}
