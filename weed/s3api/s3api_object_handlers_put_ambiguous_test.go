package s3api

import (
	"bytes"
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// fakeVolumeServer serves the two volume-server calls putToFiler makes: chunk
// uploads over HTTP and BatchDelete over gRPC. Deleted fids are recorded so a
// test can tell whether chunk cleanup ran.
type fakeVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	httpAddr string
	grpcPort uint32

	mu          sync.Mutex
	deletedFids []string
	stored      map[string][]byte
	// uploadStatus, when set, answers every upload with that status the way
	// an over-budget volume server does; uploads counts the POSTs.
	uploadStatus int
	uploads      int
	// storeFirst, with uploadStatus set, lets the first storeFirst uploads
	// land before the refusals start.
	storeFirst int
	// holdBatchDelete, when set, makes BatchDelete wait until it is closed.
	holdBatchDelete chan struct{}
	// holdUploads makes an upload read its body, then wait for the request to
	// be cancelled; uploadsHeld and uploadsCancelled count them. gotUpload is
	// signalled (once per held upload) when the body has been read.
	holdUploads      bool
	uploadsHeld      int
	uploadsCancelled int
	gotUpload        chan struct{}
	// httpDeletedFids records the fids the gateway's own cleanup DELETEs over
	// HTTP (a failed chunk write), as opposed to BatchDelete's orphan cleanup.
	httpDeletedFids []string
	// beforeRead and beforeStore run when a chunk GET arrives and after a
	// chunk POST has read its body (before the chunk is stored), letting a
	// test order or hold the legs of a concurrent copy. Set before use.
	beforeRead  func(fid string)
	beforeStore func(fid string)
	// readStatus, when set, answers every chunk GET with that status the way
	// a volume server refusing reads for load does. Set before use.
	readStatus int
}

func (f *fakeVolumeServer) BatchDelete(_ context.Context, req *volume_server_pb.BatchDeleteRequest) (*volume_server_pb.BatchDeleteResponse, error) {
	f.mu.Lock()
	hold := f.holdBatchDelete
	f.mu.Unlock()
	if hold != nil {
		<-hold
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	resp := &volume_server_pb.BatchDeleteResponse{}
	for _, fid := range req.FileIds {
		f.deletedFids = append(f.deletedFids, fid)
		resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{FileId: fid, Status: http.StatusAccepted})
	}
	return resp, nil
}

func (f *fakeVolumeServer) deleted() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.deletedFids...)
}

func (f *fakeVolumeServer) httpDeleted() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.httpDeletedFids...)
}

func startFakeVolumeServer(t *testing.T) *fakeVolumeServer {
	t.Helper()
	v := &fakeVolumeServer{stored: map[string][]byte{}}
	upload := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fid := strings.TrimPrefix(r.URL.Path, "/")
		if r.Method == http.MethodDelete {
			v.mu.Lock()
			v.httpDeletedFids = append(v.httpDeletedFids, fid)
			delete(v.stored, fid)
			v.mu.Unlock()
			w.WriteHeader(http.StatusAccepted)
			return
		}
		if r.Method == http.MethodGet {
			if v.beforeRead != nil {
				v.beforeRead(fid)
			}
			if v.readStatus != 0 {
				w.WriteHeader(v.readStatus)
				return
			}
			v.mu.Lock()
			data, ok := v.stored[fid]
			v.mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if rg := r.Header.Get("Range"); rg != "" {
				var start, end int
				fmt.Sscanf(rg, "bytes=%d-%d", &start, &end)
				if end >= len(data) {
					end = len(data) - 1
				}
				w.WriteHeader(http.StatusPartialContent)
				w.Write(data[start : end+1])
				return
			}
			w.Write(data)
			return
		}
		if r.Method == http.MethodHead {
			v.mu.Lock()
			_, ok := v.stored[fid]
			v.mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		v.mu.Lock()
		status := v.uploadStatus
		if r.Method == http.MethodPost {
			v.uploads++
			if v.uploads <= v.storeFirst {
				status = 0
			}
		} else {
			status = 0
		}
		v.mu.Unlock()
		if status != 0 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(status)
			io.WriteString(w, `{"error":"volume server upload limit"}`)
			return
		}
		data, _ := io.ReadAll(r.Body)
		v.mu.Lock()
		hold := v.holdUploads && r.Method == http.MethodPost
		if hold {
			v.uploadsHeld++
		}
		v.mu.Unlock()
		if hold {
			select {
			case v.gotUpload <- struct{}{}:
			default:
			}
			<-r.Context().Done()
			v.mu.Lock()
			v.uploadsCancelled++
			v.mu.Unlock()
			return
		}
		if v.beforeStore != nil && r.Method == http.MethodPost {
			v.beforeStore(fid)
		}
		v.mu.Lock()
		v.stored[fid] = data
		v.mu.Unlock()
		w.Header().Set("Content-MD5", r.Header.Get("Content-MD5"))
		w.WriteHeader(http.StatusCreated)
		io.WriteString(w, `{"size":1}`)
	}))
	t.Cleanup(upload.Close)
	v.httpAddr = strings.TrimPrefix(upload.URL, "http://")

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcSrv := grpc.NewServer()
	volume_server_pb.RegisterVolumeServerServer(grpcSrv, v)
	go grpcSrv.Serve(lis)
	t.Cleanup(grpcSrv.Stop)
	v.grpcPort = uint32(lis.Addr().(*net.TCPAddr).Port)
	pb.InvalidateGrpcConnection(lis.Addr().String())
	return v
}

// ambiguousPutFiler fakes the filer calls putToFiler makes. CreateEntry can
// apply the write and still return an error — the ambiguous outcome a
// restarting owner filer produces for issue 11366.
type ambiguousPutFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	volume *fakeVolumeServer

	mu            sync.Mutex
	entries       map[string]*filer_pb.Entry
	txnCount      int
	txnCheck      func(req *filer_pb.ObjectTransactionRequest)
	apply         bool
	ignoreAltKey  bool
	createErr     error
	respError     string
	respCode      filer_pb.FilerError
	lookupErr     error
	lookupFailKey string
	updateErr     error
	updateFailKey string
	nextKey       uint64
	// assignBudgets is the time each assign had left on its deadline when it
	// reached the filer.
	assignBudgets []time.Duration
	// supersede, once, swaps in a concurrent write's entry as the routed
	// transaction or a create commits — issue 11631's client retry. txnNoApply models a
	// transaction that failed before applying (e.g. its forward was refused).
	supersede  *filer_pb.Entry
	txnErr     error
	txnNoApply bool
	// txnResp, when set, is the transaction's answer and nothing is applied.
	txnResp *filer_pb.ObjectTransactionResponse
	// beforeCreate runs inside CreateEntry's lock, before the condition is
	// evaluated, letting a test land a racing write at the worst moment;
	// beforeUpdate does the same inside UpdateEntry.
	// beforeLookup runs inside LookupDirectoryEntry, letting a test delete a
	// just-committed entry before recovery reads it.
	beforeCreate func()
	beforeUpdate func()
	beforeLookup func(key string)
	// beforeDelete runs inside DeleteEntry's lock, before the entry is removed.
	beforeDelete func()
	// afterTxn runs once a transaction has committed, outside the lock, so a
	// test can land a racing request before the caller sees the response.
	afterTxn     func(req *filer_pb.ObjectTransactionRequest)
	beforeAssign func()
	stores       int
	conds        []*filer_pb.WriteCondition
	updateConds  []*filer_pb.WriteCondition
	// listsShuffled lists a directory in no order, as Elasticsearch does.
	listsShuffled bool
}

func (f *ambiguousPutFiler) AssignVolume(ctx context.Context, _ *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if deadline, ok := ctx.Deadline(); ok {
		f.assignBudgets = append(f.assignBudgets, time.Until(deadline))
	}
	if f.beforeAssign != nil {
		f.beforeAssign()
	}
	f.nextKey++
	return &filer_pb.AssignVolumeResponse{
		FileId: fmt.Sprintf("3,%016x%08x", f.nextKey, uint32(f.nextKey)),
		Count:  1,
		Location: &filer_pb.Location{
			Url:       f.volume.httpAddr,
			PublicUrl: f.volume.httpAddr,
			GrpcPort:  f.volume.grpcPort,
		},
	}, nil
}

func (f *ambiguousPutFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.beforeCreate != nil {
		f.beforeCreate()
	}
	f.conds = append(f.conds, req.Condition)
	key := req.Directory + "/" + req.Entry.Name
	if !putConditionSatisfied(req.Condition, f.entries[key]) {
		return &filer_pb.CreateEntryResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
	}
	if f.apply {
		entry := proto.Clone(req.Entry).(*filer_pb.Entry)
		filer_pb.BeforeEntrySerialization(entry.Chunks)
		f.entries[key] = entry
		f.stores++
		if f.supersede != nil {
			f.entries[key], f.supersede = f.supersede, nil
		}
	}
	if f.createErr != nil {
		return nil, f.createErr
	}
	return &filer_pb.CreateEntryResponse{Error: f.respError, ErrorCode: f.respCode}, nil
}

// putConditionSatisfied mirrors the filer's clauseSatisfied for the condition
// kinds the ambiguous-route recovery and the directory marker write emit.
func putConditionSatisfied(cond *filer_pb.WriteCondition, current *filer_pb.Entry) bool {
	for _, c := range cond.GetClauses() {
		switch c.Kind {
		case filer_pb.WriteCondition_IF_NOT_EXISTS:
			if current != nil {
				return false
			}
		case filer_pb.WriteCondition_IF_ETAG_MATCH:
			if current == nil || !slices.Contains(c.Etags, filer.ETag(current)) {
				return false
			}
		case filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL:
			if v, ok := current.GetExtended()[c.ExtKey]; ok && string(v) == c.ExtValue {
				return false
			}
		case filer_pb.WriteCondition_IF_EXTENDED_TIME_ELAPSED:
			if current == nil || c.GateKey != "" && string(current.GetExtended()[c.GateKey]) != c.GateValue {
				continue
			}
			if v, ok := current.GetExtended()[c.ExtKey]; ok {
				if deadline, err := strconv.ParseInt(strings.TrimSpace(string(v)), 10, 64); err != nil || deadline > time.Now().Unix() {
					return false
				}
			}
		case filer_pb.WriteCondition_NONE:
		case filer_pb.WriteCondition_IF_CHUNKS_EQUAL:
			counts := map[string]int{}
			for _, fid := range c.Fids {
				counts[fid]++
			}
			for _, chunk := range current.GetChunks() {
				if counts[chunk.GetFileIdString()] == 0 {
					return false
				}
				counts[chunk.GetFileIdString()]--
			}
			if len(current.GetChunks()) != len(c.Fids) {
				return false
			}
		case filer_pb.WriteCondition_IF_ENTRY_EQUAL:
			if current == nil || c.ExpectedEntry == nil {
				if current != nil || c.ExpectedEntry != nil {
					return false
				}
				continue
			}
			expected := proto.Clone(c.ExpectedEntry).(*filer_pb.Entry)
			filer_pb.BeforeEntrySerialization(expected.Chunks)
			actual := proto.Clone(current).(*filer_pb.Entry)
			filer_pb.BeforeEntrySerialization(actual.Chunks)
			if !proto.Equal(filer.FromPbEntry("", actual).ToProtoEntry(), filer.FromPbEntry("", expected).ToProtoEntry()) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (f *ambiguousPutFiler) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := req.Directory + "/" + req.Name
	if f.beforeDelete != nil {
		f.beforeDelete()
	}
	if f.refusesNonEmpty(key, req.IsRecursive) {
		return &filer_pb.DeleteEntryResponse{Error: filer.MsgFailDelNonEmptyFolder + ": " + key}, nil
	}
	attr := f.entries[key].GetAttributes()
	if req.IfNotModifiedAfter > 0 && attr.GetMtime() > req.IfNotModifiedAfter ||
		req.IfNotModifiedAfterNs > 0 && attr.GetMtime()*1e9+int64(attr.GetMtimeNs()) > req.IfNotModifiedAfterNs {
		return &filer_pb.DeleteEntryResponse{}, nil
	}
	delete(f.entries, key)
	return &filer_pb.DeleteEntryResponse{}, nil
}

// refusesNonEmpty reports whether the filer refuses a delete of key: a directory
// that still holds entries can only be deleted recursively.
func (f *ambiguousPutFiler) refusesNonEmpty(key string, recursive bool) bool {
	if entry := f.entries[key]; recursive || entry == nil || !entry.IsDirectory {
		return false
	}
	for k := range f.entries {
		if strings.HasPrefix(k, key+"/") {
			return true
		}
	}
	return false
}

func (f *ambiguousPutFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	// The filer joins the name the way util.JoinPath does, so an empty name
	// finds the directory itself.
	key := string(util.JoinPath(req.Directory, req.Name))
	if f.beforeLookup != nil {
		f.beforeLookup(key)
	}
	if f.lookupErr != nil && key == f.lookupFailKey {
		return nil, f.lookupErr
	}
	if entry, ok := f.entries[key]; ok {
		out := proto.Clone(entry).(*filer_pb.Entry)
		filer_pb.AfterEntryDeserialization(out.Chunks)
		return &filer_pb.LookupDirectoryEntryResponse{Entry: out}, nil
	}
	return &filer_pb.LookupDirectoryEntryResponse{}, nil
}

// ObjectTransaction applies the WriteCondition against the entry the condition
// key names, the way a real filer evaluates it under the path lock, then
// applies PUT mutations. Routed-write tests use it to catch a condition sent
// for an entry the gateway's conditional check never looked at.
func (f *ambiguousPutFiler) ObjectTransaction(ctx context.Context, req *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	resp, err := f.objectTransaction(ctx, req)
	if f.afterTxn != nil {
		f.afterTxn(req)
	}
	return resp, err
}

func (f *ambiguousPutFiler) objectTransaction(_ context.Context, req *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.txnCount++
	if f.txnCheck != nil {
		f.txnCheck(req)
	}
	if f.txnResp != nil {
		return f.txnResp, nil
	}
	key := req.LockKey
	if req.ConditionKey != "" {
		key = req.ConditionKey
	}
	current := f.entries[key]
	if (current == nil || req.ConditionPreferAlt) && req.ConditionAltKey != "" && !f.ignoreAltKey {
		// Mirrors the filer's fallback: the alt key is the object's .versions
		// directory and the entry under test is the one its latest pointer
		// names; a delete marker resolves to absent. Preferred, it overrides
		// the primary entry whenever the pointer names a version.
		if versionsEntry := f.entries[req.ConditionAltKey]; versionsEntry != nil {
			if latest := string(versionsEntry.Extended[s3_constants.ExtLatestVersionFileNameKey]); latest != "" {
				key = req.ConditionAltKey + "/" + latest
				current = f.entries[key]
				if current != nil && string(current.Extended[s3_constants.ExtDeleteMarkerKey]) == "true" {
					current = nil
				}
			} else if current == nil && !nullVersionIsLatest(versionsEntry) {
				return nil, status.Error(codes.Unknown, "no latest-version pointer")
			}
		}
	}
	if !txnConditionHolds(req.GetCondition(), current) {
		return &filer_pb.ObjectTransactionResponse{ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
	}
	if !f.txnNoApply {
		for i, m := range req.Mutations {
			if m.Condition != nil {
				target := m.ConditionKey
				if target == "" && m.Type == filer_pb.ObjectMutation_PUT {
					target = m.Directory + "/" + m.Entry.Name
				} else if target == "" {
					target = m.Directory + "/" + m.Name
				}
				if !txnConditionHolds(m.Condition, f.entries[target]) {
					failed := int32(i)
					return &filer_pb.ObjectTransactionResponse{ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED, FailedMutation: &failed}, nil
				}
			}
			switch m.Type {
			case filer_pb.ObjectMutation_PUT:
				entry := proto.Clone(m.Entry).(*filer_pb.Entry)
				filer_pb.BeforeEntrySerialization(entry.Chunks)
				f.entries[m.Directory+"/"+m.Entry.Name] = entry
				f.ensureParents(m.Directory)
			case filer_pb.ObjectMutation_DELETE:
				if f.refusesNonEmpty(m.Directory+"/"+m.Name, m.IsRecursive) {
					failed := int32(i)
					return &filer_pb.ObjectTransactionResponse{Error: fmt.Sprintf("mutation %d: %s: %s/%s", i, filer.MsgFailDelNonEmptyFolder, m.Directory, m.Name), FailedMutation: &failed}, nil
				}
				delete(f.entries, m.Directory+"/"+m.Name)
			case filer_pb.ObjectMutation_RECOMPUTE_LATEST:
				f.applyRecomputeLatest(m)
			case filer_pb.ObjectMutation_PATCH_EXTENDED:
				if e := f.entries[m.Directory+"/"+m.Name]; e != nil {
					if e.Extended == nil {
						e.Extended = map[string][]byte{}
					}
					maps.Copy(e.Extended, m.SetExtended)
					for _, k := range m.DeleteExtended {
						delete(e.Extended, k)
					}
					if m.WormEnforcedAtTsNs != 0 {
						e.WormEnforcedAtTsNs = m.WormEnforcedAtTsNs
					}
				}
			}
		}
	}
	if f.supersede != nil {
		f.entries[req.LockKey] = f.supersede
		f.supersede = nil
	}
	return &filer_pb.ObjectTransactionResponse{}, f.txnErr
}

// txnConditionHolds evaluates an ObjectTransaction condition, request-level or
// on one mutation, the way the filer does for the kinds the tests send.
func txnConditionHolds(cond *filer_pb.WriteCondition, current *filer_pb.Entry) bool {
	for _, clause := range cond.GetClauses() {
		var etag string
		if v := current.GetExtended()[s3_constants.ExtETagKey]; len(v) > 0 {
			etag = strings.Trim(string(v), `"`)
		} else if current != nil && current.Attributes != nil {
			etag = fmt.Sprintf("%x", current.Attributes.Md5)
		}
		ok := true
		switch clause.Kind {
		case filer_pb.WriteCondition_IF_NOT_EXISTS:
			ok = current == nil
		case filer_pb.WriteCondition_IF_EXISTS:
			ok = current != nil
		case filer_pb.WriteCondition_IF_ETAG_MATCH:
			ok = current != nil && etagCandidateMatch(clause.Etags, etag)
		case filer_pb.WriteCondition_IF_ETAG_NOT_MATCH:
			ok = current == nil || !etagCandidateMatch(clause.Etags, etag)
		case filer_pb.WriteCondition_IF_UNMODIFIED_SINCE:
			ok = current.GetAttributes().GetMtime() <= clause.UnixTime
		case filer_pb.WriteCondition_IF_MODIFIED_SINCE:
			ok = current == nil || current.GetAttributes().GetMtime() > clause.UnixTime
		case filer_pb.WriteCondition_IF_ENTRY_EQUAL, filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL, filer_pb.WriteCondition_IF_EXTENDED_TIME_ELAPSED, filer_pb.WriteCondition_IF_CHUNKS_EQUAL:
			ok = putConditionSatisfied(&filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{clause}}, current)
		}
		if !ok {
			return false
		}
	}
	return true
}

// etagCandidateMatch mirrors the filer's strong-comparison canonicalization:
// quotes are stripped on both sides and a weak (W/) candidate never matches.
func etagCandidateMatch(candidates []string, stored string) bool {
	for _, c := range candidates {
		c = strings.TrimSpace(c)
		if strings.HasPrefix(c, "W/") || strings.HasPrefix(c, "w/") {
			continue
		}
		if strings.Trim(c, `"`) == stored {
			return true
		}
	}
	return false
}

// ensureParents mirrors the filer's InsertEntry, which creates missing parent
// directory entries for a stored object (e.g. the .versions dir a version file
// lands under).
func (f *ambiguousPutFiler) ensureParents(dir string) {
	for dir != "" && dir != "/" && dir != "." {
		parent, name := path.Dir(dir), path.Base(dir)
		if _, exists := f.entries[parent+"/"+name]; exists {
			return
		}
		f.entries[parent+"/"+name] = &filer_pb.Entry{Name: name, IsDirectory: true}
		dir = parent
	}
}

// applyRecomputeLatest mirrors FilerServer.applyRecomputeLatest: re-derive the
// pointer entry from the children of recompute.scan_dir, copying the mapped
// extended keys off the chosen child.
func (f *ambiguousPutFiler) applyRecomputeLatest(m *filer_pb.ObjectMutation) {
	rc := m.Recompute
	pointerKey := m.Directory + "/" + m.Name
	pointer := f.entries[pointerKey]
	if pointer == nil {
		return
	}
	if pointer.Extended == nil {
		pointer.Extended = make(map[string][]byte)
	}
	priorName := string(pointer.Extended[rc.NameToKey])
	if rc.OnlyIfCurrentName != "" && priorName != rc.OnlyIfCurrentName {
		return
	}

	var names []string
	for key := range f.entries {
		if path.Dir(key) == rc.ScanDir {
			names = append(names, path.Base(key))
		}
	}
	slices.Sort(names)
	var chosen *filer_pb.Entry
	pick := func(i int) *filer_pb.Entry {
		return f.entries[rc.ScanDir+"/"+names[i]]
	}
	if rc.NameToKey == s3_constants.ExtLatestVersionFileNameKey {
		for i, name := range names {
			if name == rc.ExcludeName {
				continue
			}
			entry := pick(i)
			if chosen == nil || compareVersionIds(versionIdFromEntry(entry), versionIdFromEntry(chosen)) < 0 {
				chosen = entry
			}
		}
	} else if rc.Descending {
		for i := len(names) - 1; i >= 0; i-- {
			if names[i] != rc.ExcludeName {
				chosen = pick(i)
				break
			}
		}
	} else {
		for i := 0; i < len(names); i++ {
			if names[i] != rc.ExcludeName {
				chosen = pick(i)
				break
			}
		}
	}

	if chosen == nil {
		for pointerKey := range rc.CopyExtended {
			delete(pointer.Extended, pointerKey)
		}
		for _, k := range []string{rc.NameToKey, rc.SizeToKey, rc.MtimeToKey} {
			if k != "" {
				delete(pointer.Extended, k)
			}
		}
	} else {
		for pointerKey, sourceKey := range rc.CopyExtended {
			if v, ok := chosen.Extended[sourceKey]; ok {
				pointer.Extended[pointerKey] = v
			} else {
				delete(pointer.Extended, pointerKey)
			}
		}
		if rc.NameToKey != "" {
			pointer.Extended[rc.NameToKey] = []byte(chosen.Name)
		}
		if rc.SizeToKey != "" && chosen.Attributes != nil {
			pointer.Extended[rc.SizeToKey] = []byte(strconv.FormatUint(chosen.Attributes.FileSize, 10))
		}
		if rc.MtimeToKey != "" && chosen.Attributes != nil {
			pointer.Extended[rc.MtimeToKey] = []byte(strconv.FormatInt(chosen.Attributes.Mtime, 10))
		}
		if rc.DemoteKey != "" {
			delete(chosen.Extended, rc.DemoteKey)
		}
		if rc.DemoteKey != "" && priorName != "" && priorName != chosen.Name && priorName != rc.OnlyIfCurrentName {
			if prior := f.entries[rc.ScanDir+"/"+priorName]; prior != nil {
				if prior.Extended == nil {
					prior.Extended = make(map[string][]byte)
				}
				prior.Extended[rc.DemoteKey] = rc.DemoteValue
			}
		}
	}
}

func (f *ambiguousPutFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	sent := uint32(0)
	paths := slices.Sorted(maps.Keys(f.entries))
	if f.listsShuffled {
		rand.Shuffle(len(paths), func(i, j int) { paths[i], paths[j] = paths[j], paths[i] })
	}
	for _, fullPath := range paths {
		entry := f.entries[fullPath]
		if path.Dir(fullPath) != req.Directory {
			continue
		}
		if req.Limit > 0 && sent == req.Limit {
			return nil
		}
		if req.Prefix != "" && !strings.HasPrefix(entry.Name, req.Prefix) {
			continue
		}
		if req.StartFromFileName != "" && (entry.Name < req.StartFromFileName ||
			(entry.Name == req.StartFromFileName && !req.InclusiveStartFrom)) {
			continue
		}
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: proto.Clone(entry).(*filer_pb.Entry)}); err != nil {
			return err
		}
		sent++
	}
	return nil
}

func (f *ambiguousPutFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := req.Directory + "/" + req.Entry.Name
	f.updateConds = append(f.updateConds, req.Condition)
	if f.beforeUpdate != nil {
		f.beforeUpdate()
	}
	if f.updateErr != nil && key == f.updateFailKey {
		return nil, f.updateErr
	}
	// The filer evaluates the condition against the stored entry under the
	// path lock and answers FailedPrecondition, and an update of an entry that is
	// gone NotFound. (Unconditioned updates here still create the entry.)
	if req.Condition != nil {
		if f.entries[key] == nil {
			return nil, status.Errorf(codes.NotFound, "not found %s", key)
		}
		if !putConditionSatisfied(req.Condition, f.entries[key]) {
			return nil, status.Errorf(codes.FailedPrecondition, "precondition failed: %s", key)
		}
	}
	f.entries[key] = proto.Clone(req.Entry).(*filer_pb.Entry)
	return &filer_pb.UpdateEntryResponse{}, nil
}

func (f *ambiguousPutFiler) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	resp := &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{}}
	if f.volume == nil {
		// Most tests have no volume server: a stray lookup must not crash the whole package.
		return resp, nil
	}
	for _, vid := range req.VolumeIds {
		resp.LocationsMap[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{
			Url:       f.volume.httpAddr,
			PublicUrl: f.volume.httpAddr,
			GrpcPort:  f.volume.grpcPort,
		}}}
	}
	return resp, nil
}

func newPutTestServer(t *testing.T, filerAddrs ...pb.ServerAddress) *S3ApiServer {
	t.Helper()
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	s3a := &S3ApiServer{
		option: &S3ApiServerOption{
			Filers:         filerAddrs,
			GrpcDialOption: dialOption,
			BucketsPath:    "/buckets",
		},
		filerClient:       wdclient.NewFilerClient(filerAddrs, dialOption, ""),
		bucketConfigCache: NewBucketConfigCache(time.Minute),
	}
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b"})
	return s3a
}

func putTestObject(t *testing.T, s3a *S3ApiServer) (string, s3err.ErrorCode) {
	t.Helper()
	r := httptest.NewRequest(http.MethodPut, "/b/o", nil)
	etag, code, _ := s3a.putToFiler(r, "/buckets/b/o", strings.NewReader("hello world"), "b", "o", 1, 0, nil, false, "")
	return etag, code
}

// Issue 11366: CreateEntry applied on the filer but the response was lost
// (owner restarting). Once the entry is confirmed, the write is successful —
// deleting the chunks would leave the entry pointing at tombstoned needles.
func TestPutToFilerAmbiguousCreateKeepsChunks(t *testing.T) {
	volume := startFakeVolumeServer(t)
	filerImpl := &ambiguousPutFiler{
		volume:    volume,
		entries:   map[string]*filer_pb.Entry{},
		apply:     true,
		createErr: status.Error(codes.Unavailable, "connect: connection refused"),
	}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))

	etag, code := putTestObject(t, s3a)
	if code != s3err.ErrNone {
		t.Fatalf("putToFiler returned %v, want success once the entry is confirmed on the filer", code)
	}
	if etag == "" {
		t.Fatal("expected an etag")
	}
	s3a.orphanCleanups.Wait(time.Minute)
	if deleted := volume.deleted(); len(deleted) != 0 {
		t.Fatalf("chunks under a live entry were deleted: %v", deleted)
	}
}

// Issue 11387: the filer can report a create failure after inserting the entry
// (e.g. a parent-directory creation failing post-insert). The failure arrives
// in the response rather than as a transport status, so it maps to a
// definitive error — but the entry exists and deleting its chunks would
// tombstone live needles.
func TestPutToFilerPostCommitErrorKeepsChunks(t *testing.T) {
	volume := startFakeVolumeServer(t)
	filerImpl := &ambiguousPutFiler{
		volume:    volume,
		entries:   map[string]*filer_pb.Entry{},
		apply:     true,
		respError: "create parent directories of /buckets/b: i/o timeout",
	}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))

	etag, code := putTestObject(t, s3a)
	if code != s3err.ErrNone {
		t.Fatalf("putToFiler returned %v, want success once the entry is confirmed on the filer", code)
	}
	if etag == "" {
		t.Fatal("expected an etag")
	}
	s3a.orphanCleanups.Wait(time.Minute)
	if deleted := volume.deleted(); len(deleted) != 0 {
		t.Fatalf("chunks under a live entry were deleted: %v", deleted)
	}
}

// Issue 11387, multi-filer: a create that fails over mid-flight can commit on
// a filer the confirmation does not ask first. A not-found from one replica
// does not authorize deleting chunks an entry on another filer references.
func TestPutToFilerPostCommitErrorOnFailoverFilerKeepsChunks(t *testing.T) {
	volume := startFakeVolumeServer(t)
	filerA := &ambiguousPutFiler{
		volume:    volume,
		entries:   map[string]*filer_pb.Entry{},
		apply:     false,
		createErr: status.Error(codes.Unavailable, "connect: connection refused"),
	}
	filerB := &ambiguousPutFiler{
		volume:    volume,
		entries:   map[string]*filer_pb.Entry{},
		apply:     true,
		respError: "create parent directories of /buckets/b: i/o timeout",
	}
	s3a := newPutTestServer(t, startFakeFiler(t, filerA), startFakeFiler(t, filerB))

	etag, code := putTestObject(t, s3a)
	if code != s3err.ErrNone {
		t.Fatalf("putToFiler returned %v, want success once the entry is confirmed on the filer", code)
	}
	if etag == "" {
		t.Fatal("expected an etag")
	}
	s3a.orphanCleanups.Wait(time.Minute)
	if deleted := volume.deleted(); len(deleted) != 0 {
		t.Fatalf("chunks under a live entry were deleted: %v", deleted)
	}
}

// A create without a condition that the filer refused still cleans up the uploaded
// chunks. That of an object has one: its filer forwards it, and the entry can be there.
func TestPutToFilerConfirmedFailureDeletesOrphans(t *testing.T) {
	volume := startFakeVolumeServer(t)
	filerImpl := &ambiguousPutFiler{
		volume:    volume,
		entries:   map[string]*filer_pb.Entry{},
		apply:     false,
		createErr: status.Error(codes.Unknown, "create refused"),
	}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))

	if _, code := putTestObject(t, s3a); code == s3err.ErrNone {
		t.Fatal("expected an error when the entry was not created")
	}
	s3a.orphanCleanups.Wait(time.Minute)
	if deleted := volume.deleted(); len(deleted) != 0 {
		t.Fatalf("chunks that an entry may have were deleted: %v", deleted)
	}
	r := httptest.NewRequest(http.MethodPut, "/b/o", nil)
	if _, code, _ := s3a.putToFiler(r, "/buckets/b/.uploads/u/0001.part", strings.NewReader("hello world"), "b", "", 1, 0, nil, false, ""); code == s3err.ErrNone {
		t.Fatal("expected an error when the part was not created")
	}
	s3a.orphanCleanups.Wait(time.Minute)
	if deleted := volume.deleted(); len(deleted) == 0 {
		t.Fatal("orphaned chunks were not deleted")
	}
}

// A stale entry from an earlier object does not prove this PUT landed: the
// outcome stays unknown, so the new chunks are kept and an error returned.
func TestPutToFilerAmbiguousCreateWithStaleEntryKeepsChunks(t *testing.T) {
	volume := startFakeVolumeServer(t)
	stale := &filer_pb.Entry{
		Name:       "o",
		Attributes: &filer_pb.FuseAttributes{FileSize: 5},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,000000000000009900000099", Size: 5}},
	}
	filerImpl := &ambiguousPutFiler{
		volume:    volume,
		entries:   map[string]*filer_pb.Entry{"/buckets/b/o": stale},
		apply:     false,
		createErr: status.Error(codes.Unavailable, "connect: connection refused"),
	}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))

	_, code := putTestObject(t, s3a)
	if code == s3err.ErrNone {
		t.Fatal("expected an error when the create outcome is unknown")
	}
	s3a.orphanCleanups.Wait(time.Minute)
	if deleted := volume.deleted(); len(deleted) != 0 {
		t.Fatalf("chunks were deleted while the create outcome was unverifiable: %v", deleted)
	}
}

// When neither the create nor the lookup can be answered, the outcome stays
// unknown: keep the chunks (vacuum reclaims orphans) rather than risk deleting
// chunks a live entry references.
func TestPutToFilerUnverifiableCreateKeepsChunks(t *testing.T) {
	volume := startFakeVolumeServer(t)
	unavailable := status.Error(codes.Unavailable, "connect: connection refused")
	filerImpl := &ambiguousPutFiler{
		volume:        volume,
		entries:       map[string]*filer_pb.Entry{},
		apply:         false,
		createErr:     unavailable,
		lookupErr:     unavailable,
		lookupFailKey: "/buckets/b/o",
	}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))

	_, code := putTestObject(t, s3a)
	if code == s3err.ErrNone {
		t.Fatal("expected an error when the create outcome is unknown")
	}
	s3a.orphanCleanups.Wait(time.Minute)
	if deleted := volume.deleted(); len(deleted) != 0 {
		t.Fatalf("chunks were deleted while the create outcome was unverifiable: %v", deleted)
	}
}

// Without a view of the lock ring, a PUT is a plain create. The filer may have
// stored the entry when its answer is lost, so the create is not sent to the next
// filer as it is: a gateway whose host hung for a while notices the loss after
// another write has replaced the entry and reclaimed its chunks.
func TestPutToFilerLostAnswerOffTheRing(t *testing.T) {
	newer := &filer_pb.Entry{
		Name:       "o",
		Attributes: &filer_pb.FuseAttributes{FileSize: 11},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,00000000000000bb0000000b", Size: 11}},
	}
	for _, tc := range []struct {
		name      string
		body      string
		applied   bool
		supersede *filer_pb.Entry
		want      s3err.ErrorCode
	}{
		{"replaced since", "hello world", true, newer, s3err.ErrServiceUnavailable},
		{"empty object replaced since", "", true, newer, s3err.ErrServiceUnavailable},
		{"stored", "hello world", true, nil, s3err.ErrNone},
		{"not stored", "hello world", false, nil, s3err.ErrNone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			volume := startFakeVolumeServer(t)
			filerImpl := &ambiguousPutFiler{
				volume:    volume,
				entries:   map[string]*filer_pb.Entry{},
				apply:     tc.applied,
				supersede: tc.supersede,
				createErr: status.Error(codes.Unavailable, "error reading from server: EOF"),
			}
			creates := 0
			filerImpl.beforeCreate = func() {
				if creates++; creates > 1 {
					filerImpl.apply, filerImpl.createErr = true, nil
				}
			}
			// two filers on one store
			s3a := newPutTestServer(t, startFakeFiler(t, filerImpl), startFakeFiler(t, filerImpl))

			r := httptest.NewRequest(http.MethodPut, "/b/o", nil)
			_, code, _ := s3a.putToFiler(r, "/buckets/b/o", strings.NewReader(tc.body), "b", "o", 1, 0, nil, false, "")
			if code != tc.want {
				t.Errorf("putToFiler returned %v, want %v", code, tc.want)
			}
			if filerImpl.stores != 1 {
				t.Errorf("the entry was stored %d times, want once", filerImpl.stores)
			}
			got := filerImpl.entries["/buckets/b/o"]
			if got == nil || len(got.Chunks) != 1 {
				t.Fatalf("stored entry: %+v", got)
			}
			if tc.supersede != nil && got.Chunks[0].FileId != newer.Chunks[0].FileId {
				t.Errorf("the newer write's entry was replaced by %+v", got)
			}
			s3a.orphanCleanups.Wait(time.Minute)
			if deleted := volume.deleted(); len(deleted) != 0 {
				t.Errorf("chunks were deleted: %v", deleted)
			}
		})
	}
}

// The same for the entry of a completed multipart upload or a copy. The client's
// retry finds out what was stored.
func TestWriteMultipartObjectLostAnswerOffTheRing(t *testing.T) {
	newer := &filer_pb.Entry{Name: "o", Chunks: []*filer_pb.FileChunk{{FileId: "3,00000000000000bb0000000b", Size: 11}}}
	filerImpl := &ambiguousPutFiler{
		entries:   map[string]*filer_pb.Entry{},
		apply:     true,
		supersede: newer,
		createErr: status.Error(codes.Unavailable, "error reading from server: EOF"),
	}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl), startFakeFiler(t, filerImpl))
	chunks := []*filer_pb.FileChunk{{FileId: "3,00000000000000aa0000000a", Size: 5}}
	if _, err := s3a.writeMultipartObject(t.Context(), "", "", "/buckets/b", "o", chunks, nil, nil, nil, "", nil); err == nil {
		t.Error("a write whose answer was lost succeeded")
	}
	if filerImpl.stores != 1 || filerImpl.entries["/buckets/b/o"] != newer {
		t.Errorf("stored %d times, the entry is %+v, want the newer write's", filerImpl.stores, filerImpl.entries["/buckets/b/o"])
	}
}

// Issue 11631: a routed PUT committed on the owner but its response was lost;
// a client retry then superseded the entry and the retry's old-chunk cleanup
// deleted this PUT's chunks. Re-committing the stale entry would resurrect a
// pointer to dead needles — the recovery must leave the newer write alone.
func TestPutToFilerRoutedAmbiguousKeepsNewerWrite(t *testing.T) {
	volume := startFakeVolumeServer(t)
	newer := &filer_pb.Entry{
		Name:       "o",
		Attributes: &filer_pb.FuseAttributes{FileSize: 11},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,00000000000000bb0000000b", Size: 11}},
	}
	filerImpl := &ambiguousPutFiler{
		volume:    volume,
		entries:   map[string]*filer_pb.Entry{},
		supersede: newer,
		txnErr:    status.Error(codes.Unavailable, "owner restarted mid-write"),
	}
	filerAddr := startFakeFiler(t, filerImpl)
	s3a := newPutTestServer(t, filerAddr)
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, filerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{filerAddr}, 1)

	_, code := putTestObject(t, s3a)
	if code != s3err.ErrServiceUnavailable {
		t.Fatalf("putToFiler returned %v, want refusal once a newer write is found", code)
	}
	if filerImpl.stores != 0 {
		t.Fatalf("recovery re-committed the stale entry %d times", filerImpl.stores)
	}
	if got := filerImpl.entries["/buckets/b/o"]; got == nil || len(got.Chunks) == 0 || got.Chunks[0].FileId != newer.Chunks[0].FileId {
		t.Fatalf("the newer write's entry was clobbered: %+v", got)
	}
	s3a.orphanCleanups.Wait(time.Minute)
	if deleted := volume.deleted(); len(deleted) != 0 {
		t.Fatalf("chunks were deleted during recovery: %v", deleted)
	}
}

// Issue 11631, raced variant: the routed PUT never committed and the recovery
// lookup finds the entry absent, but a concurrent write lands before the
// fallback create. The create's precondition — evaluated under the owner's
// path lock — refuses instead of overwriting the racer.
func TestPutToFilerRoutedRecoveryLosesRace(t *testing.T) {
	volume := startFakeVolumeServer(t)
	newer := &filer_pb.Entry{
		Name:       "o",
		Attributes: &filer_pb.FuseAttributes{FileSize: 11},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,00000000000000bb0000000b", Size: 11}},
	}
	filerImpl := &ambiguousPutFiler{
		volume:     volume,
		entries:    map[string]*filer_pb.Entry{},
		apply:      true,
		txnNoApply: true,
		txnErr:     status.Error(codes.Unavailable, "response lost"),
	}
	filerImpl.beforeCreate = func() {
		filerImpl.entries["/buckets/b/o"] = newer
		filerImpl.beforeCreate = nil
	}
	filerAddr := startFakeFiler(t, filerImpl)
	s3a := newPutTestServer(t, filerAddr)
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, filerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{filerAddr}, 1)

	_, code := putTestObject(t, s3a)
	if code != s3err.ErrServiceUnavailable {
		t.Fatalf("putToFiler returned %v, want refusal after losing the create race", code)
	}
	if filerImpl.stores != 0 {
		t.Fatalf("the raced recovery create stored %d entries", filerImpl.stores)
	}
	if len(filerImpl.conds) == 0 || filerImpl.conds[0].GetClauses()[0].Kind != filer_pb.WriteCondition_IF_NOT_EXISTS {
		t.Fatalf("recovery create carried no IF_NOT_EXISTS precondition: %+v", filerImpl.conds)
	}
	if got := filerImpl.entries["/buckets/b/o"]; got == nil || len(got.Chunks) == 0 || got.Chunks[0].FileId != newer.Chunks[0].FileId {
		t.Fatalf("the racing write's entry was clobbered: %+v", got)
	}
}

// Same incident, but the ambiguous PUT wrote a zero-byte object: recovery must
// still run — an unconditional fallback would overwrite the newer write even
// though there were no chunks to verify.
func TestPutToFilerRoutedAmbiguousEmptyPutKeepsNewerWrite(t *testing.T) {
	volume := startFakeVolumeServer(t)
	newer := &filer_pb.Entry{
		Name:       "o",
		Attributes: &filer_pb.FuseAttributes{FileSize: 11},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,00000000000000bb0000000b", Size: 11}},
	}
	filerImpl := &ambiguousPutFiler{
		volume:    volume,
		entries:   map[string]*filer_pb.Entry{},
		supersede: newer,
		txnErr:    status.Error(codes.Unavailable, "owner restarted mid-write"),
	}
	filerAddr := startFakeFiler(t, filerImpl)
	s3a := newPutTestServer(t, filerAddr)
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, filerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{filerAddr}, 1)

	r := httptest.NewRequest(http.MethodPut, "/b/o", nil)
	_, code, _ := s3a.putToFiler(r, "/buckets/b/o", strings.NewReader(""), "b", "o", 1, 0, nil, false, "")
	if code != s3err.ErrServiceUnavailable {
		t.Fatalf("putToFiler returned %v, want refusal once a newer write is found", code)
	}
	if filerImpl.stores != 0 {
		t.Fatalf("recovery re-committed the stale entry %d times", filerImpl.stores)
	}
	if got := filerImpl.entries["/buckets/b/o"]; got == nil || len(got.Chunks) == 0 || got.Chunks[0].FileId != newer.Chunks[0].FileId {
		t.Fatalf("the newer write's entry was clobbered: %+v", got)
	}
}

// Chunk lists cannot prove a zero-byte PUT landed — an older empty object at
// the same path compares equal too. A stored entry whose metadata differs from
// this write's must not be claimed as its commit: it belongs to a different
// request, so the outcome stays uncertain for the client to retry.
func TestPutToFilerRoutedAmbiguousEmptyPutStaleMetadata(t *testing.T) {
	volume := startFakeVolumeServer(t)
	filerImpl := &ambiguousPutFiler{
		volume:     volume,
		txnNoApply: true,
		txnErr:     status.Error(codes.Unavailable, "response lost before commit"),
		entries: map[string]*filer_pb.Entry{
			"/buckets/b/o": {
				Name:       "o",
				Attributes: &filer_pb.FuseAttributes{Mime: "text/plain"},
				Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("\"d41d8cd98f00b204e9800998ecf8427e\"")},
			},
		},
	}
	filerAddr := startFakeFiler(t, filerImpl)
	s3a := newPutTestServer(t, filerAddr)
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, filerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{filerAddr}, 1)

	r := httptest.NewRequest(http.MethodPut, "/b/o", nil)
	_, code, _ := s3a.putToFiler(r, "/buckets/b/o", strings.NewReader(""), "b", "o", 1, 0, nil, false, "")
	if code != s3err.ErrServiceUnavailable {
		t.Fatalf("putToFiler returned %v, want refusal when the stored empty entry cannot be this write's", code)
	}
	if filerImpl.stores != 0 {
		t.Fatalf("recovery committed over an unverifiable empty entry %d times", filerImpl.stores)
	}
	if got := filerImpl.entries["/buckets/b/o"]; got.GetAttributes().GetMime() != "text/plain" {
		t.Fatalf("the older object's entry was replaced: %+v", got)
	}
}

// The counterpart: when the routed zero-byte PUT did commit and only its
// response was lost, the stored entry is this write's own — it carries this
// write's stamped id — and recovery must still claim it rather than fail a
// successful write.
func TestPutToFilerRoutedAmbiguousEmptyPutLanded(t *testing.T) {
	volume := startFakeVolumeServer(t)
	filerImpl := &ambiguousPutFiler{
		volume:  volume,
		entries: map[string]*filer_pb.Entry{},
		txnErr:  status.Error(codes.Unavailable, "response lost after commit"),
	}
	filerAddr := startFakeFiler(t, filerImpl)
	s3a := newPutTestServer(t, filerAddr)
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, filerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{filerAddr}, 1)

	r := httptest.NewRequest(http.MethodPut, "/b/o", nil)
	_, code, _ := s3a.putToFiler(r, "/buckets/b/o", strings.NewReader(""), "b", "o", 1, 0, nil, false, "")
	if code != s3err.ErrNone {
		t.Fatalf("putToFiler returned %v, want success — the stored empty entry is this write's own commit", code)
	}
	if filerImpl.stores != 0 {
		t.Fatalf("recovery re-committed an entry that was already stored %d times", filerImpl.stores)
	}
}

// A conditional recovery create is itself ambiguous once sent: if it commits
// and the response is lost, replaying it on another filer can resurrect an
// entry whose chunks a delete already reclaimed. It also serializes with
// routed writes only under the owner's per-path lock, so it is sent to the
// owner alone — never failed over — and a possibly-committed attempt is
// confirmed by lookup instead.
func TestPutToFilerRecoveryCreateNotReplayed(t *testing.T) {
	volume := startFakeVolumeServer(t)
	// The owner commits the conditional create and loses the response. The
	// healthy failover filer must never see it: the committed copy on the
	// owner is confirmed instead of re-sent elsewhere.
	filerA := &ambiguousPutFiler{
		volume:     volume,
		entries:    map[string]*filer_pb.Entry{},
		apply:      true,
		createErr:  status.Error(codes.Unavailable, "response lost after commit"),
		txnNoApply: true,
		txnErr:     status.Error(codes.Unavailable, "response lost"),
	}
	filerB := &ambiguousPutFiler{
		volume:  volume,
		entries: map[string]*filer_pb.Entry{},
		apply:   true,
	}
	addrA := startFakeFiler(t, filerA)
	addrB := startFakeFiler(t, filerB)
	s3a := newPutTestServer(t, addrA, addrB)
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addrA)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addrA}, 1)

	_, code := putTestObject(t, s3a)
	if code != s3err.ErrNone {
		t.Fatalf("putToFiler returned %v — the committed create should be confirmed, not replayed", code)
	}
	if filerA.stores != 1 {
		t.Fatalf("the owner stored the entry %d times, want once", filerA.stores)
	}
	if filerB.stores != 0 || len(filerB.conds) != 0 {
		t.Fatalf("the recovery create reached a failover filer: stores=%d conds=%d", filerB.stores, len(filerB.conds))
	}
	if got := filerA.entries["/buckets/b/o"]; got == nil || len(got.Chunks) != 1 {
		t.Fatalf("the committed entry is missing on the owner: %+v", got)
	}
	s3a.orphanCleanups.Wait(time.Minute)
	if deleted := volume.deleted(); len(deleted) != 0 {
		t.Fatalf("chunks under a live entry were deleted: %v", deleted)
	}
}

// The conditional recovery create serializes with routed writes only under the
// owner's per-path lock, so it goes to the owner alone — a failover filer's
// lock is a different serialization boundary.
func TestPutToFilerRoutedRecoveryCreateStaysOnOwner(t *testing.T) {
	volume := startFakeVolumeServer(t)
	filerA := &ambiguousPutFiler{
		volume:     volume,
		entries:    map[string]*filer_pb.Entry{},
		apply:      true,
		txnNoApply: true,
		txnErr:     status.Error(codes.Unavailable, "response lost"),
	}
	filerB := &ambiguousPutFiler{
		volume:  volume,
		entries: map[string]*filer_pb.Entry{},
		apply:   true,
	}
	addrA := startFakeFiler(t, filerA)
	addrB := startFakeFiler(t, filerB)
	s3a := newPutTestServer(t, addrA, addrB)
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addrA)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addrA}, 1)

	_, code := putTestObject(t, s3a)
	if code != s3err.ErrNone {
		t.Fatalf("putToFiler returned %v — the conditional create should commit on the owner", code)
	}
	if filerA.stores != 1 {
		t.Fatalf("the owner stored the entry %d times, want once", filerA.stores)
	}
	if len(filerA.conds) != 1 || filerA.conds[0].GetClauses()[0].GetKind() != filer_pb.WriteCondition_IF_NOT_EXISTS {
		t.Fatalf("recovery create carried %+v, want one IF_NOT_EXISTS", filerA.conds)
	}
	if filerB.stores != 0 || len(filerB.conds) != 0 {
		t.Fatalf("the conditional create failed over to another filer: stores=%d conds=%d", filerB.stores, len(filerB.conds))
	}
}

// When the owner cannot accept the recovery create, the outcome is uncertain —
// not a failover create under a different filer's lock. The owner may have
// forwarded the conditional create to a filer the gateway cannot look up, so
// the chunks stay.
func TestPutToFilerRoutedRecoveryOwnerDownIsUncertain(t *testing.T) {
	volume := startFakeVolumeServer(t)
	filerA := &ambiguousPutFiler{
		volume:     volume,
		entries:    map[string]*filer_pb.Entry{},
		createErr:  status.Error(codes.Unavailable, "connection refused"),
		txnNoApply: true,
		txnErr:     status.Error(codes.Unavailable, "response lost"),
	}
	filerB := &ambiguousPutFiler{
		volume:  volume,
		entries: map[string]*filer_pb.Entry{},
		apply:   true,
	}
	addrA := startFakeFiler(t, filerA)
	addrB := startFakeFiler(t, filerB)
	s3a := newPutTestServer(t, addrA, addrB)
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addrA)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addrA}, 1)

	_, code := putTestObject(t, s3a)
	if code != s3err.ErrServiceUnavailable {
		t.Fatalf("putToFiler returned %v, want an uncertain result when the owner cannot take the create", code)
	}
	if filerB.stores != 0 || len(filerB.conds) != 0 {
		t.Fatalf("the conditional create failed over to another filer: stores=%d conds=%d", filerB.stores, len(filerB.conds))
	}
	s3a.orphanCleanups.Wait(time.Minute)
	if deleted := volume.deleted(); len(deleted) != 0 {
		t.Fatalf("chunks of a recovery create that may have committed were deleted: %v", deleted)
	}
}

// An absent entry cannot prove an empty PUT never committed — the routed
// create may have landed and a delete already removed it. Recovery must not
// recreate the object: the outcome is uncertain, not an IF_NOT_EXISTS create.
func TestPutToFilerRoutedAmbiguousEmptyPutAbsentNotRecreated(t *testing.T) {
	volume := startFakeVolumeServer(t)
	filerImpl := &ambiguousPutFiler{
		volume:  volume,
		entries: map[string]*filer_pb.Entry{},
		txnErr:  status.Error(codes.Unavailable, "response lost after commit"),
	}
	// The committed empty object is deleted before recovery looks it up.
	filerImpl.beforeLookup = func(string) {
		delete(filerImpl.entries, "/buckets/b/o")
	}
	filerAddr := startFakeFiler(t, filerImpl)
	s3a := newPutTestServer(t, filerAddr)
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, filerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{filerAddr}, 1)

	r := httptest.NewRequest(http.MethodPut, "/b/o", nil)
	_, code, _ := s3a.putToFiler(r, "/buckets/b/o", strings.NewReader(""), "b", "o", 1, 0, nil, false, "")
	if code != s3err.ErrServiceUnavailable {
		t.Fatalf("putToFiler returned %v, want an uncertain result for an unverifiable empty PUT", code)
	}
	if filerImpl.stores != 0 {
		t.Fatalf("recovery recreated an object a delete may have removed %d times", filerImpl.stores)
	}
	if got := filerImpl.entries["/buckets/b/o"]; got != nil {
		t.Fatalf("the deleted object was resurrected: %+v", got)
	}
}

// Matching metadata alone cannot pass an older empty object off as this PUT's
// commit: a foreign write id marks it as a different write, so the outcome
// stays uncertain for the client to retry.
func TestPutToFilerRoutedAmbiguousEmptyPutForeignWriteId(t *testing.T) {
	volume := startFakeVolumeServer(t)
	emptyMd5 := md5.Sum(nil)
	filerImpl := &ambiguousPutFiler{
		volume:     volume,
		txnNoApply: true,
		txnErr:     status.Error(codes.Unavailable, "response lost before commit"),
		entries: map[string]*filer_pb.Entry{
			"/buckets/b/o": {
				Name:       "o",
				Attributes: &filer_pb.FuseAttributes{Mime: "application/octet-stream", Md5: emptyMd5[:]},
				Extended: map[string][]byte{
					s3_constants.ExtETagKey:       []byte("\"d41d8cd98f00b204e9800998ecf8427e\""),
					s3_constants.SeaweedFSWriteId: []byte("another-write"),
				},
			},
		},
	}
	filerAddr := startFakeFiler(t, filerImpl)
	s3a := newPutTestServer(t, filerAddr)
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, filerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{filerAddr}, 1)

	r := httptest.NewRequest(http.MethodPut, "/b/o", nil)
	_, code, _ := s3a.putToFiler(r, "/buckets/b/o", strings.NewReader(""), "b", "o", 1, 0, nil, false, "")
	if code != s3err.ErrServiceUnavailable {
		t.Fatalf("putToFiler returned %v, want refusal when the stored empty entry carries another write's id", code)
	}
	if filerImpl.stores != 0 {
		t.Fatalf("recovery committed over an unverifiable empty entry %d times", filerImpl.stores)
	}
	if got := filerImpl.entries["/buckets/b/o"]; string(got.GetExtended()[s3_constants.SeaweedFSWriteId]) != "another-write" {
		t.Fatalf("the older object's entry was replaced: %+v", got)
	}
}

// A routed PUT whose name the filer refuses stored nothing, so it answers
// KeyTooLongError whatever the body's size, and the uploaded chunks are freed.
func TestPutToFilerRoutedNameTooLong(t *testing.T) {
	for _, body := range []string{"", "hello world"} {
		t.Run(fmt.Sprintf("%d-byte body", len(body)), func(t *testing.T) {
			volume := startFakeVolumeServer(t)
			firstMutation := int32(0)
			filerImpl := &ambiguousPutFiler{
				volume:  volume,
				entries: map[string]*filer_pb.Entry{},
				txnResp: &filer_pb.ObjectTransactionResponse{
					Error:          "mutation 0: entry name too long",
					ErrorCode:      filer_pb.FilerError_ENTRY_NAME_TOO_LONG,
					FailedMutation: &firstMutation,
				},
			}
			filerAddr := startFakeFiler(t, filerImpl)
			s3a := newPutTestServer(t, filerAddr)
			s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, filerAddr)
			s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{filerAddr}, 1)

			r := httptest.NewRequest(http.MethodPut, "/b/o", nil)
			_, code, _ := s3a.putToFiler(r, "/buckets/b/o", strings.NewReader(body), "b", "o", 1, 0, nil, false, "")
			if code != s3err.ErrKeyTooLongError {
				t.Fatalf("putToFiler returned %v, want KeyTooLongError", code)
			}
			if filerImpl.txnCount != 1 || filerImpl.stores != 0 {
				t.Fatalf("refused PUT was retried: %d transactions, %d creates", filerImpl.txnCount, filerImpl.stores)
			}
			s3a.orphanCleanups.Wait(time.Minute)
			if body != "" && len(volume.deleted()) == 0 {
				t.Fatal("the refused PUT's chunks were not deleted")
			}
		})
	}
}

// A volume-encrypted chunk must be decrypted before SSE decryption sees it:
// fetchChunkData feeds ciphered chunks through the cipher-aware read path and
// slices plaintext space, while plain chunks keep streaming range reads.
func TestFetchChunkDataDecryptsVolumeCipher(t *testing.T) {
	volume := startFakeVolumeServer(t)
	filerImpl := &ambiguousPutFiler{volume: volume, entries: map[string]*filer_pb.Entry{}}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))

	plaintext := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
	cipherKey := util.GenCipherKey()
	ciphertext, err := util.Encrypt(plaintext, cipherKey)
	if err != nil {
		t.Fatal(err)
	}
	fid := "3,01637037d6"
	volume.mu.Lock()
	volume.stored[fid] = ciphertext
	volume.mu.Unlock()

	full, err := s3a.fetchFullChunk(context.Background(), &filer.ChunkView{
		FileId: fid, ChunkSize: uint64(len(plaintext)), CipherKey: cipherKey,
	})
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(full)
	full.Close()
	if !bytes.Equal(got, plaintext) {
		t.Fatalf("full chunk read = %q, want %q", got, plaintext)
	}

	view, err := s3a.fetchChunkViewData(context.Background(), &filer.ChunkView{
		FileId: fid, OffsetInChunk: 5, ViewSize: 4, ChunkSize: uint64(len(plaintext)), CipherKey: cipherKey,
	})
	if err != nil {
		t.Fatal(err)
	}
	got, _ = io.ReadAll(view)
	view.Close()
	if !bytes.Equal(got, plaintext[5:9]) {
		t.Fatalf("ranged ciphered read = %q, want %q", got, plaintext[5:9])
	}

	volume.mu.Lock()
	volume.stored[fid] = plaintext
	volume.mu.Unlock()
	plain, err := s3a.fetchChunkViewData(context.Background(), &filer.ChunkView{
		FileId: fid, OffsetInChunk: 5, ViewSize: 4, ChunkSize: uint64(len(plaintext)),
	})
	if err != nil {
		t.Fatal(err)
	}
	got, _ = io.ReadAll(plain)
	plain.Close()
	if !bytes.Equal(got, plaintext[5:9]) {
		t.Fatalf("ranged plain read = %q, want %q", got, plaintext[5:9])
	}
}

// A truncated chunk keeps its longer needle; full-chunk reads stop at the
// chunk's recorded size.
func TestFetchChunkDataStopsAtChunkSize(t *testing.T) {
	volume := startFakeVolumeServer(t)
	filerImpl := &ambiguousPutFiler{volume: volume, entries: map[string]*filer_pb.Entry{}}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))

	stored := bytes.Repeat([]byte("t"), 300)
	fid := "3,01637037d6"
	volume.mu.Lock()
	volume.stored[fid] = stored
	volume.mu.Unlock()

	view := &filer.ChunkView{FileId: fid, ViewSize: 100, ChunkSize: 100}
	for name, fetch := range map[string]func(context.Context, *filer.ChunkView) (io.ReadCloser, error){
		"full": s3a.fetchFullChunk,
		"view": s3a.fetchChunkViewData,
	} {
		r, err := fetch(context.Background(), view)
		if err != nil {
			t.Fatal(err)
		}
		got, _ := io.ReadAll(r)
		r.Close()
		if !bytes.Equal(got, stored[:100]) {
			t.Fatalf("%s chunk read returned %d bytes, want 100", name, len(got))
		}
	}
}

// A suspended-versioning overwrite resolves the conditional check against the
// entry the read path serves: the null slot when present, else the latest
// version under .versions/. The routed transaction carries that version as the
// condition's fallback key so check and write stay under the filer lock —
// checking the empty null-version slot alone would reject a matching If-Match.
func TestSuspendedPutIfMatchRoutesWithConditionAltKey(t *testing.T) {
	volume := startFakeVolumeServer(t)
	filerImpl := &ambiguousPutFiler{
		volume: volume,
		entries: map[string]*filer_pb.Entry{
			"/buckets/b": {
				Name:        "b",
				IsDirectory: true,
				Attributes:  &filer_pb.FuseAttributes{},
				Extended:    map[string][]byte{s3_constants.ExtVersioningKey: []byte(s3_constants.VersioningSuspended)},
			},
			"/buckets/b/k.versions": {
				Name:        "k.versions",
				IsDirectory: true,
				Attributes:  &filer_pb.FuseAttributes{},
				Extended: map[string][]byte{
					s3_constants.ExtLatestVersionIdKey:       []byte("v1"),
					s3_constants.ExtLatestVersionFileNameKey: []byte("v_v1"),
				},
			},
			"/buckets/b/k.versions/v_v1": {
				Name:       "v_v1",
				Attributes: &filer_pb.FuseAttributes{Md5: []byte{0xab, 0xc1, 0x23}, FileSize: 1},
				Extended: map[string][]byte{
					s3_constants.ExtETagKey:      []byte("abc123"),
					s3_constants.ExtVersionIdKey: []byte("v1"),
				},
			},
		},
		apply: true,
	}
	filerAddr := startFakeFiler(t, filerImpl)
	s3a := newPutTestServer(t, filerAddr)
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, filerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{filerAddr}, 1)

	filerImpl.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
		if req.ConditionAltKey != "/buckets/b/k.versions" {
			t.Fatalf("condition alt key = %q, want /buckets/b/k.versions", req.ConditionAltKey)
		}
	}

	r := httptest.NewRequest(http.MethodPut, "/b/k", strings.NewReader("new"))
	r.Header.Set(s3_constants.IfMatch, `"abc123"`)
	_, code, _ := s3a.putSuspendedVersioningObject(r, "b", "k", r.Body, "")
	if code != s3err.ErrNone {
		t.Fatalf("suspended If-Match PUT = %v", code)
	}
	if filerImpl.entries["/buckets/b/k"] == nil {
		t.Fatal("null-version entry was not created")
	}
	if filerImpl.txnCount != 1 {
		t.Fatalf("conditional suspended write should route one transaction, got %d", filerImpl.txnCount)
	}
}

// When the latest version is a delete marker, a suspended If-None-Match: *
// write must treat the object as absent — the fallback resolves a tombstone
// to "no current version", not an existing one.
func TestSuspendedPutIfNoneMatchWithDeleteMarkerLatest(t *testing.T) {
	volume := startFakeVolumeServer(t)
	filerImpl := &ambiguousPutFiler{
		volume: volume,
		entries: map[string]*filer_pb.Entry{
			"/buckets/b": {
				Name:        "b",
				IsDirectory: true,
				Attributes:  &filer_pb.FuseAttributes{},
				Extended:    map[string][]byte{s3_constants.ExtVersioningKey: []byte(s3_constants.VersioningSuspended)},
			},
			"/buckets/b/k.versions": {
				Name:        "k.versions",
				IsDirectory: true,
				Attributes:  &filer_pb.FuseAttributes{},
				Extended: map[string][]byte{
					s3_constants.ExtLatestVersionFileNameKey: []byte("v_v1"),
				},
			},
			"/buckets/b/k.versions/v_v1": {
				Name:       "v_v1",
				Attributes: &filer_pb.FuseAttributes{FileSize: 0},
				Extended: map[string][]byte{
					s3_constants.ExtVersionIdKey:    []byte("v1"),
					s3_constants.ExtDeleteMarkerKey: []byte("true"),
				},
			},
		},
		apply: true,
	}
	filerAddr := startFakeFiler(t, filerImpl)
	s3a := newPutTestServer(t, filerAddr)
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, filerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{filerAddr}, 1)

	r := httptest.NewRequest(http.MethodPut, "/b/k", strings.NewReader("new"))
	r.Header.Set(s3_constants.IfNoneMatch, "*")
	_, code, _ := s3a.putSuspendedVersioningObject(r, "b", "k", r.Body, "")
	if code != s3err.ErrNone {
		t.Fatalf("suspended If-None-Match PUT over a delete-marker latest = %v, want success", code)
	}
	if filerImpl.entries["/buckets/b/k"] == nil {
		t.Fatal("null-version entry was not created")
	}
}

// A filer that predates condition_alt_key ignores the field and checks the
// empty null slot alone, so the transaction precondition-fails even though
// If-Match matches the served version. The gateway resends the transaction
// against the resolved version instead of surfacing the false 412.
func TestSuspendedPutIfMatchRecheckedWhenAltKeyIgnored(t *testing.T) {
	volume := startFakeVolumeServer(t)
	filerImpl := &ambiguousPutFiler{
		volume: volume,
		entries: map[string]*filer_pb.Entry{
			"/buckets/b": {
				Name:        "b",
				IsDirectory: true,
				Attributes:  &filer_pb.FuseAttributes{},
				Extended:    map[string][]byte{s3_constants.ExtVersioningKey: []byte(s3_constants.VersioningSuspended)},
			},
			"/buckets/b/k.versions": {
				Name:        "k.versions",
				IsDirectory: true,
				Attributes:  &filer_pb.FuseAttributes{},
				Extended: map[string][]byte{
					s3_constants.ExtLatestVersionIdKey:       []byte("v1"),
					s3_constants.ExtLatestVersionFileNameKey: []byte("v_v1"),
				},
			},
			"/buckets/b/k.versions/v_v1": {
				Name:       "v_v1",
				Attributes: &filer_pb.FuseAttributes{Md5: []byte{0xab, 0xc1, 0x23}, FileSize: 1},
				Extended: map[string][]byte{
					s3_constants.ExtETagKey:      []byte("abc123"),
					s3_constants.ExtVersionIdKey: []byte("v1"),
				},
			},
		},
		apply:        true,
		ignoreAltKey: true,
	}
	filerAddr := startFakeFiler(t, filerImpl)
	s3a := newPutTestServer(t, filerAddr)
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, filerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{filerAddr}, 1)

	var conditionKeys []string
	filerImpl.txnCheck = func(req *filer_pb.ObjectTransactionRequest) {
		conditionKeys = append(conditionKeys, req.ConditionKey)
	}

	r := httptest.NewRequest(http.MethodPut, "/b/k", strings.NewReader("new"))
	r.Header.Set(s3_constants.IfMatch, `"abc123"`)
	_, code, _ := s3a.putSuspendedVersioningObject(r, "b", "k", r.Body, "")
	if code != s3err.ErrNone {
		t.Fatalf("suspended If-Match PUT against a filer ignoring condition_alt_key = %v", code)
	}
	if filerImpl.entries["/buckets/b/k"] == nil {
		t.Fatal("null-version entry was not created")
	}
	if filerImpl.txnCount != 2 {
		t.Fatalf("got %d transactions, want the routed attempt plus a resend against the resolved version", filerImpl.txnCount)
	}
	if len(conditionKeys) != 2 || conditionKeys[0] != "" || conditionKeys[1] != "/buckets/b/k.versions/v_v1" {
		t.Fatalf("condition keys = %v, want [\"\" \"/buckets/b/k.versions/v_v1\"]", conditionKeys)
	}
}

func TestTxnConditionHoldsQuotedStoredETag(t *testing.T) {
	stored := &filer_pb.Entry{Extended: map[string][]byte{s3_constants.ExtETagKey: []byte(`"abc123"`)}}
	match := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: []string{`"abc123"`}}}}
	notMatch := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ETAG_NOT_MATCH, Etags: []string{"abc123"}}}}
	if !txnConditionHolds(match, stored) || txnConditionHolds(notMatch, stored) {
		t.Fatalf("a quoted stored ETag must compare equal to the same ETag")
	}
}

// overloadedUploadError returns what a chunk upload to a holder answering
// status yields, wrapped the way UploadReaderInChunks wraps it.
func overloadedUploadError(t *testing.T, status int) error {
	t.Helper()
	holder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(status)
		io.WriteString(w, `{"error":"volume server upload limit"}`)
	}))
	defer holder.Close()
	uploader, err := operation.NewUploader()
	if err != nil {
		t.Fatal(err)
	}
	_, err = uploader.UploadData(context.Background(), []byte("hello"), &operation.UploadOption{
		UploadUrl:   holder.URL + "/3,01637037d6",
		MaxAttempts: 1,
	})
	if err == nil {
		t.Fatalf("upload against a %d holder succeeded", status)
	}
	return fmt.Errorf("upload chunk: %w", err)
}

// CopyObject and UploadPartCopy write chunks too: a destination volume short
// of budget, or a stalled chunk write, is SlowDown there as for PutObject.
func TestMapCopyErrorOverloadIsSlowDown(t *testing.T) {
	s3a := &S3ApiServer{}
	tests := []struct {
		name string
		err  error
		want s3err.ErrorCode
	}{
		{"volume 503", fmt.Errorf("upload chunk data: %w", overloadedUploadError(t, http.StatusServiceUnavailable)), s3err.ErrTooManyRequest},
		{"volume 429", fmt.Errorf("upload chunk data: %w", overloadedUploadError(t, http.StatusTooManyRequests)), s3err.ErrTooManyRequest},
		{"exhausted stall", fmt.Errorf("upload chunk data: %w", operation.ErrUploadStalled), s3err.ErrTooManyRequest},
		{"volume 500", fmt.Errorf("upload chunk data: %w", overloadedUploadError(t, http.StatusInternalServerError)), s3err.ErrInternalError},
		{"plain error", errors.New("upload chunk data: 503 service unavailable"), s3err.ErrInternalError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := s3a.mapCopyErrorToS3Error(tt.err); got != tt.want {
				t.Errorf("mapCopyErrorToS3Error(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

// A volume that refuses the write for lack of budget, or a stall that used up
// its retries, is load the client should back off from: SlowDown, not a 500
// the client cannot tell from a fault.
func TestMapChunkedUploadErrorOverloadIsSlowDown(t *testing.T) {
	// A dial failure is a status-0 error too, but not a stall.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedAddr := lis.Addr().String()
	lis.Close()
	uploader, err := operation.NewUploader()
	if err != nil {
		t.Fatal(err)
	}
	_, dialErr := uploader.UploadData(context.Background(), []byte("hello"), &operation.UploadOption{
		UploadUrl:   "http://" + closedAddr + "/3,01637037d6",
		MaxAttempts: 1,
	})
	if dialErr == nil {
		t.Fatal("upload to a closed port succeeded")
	}

	tests := []struct {
		name string
		err  error
		want s3err.ErrorCode
	}{
		{"volume 503", overloadedUploadError(t, http.StatusServiceUnavailable), s3err.ErrTooManyRequest},
		{"volume 429", overloadedUploadError(t, http.StatusTooManyRequests), s3err.ErrTooManyRequest},
		{"exhausted stall", fmt.Errorf("upload chunk: %w", operation.ErrUploadStalled), s3err.ErrTooManyRequest},
		{"chunk out of time", fmt.Errorf("%w: upload chunk: %w", operation.ErrChunkTimedOut, context.DeadlineExceeded), s3err.ErrTooManyRequest},
		{"volume 500", overloadedUploadError(t, http.StatusInternalServerError), s3err.ErrInternalError},
		{"dial failure", fmt.Errorf("upload chunk: %w", dialErr), s3err.ErrInternalError},
		{"plain error", errors.New("upload chunk: 503 service unavailable"), s3err.ErrInternalError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := mapChunkedUploadErrorToS3Error(context.Background(), tt.err); got != tt.want {
				t.Errorf("mapChunkedUploadErrorToS3Error(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

// End to end: every holder over budget answers 503; the PUT answers SlowDown
// after one reassign, not an InternalError after three.
func TestPutToFilerVolumeOverloadAnswersSlowDown(t *testing.T) {
	volume := startFakeVolumeServer(t)
	volume.mu.Lock()
	volume.uploadStatus = http.StatusServiceUnavailable
	volume.mu.Unlock()
	filerImpl := &ambiguousPutFiler{volume: volume, entries: map[string]*filer_pb.Entry{}, apply: true}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))

	_, code := putTestObject(t, s3a)
	if code != s3err.ErrTooManyRequest {
		t.Fatalf("putToFiler returned %v, want ErrTooManyRequest (SlowDown)", code)
	}
	volume.mu.Lock()
	uploads := volume.uploads
	volume.mu.Unlock()
	if uploads != 2 {
		t.Fatalf("volume saw %d upload POSTs, want 2 (one per assignment)", uploads)
	}
}

// A write that fails part way answers SlowDown without waiting for the chunks
// that landed to be deleted: under load a volume takes seconds per delete, and
// a client still waiting for them gives up and sends the PUT again.
func TestPutToFilerAnswersBeforeOrphanCleanup(t *testing.T) {
	volume := startFakeVolumeServer(t)
	release := make(chan struct{})
	volume.mu.Lock()
	volume.uploadStatus = http.StatusServiceUnavailable
	volume.storeFirst = 1
	volume.holdBatchDelete = release
	volume.mu.Unlock()
	filerImpl := &ambiguousPutFiler{volume: volume, entries: map[string]*filer_pb.Entry{}, apply: true}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))
	s3a.option.MaxMB = 1

	r := httptest.NewRequest(http.MethodPut, "/b/o", nil)
	done := make(chan s3err.ErrorCode, 1)
	go func() {
		_, code, _ := s3a.putToFiler(r, "/buckets/b/o", bytes.NewReader(make([]byte, 3<<20)), "b", "o", 1, 0, nil, false, "")
		done <- code
	}()
	select {
	case code := <-done:
		if code != s3err.ErrTooManyRequest {
			t.Fatalf("putToFiler returned %v, want ErrTooManyRequest (SlowDown)", code)
		}
	case <-time.After(10 * time.Second):
		close(release)
		t.Fatal("the answer waited for the orphaned chunks to be deleted")
	}
	if deleted := volume.deleted(); len(deleted) != 0 {
		t.Fatalf("orphans deleted before the hold was released: %v", deleted)
	}

	// The cleanup still runs, and deletes the one chunk that landed.
	close(release)
	s3a.orphanCleanups.Wait(time.Minute)
	volume.mu.Lock()
	landed := make([]string, 0, len(volume.stored))
	for fid := range volume.stored {
		landed = append(landed, fid)
	}
	volume.mu.Unlock()
	if deleted := volume.deleted(); len(landed) != 1 || len(deleted) != 1 || deleted[0] != landed[0] {
		t.Fatalf("orphan cleanup deleted %v, want only the chunk that landed, %v", deleted, landed)
	}
}

// A body that fails its digest, and a create the filer refused, leave chunks
// behind too, and answer without waiting for them.
func TestPutToFilerRefusedWriteAnswersBeforeOrphanCleanup(t *testing.T) {
	for _, tc := range []struct {
		name      string
		sha256    string
		createErr error
	}{
		// SHA-256, not Content-Md5: under fips140=only no MD5 is computed, so a
		// Content-Md5 mismatch would not refuse the write.
		{name: "digest mismatch", sha256: "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU="},
		{name: "create refused", createErr: status.Error(codes.Internal, "store is down")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			volume := startFakeVolumeServer(t)
			release := make(chan struct{})
			volume.mu.Lock()
			volume.holdBatchDelete = release
			volume.mu.Unlock()
			filerImpl := &ambiguousPutFiler{volume: volume, entries: map[string]*filer_pb.Entry{}, createErr: tc.createErr}
			s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))

			r := httptest.NewRequest(http.MethodPut, "/b/o", nil)
			if tc.sha256 != "" {
				r.Header.Set(s3_constants.AmzChecksumSHA256, tc.sha256)
			}
			done := make(chan s3err.ErrorCode, 1)
			go func() {
				_, code, _ := s3a.putToFiler(r, "/buckets/b/.uploads/u/0001.part", strings.NewReader("hello world"), "b", "", 1, 0, nil, false, "")
				done <- code
			}()
			select {
			case code := <-done:
				if code == s3err.ErrNone {
					t.Fatal("the refused write was reported as stored")
				}
			case <-time.After(10 * time.Second):
				close(release)
				t.Fatal("the answer waited for the orphaned chunks to be deleted")
			}
			close(release)
			s3a.orphanCleanups.Wait(time.Minute)
			if deleted := volume.deleted(); len(deleted) != 1 {
				t.Fatalf("orphan cleanup deleted %v, want the one chunk that landed", deleted)
			}
		})
	}
}

// A stopping gateway waits for the cleanups its answered requests left running:
// the HTTP drain no longer does, and nothing else deletes those chunks.
func TestShutdownWaitsForOrphanCleanups(t *testing.T) {
	volume := startFakeVolumeServer(t)
	release := make(chan struct{})
	volume.mu.Lock()
	volume.holdBatchDelete = release
	volume.mu.Unlock()
	s3a := newPutTestServer(t, startFakeFiler(t, &ambiguousPutFiler{volume: volume, entries: map[string]*filer_pb.Entry{}}))
	s3a.deleteOrphanedChunksAfterAnswer([]*filer_pb.FileChunk{{FileId: "3,0100000001"}})

	stopped := make(chan struct{})
	go func() {
		s3a.Shutdown()
		close(stopped)
	}()
	select {
	case <-stopped:
		t.Error("the gateway stopped with a cleanup still running")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	<-stopped
	if deleted := volume.deleted(); len(deleted) != 1 {
		t.Fatalf("deleted %v, want the orphaned chunk", deleted)
	}
}

// The same holds for the deletes of a failed chunk attempt.
func TestShutdownWaitsForChunkCleanups(t *testing.T) {
	util_http.InitGlobalHttpClient()
	release := make(chan struct{})
	var deletes atomic.Int32
	holder := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			<-release
			deletes.Add(1)
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer holder.Close()
	_, err := operation.UploadReaderInChunks(context.Background(), strings.NewReader("hello"), &operation.ChunkedUploadOption{
		ChunkSize: 1024,
		AssignFunc: func(context.Context, int, uint64) (*operation.VolumeAssignRequest, *operation.AssignResult, error) {
			return nil, &operation.AssignResult{Fid: "3,0100000001", Url: strings.TrimPrefix(holder.URL, "http://"), Count: 1}, nil
		},
	})
	if err == nil {
		t.Fatal("the refused chunk was reported as stored")
	}

	stopped := make(chan struct{})
	go func() {
		(&S3ApiServer{}).Shutdown()
		close(stopped)
	}()
	select {
	case <-stopped:
		t.Error("the gateway stopped with a cleanup still running")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	<-stopped
	if got := deletes.Load(); got != 1 {
		t.Fatalf("%d deletes of the abandoned chunk, want 1", got)
	}
}

// The client going away must stop the chunk uploads: they follow the request
// context instead of running on, holding buffers, until a volume times out.
func TestPutToFilerClientGoneCancelsChunkUploads(t *testing.T) {
	volume := startFakeVolumeServer(t)
	volume.mu.Lock()
	volume.holdUploads = true
	volume.gotUpload = make(chan struct{}, 1)
	volume.mu.Unlock()
	filerImpl := &ambiguousPutFiler{volume: volume, entries: map[string]*filer_pb.Entry{}, apply: true}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := httptest.NewRequest(http.MethodPut, "/b/o", nil).WithContext(ctx)

	type result struct {
		code s3err.ErrorCode
	}
	done := make(chan result, 1)
	go func() {
		_, code, _ := s3a.putToFiler(r, "/buckets/b/o", strings.NewReader("hello world"), "b", "o", 1, 0, nil, false, "")
		done <- result{code}
	}()

	select {
	case <-volume.gotUpload:
	case <-time.After(5 * time.Second):
		t.Fatal("the volume never received the chunk upload")
	}
	time.AfterFunc(100*time.Millisecond, cancel)

	select {
	case res := <-done:
		if res.code != s3err.ErrClientDisconnected {
			t.Fatalf("putToFiler returned %v, want ErrClientDisconnected", res.code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("putToFiler kept running after the client went away")
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		volume.mu.Lock()
		cancelled := volume.uploadsCancelled
		volume.mu.Unlock()
		if cancelled > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the volume never saw the upload being cancelled")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// The volume commits on a context that ignores the cancel, so a body it
	// already holds may still land: the cancelled chunk's fid must be deleted
	// rather than left as a needle nothing references. The delete runs after
	// the upload returned, so give it a moment.
	filerImpl.mu.Lock()
	assigned := fmt.Sprintf("3,%016x%08x", filerImpl.nextKey, uint32(filerImpl.nextKey))
	filerImpl.mu.Unlock()
	for deadline := time.Now().Add(5 * time.Second); !slices.Contains(volume.httpDeleted(), assigned); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the cancelled chunk %s was not deleted, deletes=%v", assigned, volume.httpDeleted())
		}
	}
}
