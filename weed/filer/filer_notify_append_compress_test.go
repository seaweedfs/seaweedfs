package filer

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type assignMaster struct {
	collectionDeleteMaster
	volumeUrl string
	requests  chan *master_pb.AssignRequest
}

func (m *assignMaster) Assign(ctx context.Context, req *master_pb.AssignRequest) (*master_pb.AssignResponse, error) {
	m.requests <- req
	location := &master_pb.Location{Url: m.volumeUrl, PublicUrl: m.volumeUrl}
	return &master_pb.AssignResponse{Fid: "3,01637037d6", Count: 1, Location: location}, nil
}

type receivedPiece struct {
	contentEncoding string
	fsync           string
	body            []byte
}

func uploadMetaLogPiece(t *testing.T, data []byte, rules ...*filer_pb.FilerConf_PathConf) (*master_pb.AssignRequest, receivedPiece, *filer_pb.FileChunk) {
	t.Helper()
	f, assigns, received := newMetaLogUploadFiler(t)
	for _, rule := range rules {
		require.NoError(t, f.FilerConf.SetLocationConf(rule))
	}

	chunk, _, err := f.assignAndUpload(context.Background(), string(appendTestLog), data)
	require.NoError(t, err)
	return <-assigns, <-received, chunk
}

func newMetaLogUploadFiler(t *testing.T) (*Filer, <-chan *master_pb.AssignRequest, <-chan receivedPiece) {
	t.Helper()
	received := make(chan receivedPiece, 1)
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		part, err := r.MultipartReader()
		require.NoError(t, err)
		p, err := part.NextPart()
		require.NoError(t, err)
		body, err := io.ReadAll(p)
		require.NoError(t, err)
		received <- receivedPiece{contentEncoding: p.Header.Get("Content-Encoding"), fsync: r.URL.Query().Get("fsync"), body: body}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(operation.UploadResult{Size: uint32(len(body))})
	}))
	t.Cleanup(volume.Close)

	master := &assignMaster{
		collectionDeleteMaster: collectionDeleteMaster{calls: make(chan collectionDeleteCall, 1)},
		volumeUrl:              strings.TrimPrefix(volume.URL, "http://"),
		requests:               make(chan *master_pb.AssignRequest, 1),
	}
	f, _ := newFilerWithMaster(t, master)
	f.GrpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	return f, master.requests, received
}

func metaLogRecords(t *testing.T, n int) []byte {
	t.Helper()
	chunks := make([]*filer_pb.FileChunk, 200)
	for i := range chunks {
		md5 := make([]byte, 16)
		_, err := rand.Read(md5)
		require.NoError(t, err)
		chunks[i] = &filer_pb.FileChunk{
			FileId: fmt.Sprintf("%d,%x%08x", i%7+1, i+1, binary.BigEndian.Uint32(md5)),
			Offset: int64(i) * 256,
			Size:   256,
			ETag:   base64.StdEncoding.EncodeToString(md5),
		}
	}
	var buf []byte
	for i := 0; i < n; i++ {
		event, err := proto.Marshal(&filer_pb.SubscribeMetadataResponse{
			Directory: "/soak",
			EventNotification: &filer_pb.EventNotification{
				OldEntry: &filer_pb.Entry{Name: "journal.log", Chunks: chunks[:len(chunks)-1]},
				NewEntry: &filer_pb.Entry{Name: "journal.log", Chunks: chunks},
			},
			TsNs: int64(i + 1),
		})
		require.NoError(t, err)
		record, err := proto.Marshal(&filer_pb.LogEntry{TsNs: int64(i + 1), Data: event})
		require.NoError(t, err)
		size := make([]byte, 4)
		util.Uint32toBytes(size, uint32(len(record)))
		buf = append(buf, size...)
		buf = append(buf, record...)
	}
	return buf
}

func TestMetaLogPieceUploadsCompressed(t *testing.T) {
	data := metaLogRecords(t, 50)

	assign, piece, chunk := uploadMetaLogPiece(t, data)

	require.Equal(t, "gzip", piece.contentEncoding)
	decompressed, err := util.DecompressData(piece.body)
	require.NoError(t, err)
	assert.Equal(t, data, decompressed)
	assert.Less(t, len(piece.body)*5, len(data), "repeated chunk lists should compress well")
	assert.Equal(t, uint64(len(piece.body)), assign.GetExpectedDataSize(), "assign sizes the bytes actually stored")
	assert.True(t, chunk.IsCompressed)
	assert.Equal(t, uint64(len(data)), chunk.Size, "chunk size and offsets stay in log bytes")
}

func TestMetaLogPieceUploadsIncompressibleAsIs(t *testing.T) {
	data := make([]byte, 64*1024)
	_, err := rand.Read(data)
	require.NoError(t, err)

	_, piece, chunk := uploadMetaLogPiece(t, data)

	assert.Empty(t, piece.contentEncoding)
	assert.Equal(t, data, piece.body)
	assert.False(t, chunk.IsCompressed)
	assert.Equal(t, uint64(len(data)), chunk.Size)
}

type fullCollectionMaster struct {
	assignMaster
	full     string
	fullErr  error
	attempts atomic.Int32
}

func (m *fullCollectionMaster) Assign(ctx context.Context, req *master_pb.AssignRequest) (*master_pb.AssignResponse, error) {
	if req.Collection == m.full {
		if m.attempts.Add(1) == 1 {
			m.requests <- req
		}
		if m.fullErr != nil {
			return nil, m.fullErr
		}
		return nil, fmt.Errorf("no free volumes left for collection %s", m.full)
	}
	return m.assignMaster.Assign(ctx, req)
}

func TestMetaLogPieceFallsBackWhenMetaCollectionIsFull(t *testing.T) {
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(operation.UploadResult{Size: 1})
	}))
	t.Cleanup(volume.Close)

	master := &fullCollectionMaster{
		assignMaster: assignMaster{
			collectionDeleteMaster: collectionDeleteMaster{calls: make(chan collectionDeleteCall, 1)},
			volumeUrl:              strings.TrimPrefix(volume.URL, "http://"),
			requests:               make(chan *master_pb.AssignRequest, 2),
		},
		full: "filer-meta",
	}
	f, _ := newFilerWithMaster(t, master)
	f.GrpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	f.metaLogTargetCollection = "filer-meta"
	f.metaLogTargetReplication = "001"
	f.metaLogVolumeGrowthCount = 2
	f.metaLogCollection = "mydata"
	require.NoError(t, f.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{
		LocationPrefix: SystemLogDir + "/",
		Ttl:            "2d",
	}))

	ctx := context.Background()
	require.NoError(t, f.appendToFile(ctx, string(appendTestLog), []byte("x"), 0))

	own, shared := <-master.requests, <-master.requests
	assert.Equal(t, "filer-meta", own.GetCollection())
	assert.Equal(t, "2d", own.GetTtl())
	assert.Equal(t, "001", own.GetReplication())
	assert.Equal(t, uint32(2), own.GetWritableVolumeCount())
	assert.Equal(t, "mydata", shared.GetCollection())
	assert.Equal(t, "2d", shared.GetTtl())
	assert.Empty(t, shared.GetReplication())
	assert.Zero(t, shared.GetWritableVolumeCount(), "the shared collection keeps its own growth count")

	entry, err := f.FindEntry(ctx, appendTestLog)
	require.NoError(t, err)
	assert.Equal(t, int32(2*24*60*60), entry.TtlSec)

	// A rule change must not expire later chunks before the file referencing them.
	require.NoError(t, f.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{
		LocationPrefix: SystemLogDir + "/",
		Ttl:            "1h",
	}))
	require.NoError(t, f.appendToFile(ctx, string(appendTestLog), []byte("y"), 0))
	assert.Equal(t, "2d", (<-master.requests).GetTtl())
	require.NoError(t, f.appendToFile(ctx, SystemLogDir+"/2026-11-05/10-01.00000001", []byte("z"), 0))
	assert.Equal(t, "1h", (<-master.requests).GetTtl())

	f.FilerConf.DeleteLocationConf(SystemLogDir + "/")
	require.NoError(t, f.appendToFile(ctx, string(appendTestLog), []byte("w"), 0))
	assert.Equal(t, "2d", (<-master.requests).GetTtl(), "removing the rule must not strand a permanent chunk")

	// The clock was set back after the records were stamped. A reader goes by the
	// time of the chunk, the file expires with the chunk it was uploaded in.
	stamped := time.Now().Add(5 * time.Minute)
	setBack := util.FullPath(SystemLogDir + "/2026-11-05/10-06.00000001")
	require.NoError(t, f.appendToFile(ctx, string(setBack), []byte("v"), stamped.UnixNano()))
	<-master.requests
	entry, err = f.FindEntry(ctx, setBack)
	require.NoError(t, err)
	assert.Equal(t, stamped.UnixNano(), entry.GetChunks()[0].ModifiedTsNs)
	assert.False(t, entry.Crtime.After(time.Now()))
}

func TestMetaLogPieceFallsBackWhileMetaCollectionKeepsGrowing(t *testing.T) {
	budget := metaLogOwnAssignBudget
	metaLogOwnAssignBudget = time.Second
	t.Cleanup(func() { metaLogOwnAssignBudget = budget })

	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(operation.UploadResult{Size: 1})
	}))
	t.Cleanup(volume.Close)

	master := &fullCollectionMaster{
		assignMaster: assignMaster{
			collectionDeleteMaster: collectionDeleteMaster{calls: make(chan collectionDeleteCall, 1)},
			volumeUrl:              strings.TrimPrefix(volume.URL, "http://"),
			requests:               make(chan *master_pb.AssignRequest, 3),
		},
		full:    "meta",
		fullErr: status.Error(codes.ResourceExhausted, "no writable volumes for meta, volume growth in progress"),
	}
	f, _ := newFilerWithMaster(t, master)
	f.GrpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	f.metaLogTargetCollection = "meta"
	f.metaLogCollection = "mydata"

	start := time.Now()
	_, _, err := f.assignAndUpload(context.Background(), string(appendTestLog), []byte("x"))
	require.NoError(t, err)
	assert.Less(t, time.Since(start), 5*time.Second, "the fallback must not wait for the whole assign budget")
	assert.Equal(t, "meta", (<-master.requests).GetCollection())
	assert.Equal(t, "mydata", (<-master.requests).GetCollection())

	attempts := master.attempts.Load()
	_, _, err = f.assignAndUpload(context.Background(), string(appendTestLog), []byte("x"))
	require.NoError(t, err)
	assert.Equal(t, "mydata", (<-master.requests).GetCollection())
	assert.Equal(t, attempts, master.attempts.Load(), "the next piece skips the collection that just failed")
}

func TestMetaLogPieceRetriesMetaCollectionWhenFallbackFails(t *testing.T) {
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(operation.UploadResult{Size: 1})
	}))
	t.Cleanup(volume.Close)

	master := &fullCollectionMaster{
		assignMaster: assignMaster{
			collectionDeleteMaster: collectionDeleteMaster{calls: make(chan collectionDeleteCall, 1)},
			volumeUrl:              strings.TrimPrefix(volume.URL, "http://"),
			requests:               make(chan *master_pb.AssignRequest, 2),
		},
		full: "mydata",
	}
	f, _ := newFilerWithMaster(t, master)
	f.GrpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	f.metaLogTargetCollection = "meta"
	f.metaLogCollection = "mydata"
	f.metaLogOwnAssignPausedUntil.Store(time.Now().Add(time.Hour).UnixNano())

	_, _, err := f.assignAndUpload(context.Background(), string(appendTestLog), []byte("x"))
	require.Error(t, err)
	assert.Equal(t, "mydata", (<-master.requests).GetCollection())

	_, _, err = f.assignAndUpload(context.Background(), string(appendTestLog), []byte("x"))
	require.NoError(t, err, "a failed fallback ends the pause on the meta collection")
	assert.Equal(t, "meta", (<-master.requests).GetCollection())
}

func TestMetaLogAssignPathTTL(t *testing.T) {
	for _, tc := range []struct {
		name    string
		ttl     string
		want    string
		seconds int32
	}{
		{"unset", "", "", 0},
		{"malformed", "bad", "", 0},
		{"overflows entry TTL", "100y", "", 0},
		{"configured", "2d", "2d", 172800},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &Filer{FilerConf: NewFilerConf()}
			require.NoError(t, f.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{
				LocationPrefix: SystemLogDir + "/",
				Collection:     "logs",
				Ttl:            tc.ttl,
			}))
			requests, ttlSec := f.metaLogAssignRequests(string(appendTestLog), 1)
			require.Len(t, requests, 1)
			assert.Equal(t, "logs", requests[0].Collection)
			assert.Equal(t, tc.want, requests[0].Ttl)
			assert.Equal(t, tc.seconds, ttlSec)
		})
	}
}

func TestMetaLogAssignWithoutOwnCollection(t *testing.T) {
	f := &Filer{metaLogCollection: "mydata", metaLogVolumeGrowthCount: 2}
	requests, _ := f.metaLogAssignRequests(string(appendTestLog), 1)
	require.Len(t, requests, 1)
	assert.Equal(t, "mydata", requests[0].Collection)
	assert.Zero(t, requests[0].WritableVolumeCount, "the growth count is only for the meta log collection")

	f.metaLogTargetCollection = "mydata"
	requests, _ = f.metaLogAssignRequests(string(appendTestLog), 1)
	require.Len(t, requests, 1)
	assert.Equal(t, uint32(2), requests[0].WritableVolumeCount)
}

func TestMetaLogPieceUploadHonorsThePathFsyncRule(t *testing.T) {
	data := metaLogRecords(t, 1)

	_, piece, _ := uploadMetaLogPiece(t, data, &filer_pb.FilerConf_PathConf{LocationPrefix: "/topics/", Fsync: proto.Bool(true)})
	assert.Equal(t, "true", piece.fsync)

	_, piece, _ = uploadMetaLogPiece(t, data, &filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/", Fsync: proto.Bool(true)})
	assert.Empty(t, piece.fsync, "a rule on another path must not sync the log")
}
