package engine

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// logFiler serves a topic's directories and log files as a filer and its volume server do.
type logFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	dirs   map[string][]*filer_pb.Entry
	chunks map[string][]byte
	volume string
	conn   *grpc.ClientConn
}

func (f *logFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	for _, entry := range f.dirs[req.Directory] {
		if entry.Name > req.StartFromFileName || (req.InclusiveStartFrom && entry.Name == req.StartFromFileName) {
			if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: entry}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (f *logFiler) LookupDirectoryEntry(context.Context, *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
}

func (f *logFiler) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	resp := &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{}}
	for _, vid := range req.VolumeIds {
		resp.LocationsMap[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: f.volume}}}
	}
	return resp, nil
}

func (f *logFiler) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(filer_pb.NewSeaweedFilerClient(f.conn))
}
func (f *logFiler) AdjustedUrl(location *filer_pb.Location) string { return location.Url }
func (f *logFiler) GetDataCenter() string                          { return "" }

// logBroker names the topic's schema and holds the rows not flushed yet, by partition range start.
type logBroker struct {
	*MockBrokerClient
	filer     *logFiler
	unflushed map[int32][]*filer_pb.LogEntry
}

func (b *logBroker) GetTopicSchema(context.Context, string, string) (*schema_pb.RecordType, []string, string, error) {
	scalar := func(name string, scalarType schema_pb.ScalarType) *schema_pb.Field {
		return &schema_pb.Field{Name: name, Type: &schema_pb.Type{Kind: &schema_pb.Type_ScalarType{ScalarType: scalarType}}}
	}
	return &schema_pb.RecordType{Fields: []*schema_pb.Field{scalar("id", schema_pb.ScalarType_INT64), scalar("name", schema_pb.ScalarType_STRING)}}, nil, "", nil
}
func (b *logBroker) GetFilerClient() (filer_pb.FilerClient, error) { return b.filer, nil }
func (b *logBroker) GetUnflushedMessages(_ context.Context, _, _ string, partition topic.Partition, _ int64) ([]*filer_pb.LogEntry, error) {
	return b.unflushed[partition.RangeStart], nil
}

// logStart is the time the log file is named after; row id is stamped id nanoseconds later.
const logStart = int64(1735689600000000000) // 2025-01-01T00:00:00Z

func logRow(id int64) *filer_pb.LogEntry {
	data, _ := proto.Marshal(&schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{
		"id":   {Kind: &schema_pb.Value_Int64Value{Int64Value: id}},
		"name": {Kind: &schema_pb.Value_StringValue{StringValue: fmt.Sprintf("n%02d", id)}},
	}})
	return &filer_pb.LogEntry{TsNs: logStart + id, Data: data}
}

// newLogTopic writes one log file per partition: partition 0 holds ids 10..19 and partition 1
// holds 0..9.
func newLogTopic(t *testing.T) *logBroker {
	if util_http.GetGlobalHttpClient() == nil {
		util_http.InitGlobalHttpClient()
	}
	filer := &logFiler{dirs: map[string][]*filer_pb.Entry{}, chunks: map[string][]byte{}}

	const version = "v2025-01-01-00-00-00"
	topicDir := "/topics/kafka/t"
	dir := func(name string) *filer_pb.Entry { return &filer_pb.Entry{Name: name, IsDirectory: true} }
	filer.dirs[topicDir] = []*filer_pb.Entry{dir(version)}
	for i, partition := range []string{"0000-1260", "1260-2520"} {
		var content []byte
		for id := int64(10 - 10*i); id < int64(20-10*i); id++ {
			entry, err := proto.Marshal(logRow(id))
			if err != nil {
				t.Fatal(err)
			}
			content = append(binary.BigEndian.AppendUint32(content, uint32(len(entry))), entry...)
		}
		fileId := fmt.Sprintf("7,%x%08x", i+1, time.Now().UnixNano()&0xffffffff)
		filer.chunks[fileId] = content
		filer.dirs[topicDir+"/"+version] = append(filer.dirs[topicDir+"/"+version], dir(partition))
		filer.dirs[topicDir+"/"+version+"/"+partition] = []*filer_pb.Entry{{
			Name:       "2025-01-01-00-00-00.00000000000000000000",
			Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(content))},
			Chunks:     []*filer_pb.FileChunk{{FileId: fileId, Size: uint64(len(content))}},
		}}
	}

	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(filer.chunks[strings.TrimPrefix(r.URL.Path, "/")]))
	}))
	t.Cleanup(volume.Close)
	filer.volume = strings.TrimPrefix(volume.URL, "http://")

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, filer)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	filer.conn, err = grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { filer.conn.Close() })

	return &logBroker{MockBrokerClient: NewMockBrokerClient(), filer: filer, unflushed: map[int32][]*filer_pb.LogEntry{}}
}

func TestAggregatesMatchTheRows(t *testing.T) {
	for _, tc := range []struct {
		name      string
		query     string
		unflushed bool // ids 20 and -1 still in the brokers' buffers
		want      string
	}{
		{"min and max span the partitions", "SELECT MIN(id), MAX(id), MIN(name), MAX(name) FROM t", false, "0 19 n00 n19"},
		{"min and max see unflushed rows", "SELECT MIN(id), MAX(id), COUNT(*) FROM t", true, "-1 20 22"},
		{"count applies a time filter", "SELECT COUNT(*) FROM t WHERE _ts > 1735689600000000009", false, "10"},
		{"min and max apply a time filter", "SELECT MIN(id), MAX(id) FROM t WHERE _ts < 1735689600000000005", false, "0 4"},
		{"an inclusive time bound keeps its row", "SELECT COUNT(*), MIN(id) FROM t WHERE _ts >= 1735689600000000010", false, "10 10"},
		{"count applies a not-equal time filter to unflushed rows", "SELECT COUNT(*) FROM t WHERE _ts_ns != 1735689600000000020", true, "21"},
		{"count applies an equal time filter to unflushed rows", "SELECT COUNT(*) FROM t WHERE _ts_ns = 1735689599999999999", true, "1"},
		{"count applies a time filter to unflushed rows", "SELECT COUNT(*) FROM t WHERE _ts_ns > 1735689600000000019", true, "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			broker := newLogTopic(t)
			if tc.unflushed {
				broker.unflushed[0] = []*filer_pb.LogEntry{logRow(20)}
				broker.unflushed[1260] = []*filer_pb.LogEntry{logRow(-1)}
			}
			engine := &SQLEngine{catalog: &SchemaCatalog{databases: map[string]*DatabaseInfo{}, currentDatabase: "kafka", brokerClient: broker}}

			result, err := engine.ExecuteSQL(context.Background(), tc.query)
			if err != nil || result.Error != nil {
				t.Fatalf("%s: %v %v", tc.query, err, result.Error)
			}
			var got []string
			for _, value := range result.Rows[0] {
				got = append(got, value.ToString())
			}
			if strings.Join(got, " ") != tc.want {
				t.Errorf("%s = %q, want %q", tc.query, strings.Join(got, " "), tc.want)
			}
		})
	}
}
