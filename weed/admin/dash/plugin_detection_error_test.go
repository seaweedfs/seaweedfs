package dash

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/admin/plugin"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/peer"
)

// detectorStream is a worker that finds nothing, and cannot scan the filer group g2.
type detectorStream struct {
	grpc.ServerStream
	ctx  context.Context
	sent chan *plugin_pb.WorkerToAdminMessage
}

func (s *detectorStream) Context() context.Context { return s.ctx }

func (s *detectorStream) Recv() (*plugin_pb.WorkerToAdminMessage, error) {
	select {
	case message := <-s.sent:
		return message, nil
	case <-s.ctx.Done():
		return nil, io.EOF
	}
}

func (s *detectorStream) Send(message *plugin_pb.AdminToWorkerMessage) error {
	request := message.GetRunDetectionRequest()
	if request == nil {
		return nil
	}
	complete := &plugin_pb.DetectionComplete{RequestId: request.RequestId, JobType: request.JobType, Success: true}
	if request.ClusterContext.FilerGroup == "g2" {
		complete.Success, complete.ErrorMessage = false, "filer is down"
	}
	s.sent <- &plugin_pb.WorkerToAdminMessage{WorkerId: "w", Body: &plugin_pb.WorkerToAdminMessage_DetectionComplete{DetectionComplete: complete}}
	return nil
}

func TestDetectAPITellsWhichFilerGroupFailed(t *testing.T) {
	const jobType = "iceberg_maintenance"
	p, err := plugin.New(plugin.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown()
	ctx, cancel := context.WithCancel(peer.NewContext(t.Context(), &peer.Peer{Addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)}}))
	defer cancel()
	stream := &detectorStream{ctx: ctx, sent: make(chan *plugin_pb.WorkerToAdminMessage, 10)}
	stream.sent <- &plugin_pb.WorkerToAdminMessage{WorkerId: "w", Body: &plugin_pb.WorkerToAdminMessage_Hello{Hello: &plugin_pb.WorkerHello{
		WorkerId:     "w",
		Capabilities: []*plugin_pb.JobTypeCapability{{JobType: jobType, CanDetect: true, MaxDetectionConcurrency: 1}},
	}}}
	go p.WorkerStream(stream)
	for deadline := time.Now().Add(10 * time.Second); len(p.ListWorkers()) == 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the worker did not connect")
		}
	}

	body := `{"cluster_context": {"filer_groups": [{"filer_group": "g1"}, {"filer_group": "g2"}, {"filer_group": "g3"}]}}`
	request := mux.SetURLVars(httptest.NewRequest(http.MethodPost, "/detect", strings.NewReader(body)), map[string]string{"jobType": jobType})
	recorder := httptest.NewRecorder()
	admin := newVolumeServersTestAdmin(t, &master_pb.TopologyInfo{})
	admin.plugin = p
	admin.TriggerPluginDetectionAPI(recorder, request)

	var response struct {
		DetectionError string `json:"detection_error"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if recorder.Code != http.StatusOK || !strings.Contains(response.DetectionError, `filer group "g2"`) || strings.Contains(response.DetectionError, "g1") {
		t.Errorf("status %d: %s", recorder.Code, recorder.Body)
	}
}
