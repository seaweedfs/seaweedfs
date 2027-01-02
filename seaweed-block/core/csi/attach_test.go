package csi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// attachMasterClient is a blockmaster's answer to the two attach calls.
type attachMasterClient struct {
	control.LifecycleServiceClient
	err   error
	calls []string
}

func (c *attachMasterClient) AttachVolume(_ context.Context, r *control.AttachVolumeRequest, _ ...grpc.CallOption) (*control.AttachVolumeResponse, error) {
	c.calls = append(c.calls, "attach "+r.GetVolumeId()+" "+r.GetNodeId())
	return &control.AttachVolumeResponse{}, c.err
}

func (c *attachMasterClient) DetachVolume(_ context.Context, r *control.DetachVolumeRequest, _ ...grpc.CallOption) (*control.DetachVolumeResponse, error) {
	c.calls = append(c.calls, "detach "+r.GetVolumeId()+" "+r.GetNodeId())
	return &control.DetachVolumeResponse{}, c.err
}

// A publish and an unpublish succeed only when blockmaster has recorded them. A
// blockmaster that does not know the calls keeps no record: then both succeed,
// as they did before.
func TestPublishAndUnpublishRecordTheNode(t *testing.T) {
	target := PublishTarget{VolumeID: "v1", Protocol: ProtocolNVMe, NVMeAddr: "192.0.2.1:4420", NQN: "nqn.x:v1"}
	for _, c := range []struct{ master, want codes.Code }{
		{codes.OK, codes.OK},
		{codes.Unimplemented, codes.OK},
		{codes.FailedPrecondition, codes.FailedPrecondition},
		{codes.Unavailable, codes.Unavailable},
	} {
		client := &attachMasterClient{err: status.Error(c.master, "answer")}
		s := NewControllerServer(&stubLookup{target: target})
		s.UseAttacher(NewControlLifecycleProvisioner(client))
		_, err := s.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{VolumeId: "v1", NodeId: "node-a", VolumeCapability: testVolumeCapability()})
		if status.Code(err) != c.want {
			t.Errorf("blockmaster answers %v: publish %v; want %v", c.master, err, c.want)
		}
		_, err = s.ControllerUnpublishVolume(context.Background(), &csipb.ControllerUnpublishVolumeRequest{VolumeId: "v1", NodeId: "node-a"})
		if status.Code(err) != c.want {
			t.Errorf("blockmaster answers %v: unpublish %v; want %v", c.master, err, c.want)
		}
		if len(client.calls) != 2 || client.calls[0] != "attach v1 node-a" || client.calls[1] != "detach v1 node-a" {
			t.Errorf("blockmaster got %q", client.calls)
		}
	}
}

// A volume is recorded for one node only if it is asked for with the access mode
// that the driver supports, and only if there is a target to hand out.
func TestPublishRecordsNoNodeForOtherVolumes(t *testing.T) {
	client := &attachMasterClient{}
	readers := testVolumeCapability()
	readers.AccessMode.Mode = csipb.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY
	s := NewControllerServer(&stubLookup{target: PublishTarget{VolumeID: "v1", ISCSIAddr: "192.0.2.1:3260", IQN: "iqn.x:v1"}})
	s.UseAttacher(NewControlLifecycleProvisioner(client))
	if _, err := s.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{VolumeId: "v1", NodeId: "node-a", VolumeCapability: readers}); err != nil {
		t.Fatalf("publish for several readers: %v", err)
	}
	s = NewControllerServer(&stubLookup{err: ErrPublishTargetNotFound})
	s.UseAttacher(NewControlLifecycleProvisioner(client))
	if _, err := s.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{VolumeId: "v1", NodeId: "node-a", VolumeCapability: testVolumeCapability()}); status.Code(err) != codes.NotFound {
		t.Fatalf("publish without a target: %v; want NotFound", err)
	}
	if len(client.calls) != 0 {
		t.Fatalf("blockmaster got %q; want nothing", client.calls)
	}
}

func TestPublishAndUnpublishCheckTheirRequests(t *testing.T) {
	s := NewControllerServer(&stubLookup{})
	if _, err := s.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{VolumeId: "v1", NodeId: "node-a"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("publish without a capability: %v; want InvalidArgument", err)
	}
	if _, err := s.ControllerUnpublishVolume(context.Background(), &csipb.ControllerUnpublishVolumeRequest{NodeId: "node-a"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("unpublish without a volume: %v; want InvalidArgument", err)
	}
}

// recordedFor is a blockmaster that has the volume on record for one node.
type recordedFor struct {
	node  string
	calls []string
}

func (r *recordedFor) AttachVolume(_ context.Context, _, node string) error {
	r.calls = append(r.calls, "attach "+node)
	if r.node != "" && r.node != node {
		return lifecycleclient.WithReasonMetadata(status.New(codes.FailedPrecondition, "another node has it"),
			lifecycleclient.ReasonAttachedElsewhere, map[string]string{lifecycleclient.NodeMetadata: r.node}).Err()
	}
	r.node = node
	return nil
}

func (r *recordedFor) DetachVolume(_ context.Context, _, node string) error {
	r.calls = append(r.calls, "detach "+node)
	if r.node == node {
		r.node = ""
	}
	return nil
}

type otherAttachment struct {
	name string
	err  error
}

func (o otherAttachment) OtherAttachment(context.Context, string, string) (string, error) {
	return o.name, o.err
}

// A node on record that Kubernetes knows nothing of would keep the volume from
// every other node for ever: nothing would detach it. A publish takes it back,
// but only if Kubernetes says for sure that no other node has the volume.
func TestPublishTakesBackARecordThatKubernetesDoesNotHave(t *testing.T) {
	for _, c := range []struct {
		name        string
		attachments VolumeAttachments
		want        codes.Code
		calls       string
	}{
		{"no other attachment", otherAttachment{}, codes.OK, "[attach node-b detach node-a attach node-b]"},
		{"node-a has one", otherAttachment{name: "csi-a"}, codes.FailedPrecondition, "[attach node-b]"},
		{"no answer", otherAttachment{err: errors.New("no answer")}, codes.FailedPrecondition, "[attach node-b]"},
		{"not in a cluster", nil, codes.FailedPrecondition, "[attach node-b]"},
	} {
		master := &recordedFor{node: "node-a"}
		s := NewControllerServer(&stubLookup{target: PublishTarget{VolumeID: "v1", Protocol: ProtocolNVMe, NVMeAddr: "192.0.2.1:4420", NQN: "nqn.x:v1"}})
		s.UseAttacher(master)
		if c.attachments != nil {
			s.UseVolumeAttachments(c.attachments)
		}
		_, err := s.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{VolumeId: "v1", NodeId: "node-b", VolumeCapability: testVolumeCapability()})
		if status.Code(err) != c.want || fmt.Sprint(master.calls) != c.calls {
			t.Errorf("%s: publish to node-b: %v, blockmaster got %v; want %v, %s", c.name, err, master.calls, c.want, c.calls)
		}
	}
}

func TestOtherAttachment(t *testing.T) {
	va := func(name, attacher, pv, node string) string {
		return fmt.Sprintf(`{"metadata":{"name":%q},"spec":{"attacher":%q,"nodeName":%q,"source":{"persistentVolumeName":%q}}}`, name, attacher, node, pv)
	}
	const volumes = `{"kind":"PersistentVolumeList","items":[
		{"metadata":{"name":"pv-1"},"spec":{"csi":{"volumeHandle":"v1"}}},
		{"metadata":{"name":"pv-2"},"spec":{"csi":{"volumeHandle":"v2"}}}]}`
	for _, c := range []struct {
		name, attachments, volumes, want string
		code                             int
		fails                            bool
	}{
		{name: "only the node that is published to", attachments: va("b", DriverName, "pv-1", "node-b")},
		{name: "another node", attachments: va("b", DriverName, "pv-1", "node-b") + "," + va("a", DriverName, "pv-1", "node-a"), want: "a"},
		{name: "another volume", attachments: va("a", DriverName, "pv-2", "node-a")},
		{name: "another driver", attachments: va("a", "other.example", "pv-1", "node-a")},
		{name: "a PV that is gone", attachments: va("a", DriverName, "pv-3", "node-a"), want: "a"},
		{name: "forbidden", code: http.StatusForbidden, fails: true},
		{name: "no list of volumes", volumes: `{"kind":"Status"}`, fails: true},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if c.code != 0 {
				w.WriteHeader(c.code)
			}
			switch {
			case r.Header.Get("Authorization") != "Bearer token":
				w.WriteHeader(http.StatusUnauthorized)
			case strings.HasSuffix(r.URL.Path, "/persistentvolumes") && c.volumes != "":
				_, _ = io.WriteString(w, c.volumes)
			case r.URL.Path == "/api/v1/persistentvolumes":
				_, _ = io.WriteString(w, volumes)
			case r.URL.Path == "/apis/storage.k8s.io/v1/volumeattachments":
				_, _ = io.WriteString(w, `{"kind":"VolumeAttachmentList","items":[`+c.attachments+`]}`)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		a := &InClusterVolumeAttachments{client: server.Client(), host: server.URL, token: "token"}
		got, err := a.OtherAttachment(context.Background(), "v1", "node-b")
		if got != c.want || (err != nil) != c.fails {
			t.Errorf("%s: %q, %v; want %q, an error: %v", c.name, got, err, c.want, c.fails)
		}
		server.Close()
	}
}

// Kubernetes replaces the token of the service account while the driver runs.
func TestKubernetesRequestsSendTheCurrentToken(t *testing.T) {
	var got []string
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = append(got, r.Header.Get("Authorization"))
		kind := "VolumeAttachmentList"
		if strings.HasSuffix(r.URL.Path, "/persistentvolumes") {
			kind = "PersistentVolumeList"
		}
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusConflict) // a patch follows
		}
		fmt.Fprintf(w, `{"kind":%q,"items":[],"metadata":{"uid":"u"}}`, kind)
	}))
	defer api.Close()
	path := filepath.Join(t.TempDir(), "token")
	a := &InClusterVolumeAttachments{client: http.DefaultClient, host: api.URL, token: "first", tokenFile: path}
	pvcs := &InClusterPVCMetadataResolver{client: http.DefaultClient, host: api.URL, token: "first", tokenFile: path}
	objects := &InClusterSwBlockVolumeRegistrar{client: http.DefaultClient, host: api.URL, token: "first", tokenFile: path, namespace: "ns"}
	for _, c := range []struct{ file, want string }{{"", "Bearer first"}, {"second\n", "Bearer second"}, {"third", "Bearer third"}} {
		if c.file != "" {
			if err := os.WriteFile(path, []byte(c.file), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		got = nil
		if _, err := a.OtherAttachment(context.Background(), "v1", "node-a"); err != nil {
			t.Fatal(err)
		}
		if _, err := pvcs.ResolvePVCUID(context.Background(), "claim", "ns"); err != nil {
			t.Fatal(err)
		}
		if err := objects.EnsureVolumeObject(context.Background(), VolumeSpec{VolumeID: "v1", PVCName: "claim"}); err != nil {
			t.Fatal(err)
		}
		if want := slices.Repeat([]string{c.want}, 5); !slices.Equal(got, want) {
			t.Errorf("token file %q: the API server got %q; want %q", c.file, got, want)
		}
	}
}
