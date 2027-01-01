package s3_bucket_trim

import (
	"context"
	"maps"
	"net"
	"path"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_lifecycle_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// testCluster is a master, a filer and an S3 server at one address. The filer
// has the directories of dirs, with the objects in them, and never answers a
// lookup of stuck. The S3 server cannot delete the object refused.
type testCluster struct {
	address string // host:port
	mu      sync.Mutex
	dirs    map[string]map[string]*filer_pb.Entry
	stuck   string
	refused string
}

type testMaster struct {
	master_pb.UnimplementedSeaweedServer
	*testCluster
}

type testFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	*testCluster
}

type testS3 struct {
	s3_lifecycle_pb.UnimplementedSeaweedS3LifecycleInternalServer
	*testCluster
}

func startCluster(t *testing.T, buckets ...string) *testCluster {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	c := &testCluster{address: lis.Addr().String(), dirs: map[string]map[string]*filer_pb.Entry{}}
	for _, bucket := range buckets {
		c.add("/buckets/"+bucket, &filer_pb.Entry{IsDirectory: true})
	}
	s := grpc.NewServer()
	master_pb.RegisterSeaweedServer(s, testMaster{testCluster: c})
	filer_pb.RegisterSeaweedFilerServer(s, testFiler{testCluster: c})
	s3_lifecycle_pb.RegisterSeaweedS3LifecycleInternalServer(s, testS3{testCluster: c})
	go s.Serve(lis)
	t.Cleanup(s.Stop)
	return c
}

func (c *testCluster) add(fullPath string, entry *filer_pb.Entry) {
	dir, name := path.Split(fullPath)
	if dir = path.Clean(dir); c.dirs[dir] == nil {
		c.dirs[dir] = map[string]*filer_pb.Entry{}
	}
	entry.Name = name
	if entry.Attributes == nil {
		entry.Attributes = &filer_pb.FuseAttributes{}
	}
	c.dirs[dir][name] = entry
}

func (c *testCluster) put(fullPath string, mib uint64, age time.Duration) {
	c.add(fullPath, &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{FileSize: mib << 20, Mtime: time.Now().Add(-age).Unix()}})
}

func (c *testCluster) expect(t *testing.T, dir string, want ...string) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if left := slices.Sorted(maps.Keys(c.dirs[dir])); !slices.Equal(left, want) {
		t.Errorf("%s has %v, want %v", dir, left, want)
	}
}

func (c *testCluster) context() *plugin_pb.ClusterContext {
	_, port, _ := net.SplitHostPort(c.address)
	address := "127.0.0.1:1." + port
	return &plugin_pb.ClusterContext{MasterGrpcAddresses: []string{address}, FilerAddresses: []string{address}}
}

func (m testMaster) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&master_pb.KeepConnectedResponse{VolumeLocation: &master_pb.VolumeLocation{Leader: m.context().MasterGrpcAddresses[0]}}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

func (m testMaster) ListClusterNodes(_ context.Context, req *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	resp := &master_pb.ListClusterNodesResponse{}
	if req.ClientType == cluster.S3Type && req.FilerGroup == "group" {
		resp.ClusterNodes = append(resp.ClusterNodes, &master_pb.ListClusterNodesResponse_ClusterNode{Address: m.address})
	}
	return resp, nil
}

func (f testFiler) GetFilerConfiguration(ctx context.Context, _ *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	if f.stuck == "configuration" {
		<-ctx.Done()
	}
	return &filer_pb.GetFilerConfigurationResponse{DirBuckets: "/buckets", FilerGroup: "group"}, nil
}

func (f testFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if f.stuck == req.Name {
		<-ctx.Done()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	entry := f.dirs[req.Directory][req.Name]
	if entry == nil {
		return nil, filer_pb.ErrNotFound
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
}

func (f testFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, name := range slices.Sorted(maps.Keys(f.dirs[req.Directory])) {
		if name <= req.StartFromFileName {
			continue
		}
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: f.dirs[req.Directory][name]}); err != nil {
			return err
		}
	}
	return nil
}

func (s testS3) LifecycleReady(context.Context, *s3_lifecycle_pb.LifecycleReadyRequest) (*s3_lifecycle_pb.LifecycleReadyResponse, error) {
	return &s3_lifecycle_pb.LifecycleReadyResponse{}, nil
}

func (s testS3) LifecycleDelete(_ context.Context, req *s3_lifecycle_pb.LifecycleDeleteRequest) (*s3_lifecycle_pb.LifecycleDeleteResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.ObjectPath == s.refused {
		return &s3_lifecycle_pb.LifecycleDeleteResponse{Outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_BLOCKED}, nil
	}
	dir, name := path.Split(path.Join("/buckets", req.Bucket, req.ObjectPath))
	delete(s.dirs[path.Clean(dir)], name)
	return &s3_lifecycle_pb.LifecycleDeleteResponse{Outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_DONE}, nil
}

type recorder struct {
	proposals  []*plugin_pb.JobProposal
	activities []string
	detected   *plugin_pb.DetectionComplete
	progress   []string
	completed  *plugin_pb.JobCompleted
}

func (r *recorder) SendProposals(p *plugin_pb.DetectionProposals) error {
	r.proposals = append(r.proposals, p.Proposals...)
	return nil
}
func (r *recorder) SendActivity(a *plugin_pb.ActivityEvent) error {
	r.activities = append(r.activities, a.Stage+": "+a.Message)
	return nil
}
func (r *recorder) SendComplete(c *plugin_pb.DetectionComplete) error {
	r.detected = c
	return nil
}
func (r *recorder) SendProgress(p *plugin_pb.JobProgressUpdate) error {
	r.progress = append(r.progress, p.Message)
	return nil
}
func (r *recorder) SendCompleted(c *plugin_pb.JobCompleted) error {
	r.completed = c
	return nil
}

func configOf(lines ...string) map[string]*plugin_pb.ConfigValue {
	return map[string]*plugin_pb.ConfigValue{trimsField: {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: strings.Join(lines, "\n")}}}
}

func testHandler() *Handler {
	return NewHandler(grpc.WithTransportCredentials(insecure.NewCredentials()))
}

func detect(t *testing.T, lines ...string) *recorder {
	t.Helper()
	r := &recorder{}
	if err := testHandler().Detect(t.Context(), &plugin_pb.RunDetectionRequest{JobType: jobType, AdminConfigValues: configOf(lines...)}, r); err != nil {
		t.Fatal(err)
	}
	return r
}

// execute runs the job of a bucket with these lines configured.
func execute(ctx context.Context, t *testing.T, c *testCluster, bucket string, lines ...string) *recorder {
	t.Helper()
	r := &recorder{}
	if err := testHandler().Execute(ctx, &plugin_pb.ExecuteJobRequest{
		Job: &plugin_pb.JobSpec{JobId: "1", JobType: jobType, Parameters: map[string]*plugin_pb.ConfigValue{
			bucketParam: {Kind: &plugin_pb.ConfigValue_StringValue{StringValue: bucket}},
		}},
		AdminConfigValues: configOf(lines...), ClusterContext: c.context(),
	}, r); err != nil {
		t.Fatal(err)
	}
	return r
}

func TestDetectProposesAJobPerBucket(t *testing.T) {
	r := detect(t,
		"# the caches",
		"  -name=main -keepNewestMB=1024 -apply\r",
		"",
		`-name=main -prefix="my dir/" -keepNewestMB=10 -minAge=0s`,
		"-name=cache -keepNewestMB=1 -apply",
	)
	want := []struct{ bucket, key, summary string }{
		{"cache", "s3_bucket_trim:cache", "Keep the newest objects of cache/: 1.00 MiB"},
		{"main", "s3_bucket_trim:main", "Keep the newest objects of main/my dir/: 10.00 MiB (simulation), main/: 1.00 GiB"},
	}
	if len(r.proposals) != len(want) || len(r.activities) != 0 || !r.detected.Success || r.detected.TotalProposals != 2 || r.detected.ErrorMessage != "" {
		t.Fatalf("proposals %v, activities %q, detection %v", r.proposals, r.activities, r.detected)
	}
	for i, w := range want {
		if p := r.proposals[i]; p.Parameters[bucketParam].GetStringValue() != w.bucket || p.DedupeKey != w.key || p.Summary != w.summary {
			t.Errorf("proposal %v, want %v", p, w)
		}
	}
}

// The configuration is for all filer groups, and a detection is for one of them.
func TestDetectLeavesBucketsOfOtherFilerGroups(t *testing.T) {
	c := startCluster(t, "here")
	clusterContext := c.context()
	clusterContext.FilerGroup = "g1"
	for name, tc := range map[string]struct {
		context *plugin_pb.ClusterContext
		want    []string
	}{
		"of a group":             {clusterContext, []string{"s3_bucket_trim:here"}},
		"the filer is not known": {nil, []string{"s3_bucket_trim:elsewhere", "s3_bucket_trim:here"}},
	} {
		r := &recorder{}
		request := &plugin_pb.RunDetectionRequest{JobType: jobType, ClusterContext: tc.context,
			AdminConfigValues: configOf("-name=here -keepNewestMB=1", "-name=elsewhere -keepNewestMB=1")}
		if err := testHandler().Detect(t.Context(), request, r); err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, proposal := range r.proposals {
			got = append(got, proposal.DedupeKey)
		}
		if !slices.Equal(got, tc.want) || !r.detected.Success || int(r.detected.TotalProposals) != len(tc.want) {
			t.Errorf("%s: proposed %v, want %v: %v", name, got, tc.want, r.detected)
		}
	}
}

func TestDetectReportsTheLinesItCannotRun(t *testing.T) {
	r := detect(t,
		"-name=cache -keepNewestMB=100 -apply",
		"-name=main -keepNewestMB=10 GB -prefix=tmp/ -apply",
		`-name=main -keepNewestMB=10 -apply -prefix="`,
		`-name=main -keepNewestMB=10 -apply -prefix=\`,
		"-name=twice -keepNewestMB=100 -apply",
		"-name=twice -keepNewestMB=200 -apply",
		"-name=twice -prefix=tmp/ -keepNewestMB=100 -apply",
	)
	var summaries []string
	for _, p := range r.proposals {
		summaries = append(summaries, p.Summary)
	}
	if want := []string{"Keep the newest objects of cache/: 100.00 MiB"}; !slices.Equal(summaries, want) {
		t.Errorf("proposals %q, want %q", summaries, want)
	}
	want := []string{
		`config: -name=main -keepNewestMB=10 GB -prefix=tmp/ -apply: unexpected argument "GB"`,
		`config: -name=main -keepNewestMB=10 -apply -prefix=": it ends inside quotes, or with a backslash`,
		`config: -name=main -keepNewestMB=10 -apply -prefix=\: it ends inside quotes, or with a backslash`,
		"config: -name=twice -keepNewestMB=100 -apply: there is more than one line for twice/",
		"config: -name=twice -keepNewestMB=200 -apply: there is more than one line for twice/",
		"config: bucket twice is not trimmed until the lines above are right",
	}
	if !slices.Equal(r.activities, want) {
		t.Errorf("activities %q, want %q", r.activities, want)
	}
	if d := r.detected; !d.Success || d.TotalProposals != 1 || strings.Count(d.ErrorMessage, "; ") != 5 {
		t.Errorf("detection %v", d)
	}
}

func TestDetectWithoutAUsableLine(t *testing.T) {
	if testHandler().Descriptor().AdminRuntimeDefaults.Enabled {
		t.Error("on by default")
	}
	for _, tc := range []struct {
		lines   []string
		success bool
	}{
		{nil, true},
		{[]string{"", "# -name=cache -keepNewestMB=1"}, true},
		{[]string{"-name=cache"}, false},
	} {
		r := detect(t, tc.lines...)
		if len(r.proposals) != 0 || len(r.activities) != 1 || r.detected.Success != tc.success {
			t.Errorf("%q: proposals %v, activities %v, detection %v", tc.lines, r.proposals, r.activities, r.detected)
		}
	}
}

func TestExecuteKeepsTheNewest(t *testing.T) {
	c := startCluster(t, "cache")
	c.add("/buckets/cache/tmp", &filer_pb.Entry{IsDirectory: true})
	c.put("/buckets/cache/outside", 50, 100*time.Hour)
	c.put("/buckets/cache/tmp/a", 10, 50*time.Hour)
	c.put("/buckets/cache/tmp/b", 10, 40*time.Hour)
	c.put("/buckets/cache/tmp/c", 10, time.Hour)
	line := "-name=cache -prefix=tmp/ -keepNewestMB=20"

	r := execute(t.Context(), t, c, "cache", "-name=main -keepNewestMB=1", line)
	c.expect(t, "/buckets/cache/tmp", "a", "b", "c")
	if got := r.completed; !got.Success || got.JobId != "1" || got.JobType != jobType ||
		!strings.HasPrefix(got.Result.Summary, "cache/tmp/ has 3 objects of 30.00 MiB, 20.00 MiB may stay; would delete 1 objects of 10.00 MiB, last modified until ") {
		t.Errorf("without -apply: completed %v", got)
	}
	if len(r.progress) == 0 || r.progress[0] != "cache/tmp/: listing" {
		t.Errorf("progress %q", r.progress)
	}

	line += " -apply"
	if r = execute(t.Context(), t, c, "cache", line); !r.completed.Success || !strings.Contains(r.completed.Result.Summary, "; deleted 1 objects of 10.00 MiB, ") {
		t.Errorf("completed %v", r.completed)
	}
	c.expect(t, "/buckets/cache/tmp", "b", "c")
	c.expect(t, "/buckets/cache", "outside", "tmp")

	if r = execute(t.Context(), t, c, "cache", line); !r.completed.Success || r.completed.Result.Summary != "cache/tmp/ has 2 objects of 20.00 MiB, 20.00 MiB may stay" {
		t.Errorf("again: completed %v", r.completed)
	}
	c.expect(t, "/buckets/cache/tmp", "b", "c")
}

func TestExecuteTrimsADirectoryBeforeItsBucket(t *testing.T) {
	lines := []string{"-name=main -keepNewestMB=30 -apply", "-name=main -prefix=tmp/ -keepNewestMB=10 -apply", "-name=main -prefix=logs/ -keepNewestMB=10 -apply"}
	for _, refused := range []string{"", "logs/a"} {
		c := startCluster(t, "main")
		c.refused = refused
		c.put("/buckets/main/old", 10, 90*time.Hour)
		for _, dir := range []string{"/buckets/main/logs", "/buckets/main/tmp"} {
			c.add(dir, &filer_pb.Entry{IsDirectory: true})
			c.put(dir+"/a", 10, 50*time.Hour)
			c.put(dir+"/b", 10, 40*time.Hour)
		}
		r := execute(t.Context(), t, c, "main", lines...)
		c.expect(t, "/buckets/main", "logs", "old", "tmp")
		c.expect(t, "/buckets/main/tmp", "b")
		got := r.completed
		if refused == "" {
			c.expect(t, "/buckets/main/logs", "b")
			if !got.Success || !strings.HasSuffix(got.Result.Summary, "; main/ has 3 objects of 30.00 MiB, 30.00 MiB may stay") {
				t.Errorf("completed %v", got)
			}
		} else if got.Success || !strings.HasPrefix(got.ErrorMessage, "main/logs/: ") || !strings.HasSuffix(got.Result.Summary, "; main/ skipped, since a trim below it failed") {
			t.Errorf("after a failure: completed %v", got)
		}
	}
}

func TestExecuteLeavesABucketWithARejectedLine(t *testing.T) {
	directory := "-name=main -prefix=tmp/ -keepNewestMB=10 -apply"
	for _, tc := range []struct {
		lines []string
		runs  bool
	}{
		{[]string{directory}, true},
		{[]string{directory, directory}, false},
		{[]string{"-name=main -prefix=tmp/ -keepNewest=10 -apply"}, false},
		{[]string{"-name=main -keepNewestMB=10 MB -prefix=tmp/ -apply"}, false},
		{[]string{`-name=main -keepNewestMB=10 -apply -prefix="tmp/`}, false},
		{[]string{"-prefix=tmp/ -keepNewest=10 -name=main -apply"}, false},
		{[]string{`-name=main" -prefix=tmp -keepNewestMB=10 -apply`}, false},
		{[]string{`-name="main -prefix=tmp" -keepNewestMB=10 -apply`}, false},
		{[]string{"-name=main-prefix=tmp -keepNewestMB=10 -apply"}, false},
		{[]string{directory, "-name=cache -keepNewest=10"}, true},
	} {
		c := startCluster(t, "main")
		c.add("/buckets/main/tmp", &filer_pb.Entry{IsDirectory: true})
		c.put("/buckets/main/old", 10, 90*time.Hour)
		c.put("/buckets/main/tmp/a", 10, 50*time.Hour)
		c.put("/buckets/main/tmp/b", 10, 40*time.Hour)
		r := execute(t.Context(), t, c, "main", append(tc.lines, "-name=main -keepNewestMB=20 -apply")...)
		c.expect(t, "/buckets/main", "old", "tmp")
		left := []string{"a", "b"}
		if tc.runs {
			left = left[1:]
		}
		c.expect(t, "/buckets/main/tmp", left...)
		if t.Failed() {
			t.Fatalf("with %q configured: %v", tc.lines, r.completed)
		}
	}
}

func TestExecuteGoesByTheCurrentConfiguration(t *testing.T) {
	c := startCluster(t, "cache")
	c.put("/buckets/cache/a", 10, 50*time.Hour)
	for _, tc := range []struct {
		lines []string
		want  string
	}{
		{nil, `no trim can run for bucket "cache"`},
		{[]string{"-name=main -keepNewestMB=1 -apply"}, `no trim can run for bucket "cache"`},
		{[]string{"-name=cache -keepNewestMB=1 -apply", "-name=cache -keepNewestMB=10 -apply"}, `no trim can run for bucket "cache"`},
		{[]string{"-name=cache -keepNewestMB=10 -apply"}, "10.00 MiB may stay"},
	} {
		if r := execute(t.Context(), t, c, "cache", tc.lines...); !r.completed.Success || !strings.Contains(r.completed.Result.Summary, tc.want) {
			t.Errorf("with %q configured: %v", tc.lines, r.completed)
		}
	}
	c.expect(t, "/buckets/cache", "a")
}

func TestExecuteFailsForABucketItCannotTrim(t *testing.T) {
	c := startCluster(t)
	c.add("/buckets/versioned", &filer_pb.Entry{IsDirectory: true, Extended: map[string][]byte{s3_constants.ExtVersioningKey: []byte(s3_constants.VersioningEnabled)}})
	c.put("/buckets/versioned/a", 10, 50*time.Hour)
	for bucket, want := range map[string]string{"versioned": "versioning Enabled", "missing": "lookup bucket missing"} {
		if r := execute(t.Context(), t, c, bucket, "-name="+bucket+" -keepNewestMB=1 -apply"); r.completed.Success || !strings.Contains(r.completed.ErrorMessage, want) {
			t.Errorf("completed %v", r.completed)
		}
	}
	c.expect(t, "/buckets/versioned", "a")
}

func TestExecuteEndsWithItsContext(t *testing.T) {
	for _, stuck := range []string{"configuration", "cache", filer.REMOTE_STORAGE_MOUNT_FILE} {
		c := startCluster(t, "cache")
		c.stuck = stuck
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		done := make(chan *recorder, 1)
		go func() { done <- execute(ctx, t, c, "cache", "-name=cache -keepNewestMB=1 -apply") }()
		select {
		case r := <-done:
			if r.completed.Success {
				t.Errorf("%s: completed %v", stuck, r.completed)
			}
		case <-time.After(10 * time.Second):
			t.Errorf("%s: a filer that does not answer holds the job", stuck)
		}
		cancel()
	}
}
