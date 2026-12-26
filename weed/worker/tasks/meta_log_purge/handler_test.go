package meta_log_purge

import (
	"context"
	"fmt"
	"net"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	pluginworkers "github.com/seaweedfs/seaweedfs/test/plugin_workers"
	"github.com/seaweedfs/seaweedfs/weed/admin/plugin"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	pluginworker "github.com/seaweedfs/seaweedfs/weed/plugin/worker"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/scheduler"
	"github.com/seaweedfs/seaweedfs/weed/shell"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type fakeFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu        sync.Mutex
	signature int32
	dirs      map[string]map[string]*filer_pb.Entry
	address   string
	// afterLookup runs once, after the next entry read and before its reply.
	afterLookup func()
	// failList fails every listing.
	failList bool
}

func newFakeFiler(t *testing.T) *fakeFiler {
	t.Helper()
	f := &fakeFiler{signature: 1, dirs: map[string]map[string]*filer_pb.Entry{}}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(s, f)
	go s.Serve(lis)
	t.Cleanup(s.Stop)
	host, port, _ := net.SplitHostPort(lis.Addr().String())
	f.address = fmt.Sprintf("%s:1.%s", host, port)
	return f
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

func (f *fakeFiler) put(dir, name string, mtime time.Time, content string) {
	f.putEntry(dir, &filer_pb.Entry{Name: name, Content: []byte(content), Attributes: &filer_pb.FuseAttributes{Mtime: mtime.Unix()}})
}

func (f *fakeFiler) putEntry(dir string, entry *filer_pb.Entry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dirs[dir] == nil {
		f.dirs[dir] = map[string]*filer_pb.Entry{}
	}
	f.dirs[dir][entry.Name] = entry
}

func (f *fakeFiler) logDay(name string) {
	f.putEntry(filer.SystemLogDir, &filer_pb.Entry{Name: name, IsDirectory: true})
}

func (f *fakeFiler) logDays() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var names []string
	for name := range f.dirs[filer.SystemLogDir] {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (f *fakeFiler) adminClient() *pluginworker.AdminFilerClient {
	return &pluginworker.AdminFilerClient{Address: pb.ServerAddress(f.address), GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials())}
}

func (f *fakeFiler) withClient(t *testing.T, fn func(filer_pb.SeaweedFilerClient)) {
	t.Helper()
	if err := f.adminClient().WithFilerClient(false, func(c filer_pb.SeaweedFilerClient) error {
		fn(c)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func (f *fakeFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{Signature: f.signature, DirBuckets: "/buckets"}, nil
}

func (f *fakeFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	entry := f.dirs[req.Directory][req.Name]
	if entry != nil {
		entry = proto.Clone(entry).(*filer_pb.Entry)
	}
	after := f.afterLookup
	f.afterLookup = nil
	f.mu.Unlock()
	if after != nil {
		after()
	}
	if entry == nil {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
}

func (f *fakeFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	if f.failList {
		return status.Error(codes.Unavailable, "store unavailable")
	}
	dir := strings.TrimSuffix(req.Directory, "/")
	f.mu.Lock()
	var names []string
	for name := range f.dirs[dir] {
		if strings.HasPrefix(name, req.Prefix) && name > req.StartFromFileName {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	var page []*filer_pb.Entry
	for _, name := range names {
		if uint32(len(page)) >= req.Limit {
			break
		}
		page = append(page, proto.Clone(f.dirs[dir][name]).(*filer_pb.Entry))
	}
	f.mu.Unlock()
	for _, entry := range page {
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: entry}); err != nil {
			return err
		}
	}
	return nil
}

func (f *fakeFiler) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.dirs[req.Directory], req.Name)
	return &filer_pb.DeleteEntryResponse{}, nil
}

type detectRecorder struct {
	proposals []*plugin_pb.JobProposal
	complete  *plugin_pb.DetectionComplete
}

func (r *detectRecorder) SendProposals(p *plugin_pb.DetectionProposals) error {
	r.proposals = append(r.proposals, p.Proposals...)
	return nil
}
func (r *detectRecorder) SendComplete(c *plugin_pb.DetectionComplete) error {
	r.complete = c
	return nil
}
func (r *detectRecorder) SendActivity(*plugin_pb.ActivityEvent) error { return nil }

const lifecycle30Days = `<LifecycleConfiguration><Rule><ID>r</ID><Status>Enabled</Status><Filter><Prefix></Prefix></Filter><Expiration><Days>30</Days></Expiration></Rule></LifecycleConfiguration>`

func dayName(t time.Time) string { return t.UTC().Format(logDayLayout) }

func TestPurgeKeepsLongestLifecycleRule(t *testing.T) {
	f := newFakeFiler(t)
	runNow := time.Now().UTC()
	for _, back := range []int{40, 33, 32, 31, 30, 10, 0} {
		f.logDay(dayName(runNow.Add(-time.Duration(back) * day)))
	}
	f.putEntry("/buckets", &filer_pb.Entry{Name: "b", IsDirectory: true, Extended: map[string][]byte{
		scheduler.BucketLifecycleConfigurationXMLKey: []byte(lifecycle30Days),
	}})

	result, err := purge(context.Background(), f.adminClient(), 7*day, runNow)
	if err != nil {
		t.Fatal(err)
	}
	if result.reason != "S3 lifecycle rules" {
		t.Fatalf("reason = %q", result.reason)
	}
	want := []string{dayName(runNow.Add(-32 * day)), dayName(runNow.Add(-33 * day)), dayName(runNow.Add(-40 * day))}
	sort.Strings(result.purged)
	sort.Strings(want)
	if fmt.Sprint(result.purged) != fmt.Sprint(want) {
		t.Fatalf("purged %v, want %v; left %v", result.purged, want, f.logDays())
	}
}

func TestPurgeStopsOnUnreadableLifecyclePolicy(t *testing.T) {
	f := newFakeFiler(t)
	runNow := time.Now().UTC()
	f.logDay(dayName(runNow.Add(-20 * day)))
	f.putEntry("/buckets", &filer_pb.Entry{Name: "broken", IsDirectory: true, Extended: map[string][]byte{
		scheduler.BucketLifecycleConfigurationXMLKey: []byte("<LifecycleConfiguration><Rule>"),
	}})
	_, err := purge(context.Background(), f.adminClient(), 7*day, runNow)
	if err == nil || !strings.Contains(err.Error(), "broken") {
		t.Fatalf("purge error = %v, want one naming the bucket", err)
	}
	if days := f.logDays(); len(days) != 1 {
		t.Fatalf("log days = %v", days)
	}
}

func TestPurgeKeepsLogForHugeLifecycleTTL(t *testing.T) {
	f := newFakeFiler(t)
	runNow := time.Now().UTC()
	f.logDay(dayName(runNow.Add(-20 * day)))
	huge := strings.Replace(lifecycle30Days, "<Days>30</Days>", "<Days>106751</Days>", 1)
	f.putEntry("/buckets", &filer_pb.Entry{Name: "huge", IsDirectory: true, Extended: map[string][]byte{scheduler.BucketLifecycleConfigurationXMLKey: []byte(huge)}})
	f.putEntry("/buckets", &filer_pb.Entry{Name: "month", IsDirectory: true, Extended: map[string][]byte{scheduler.BucketLifecycleConfigurationXMLKey: []byte(lifecycle30Days)}})
	result, err := purge(context.Background(), f.adminClient(), 7*day, runNow)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.purged) != 0 || result.reason != "S3 lifecycle rules" {
		t.Fatalf("purged %v (%s), want nothing", result.purged, result.reason)
	}
}

func TestPurgeIgnoresDisabledLifecycleRule(t *testing.T) {
	f := newFakeFiler(t)
	runNow := time.Now().UTC()
	old := dayName(runNow.Add(-20 * day))
	f.logDay(old)
	disabled := strings.Replace(lifecycle30Days, "<Status>Enabled</Status>", "<Status>Disabled</Status>", 1)
	f.putEntry("/buckets", &filer_pb.Entry{Name: "b", IsDirectory: true, Extended: map[string][]byte{scheduler.BucketLifecycleConfigurationXMLKey: []byte(disabled)}})
	result, err := purge(context.Background(), f.adminClient(), 7*day, runNow)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(result.purged) != fmt.Sprint([]string{old}) || result.reason != "min_retention_days" {
		t.Fatalf("purged %v (%s), want %s", result.purged, result.reason, old)
	}
}

func TestPurgeStopsOnUnreadableCursor(t *testing.T) {
	f := newFakeFiler(t)
	runNow := time.Now().UTC()
	old := dayName(runNow.Add(-60 * day))
	f.logDay(old)
	f.put(cursorDirs[1], "shard-00.json", runNow, `{"version":1,"ts_ns":`)
	if _, err := purge(context.Background(), f.adminClient(), 7*day, runNow); err == nil {
		t.Fatal("purged with an unreadable cursor")
	}
	if days := f.logDays(); len(days) != 1 {
		t.Fatalf("log days = %v", days)
	}
}

func TestDetectProposesPerStore(t *testing.T) {
	runNow := time.Now().UTC()
	a, b, c := newFakeFiler(t), newFakeFiler(t), newFakeFiler(t)
	b.signature = 2
	c.signature = 2
	for _, f := range []*fakeFiler{a, b, c} {
		f.logDay(dayName(runNow.Add(-20 * day)))
	}
	fresh := newFakeFiler(t)
	fresh.signature = 3
	fresh.logDay(dayName(runNow))

	sender := &detectRecorder{}
	h := NewHandler(grpc.WithTransportCredentials(insecure.NewCredentials()))
	err := h.Detect(context.Background(), &plugin_pb.RunDetectionRequest{
		JobType:        jobType,
		ClusterContext: &plugin_pb.ClusterContext{FilerAddresses: []string{a.address, b.address, c.address, fresh.address}},
	}, sender)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, p := range sender.proposals {
		got = append(got, p.Parameters[filerAddressParam].GetStringValue())
	}
	if want := []string{a.address, b.address}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("proposals for %v, want %v", got, want)
	}
}

// The admin dispatches the job of a store whose log days list when another
// store's do not, and records the failure either way. With no job to
// dispatch, the detection fails.
func TestDetectPassesOverAStoreItCannotList(t *testing.T) {
	good, bad := newFakeFiler(t), newFakeFiler(t)
	bad.signature = 2
	bad.failList = true
	good.logDay(dayName(time.Now().UTC().Add(-20 * day)))
	h := NewHandler(grpc.WithTransportCredentials(insecure.NewCredentials()))
	admin := pluginworkers.NewHarness(t, pluginworkers.HarnessConfig{Handlers: []pluginworker.JobHandler{h}}).Plugin()
	detect := func(addresses ...string) ([]*plugin_pb.JobProposal, error) {
		return admin.RunDetection(context.Background(), jobType, &plugin_pb.ClusterContext{FilerAddresses: addresses}, 0)
	}

	t.Run("beside a readable store", func(t *testing.T) {
		proposals, err := detect(bad.address, good.address)
		if err != nil {
			t.Fatalf("the admin drops the readable store's job: %v", err)
		}
		if len(proposals) != 1 || proposals[0].Parameters[filerAddressParam].GetStringValue() != good.address {
			t.Fatalf("proposals %v, want one for %s", proposals, good.address)
		}
		if !slices.ContainsFunc(admin.ListActivities(jobType, 0), func(a plugin.JobActivity) bool {
			return a.Stage == "scan_error" && strings.Contains(a.Message, "store unavailable")
		}) {
			t.Fatal("the failed listing is not among the admin's activities")
		}
	})
	t.Run("alone", func(t *testing.T) {
		if proposals, err := detect(bad.address); err == nil || !strings.Contains(err.Error(), "store unavailable") || len(proposals) != 0 {
			t.Fatalf("detection on the unreadable store alone proposed %v and answered %v", proposals, err)
		}
	})
}

func TestShellLogPurgeKeepsLifecycleHorizon(t *testing.T) {
	f := newFakeFiler(t)
	runNow := time.Now().UTC()
	f.putEntry("/buckets", &filer_pb.Entry{Name: "b", IsDirectory: true, Extended: map[string][]byte{
		scheduler.BucketLifecycleConfigurationXMLKey: []byte(lifecycle30Days),
	}})
	keep, reason, err := shell.LogPurgeKeepFrom(context.Background(), f.adminClient(), f.adminClient(), runNow)
	if err != nil {
		t.Fatal(err)
	}
	if want := runNow.Add(-31 * day); keep.After(want) || reason != "S3 lifecycle rules" {
		t.Fatalf("keep from %v (%s), want at or before %v", keep, reason, want)
	}
}
