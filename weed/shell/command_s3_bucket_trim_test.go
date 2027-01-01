package shell

import (
	"bytes"
	"context"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_lifecycle_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

var trimNow = time.Unix(1_800_000_000, 0)

// trimBucket is a bucket on a filer, and the S3 server that deletes from it.
type trimBucket struct {
	filer_pb.SeaweedFilerClient
	dirs         map[string]map[string]*filer_pb.Entry
	beforeDelete func(key string)
	refuse       string // the key of an object that can not be deleted
}

func newTrimBucket() *trimBucket {
	return &trimBucket{dirs: map[string]map[string]*filer_pb.Entry{}}
}

func (b *trimBucket) add(dir string, entry *filer_pb.Entry) {
	if b.dirs[dir] == nil {
		b.dirs[dir] = map[string]*filer_pb.Entry{}
	}
	b.dirs[dir][entry.Name] = entry
}

func (b *trimBucket) put(key string, size uint64, age time.Duration) {
	for dir := path.Dir(key); dir != "."; dir = path.Dir(dir) {
		if parent := path.Join("/buckets/b", path.Dir(dir)); b.dirs[parent][path.Base(dir)] == nil {
			b.add(parent, &filer_pb.Entry{Name: path.Base(dir), IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}})
		}
	}
	b.add(path.Join("/buckets/b", path.Dir(key)), &filer_pb.Entry{Name: path.Base(key), Attributes: &filer_pb.FuseAttributes{
		FileSize: size, Mtime: trimNow.Add(-age).Unix(),
	}})
}

func (b *trimBucket) ListEntries(_ context.Context, req *filer_pb.ListEntriesRequest, _ ...grpc.CallOption) (filer_pb.SeaweedFiler_ListEntriesClient, error) {
	stream := &stubListStream{}
	for name, entry := range b.dirs[req.Directory] {
		if name > req.StartFromFileName {
			stream.entries = append(stream.entries, entry)
		}
	}
	slices.SortFunc(stream.entries, func(x, y *filer_pb.Entry) int { return strings.Compare(x.Name, y.Name) })
	return stream, nil
}

func (b *trimBucket) LifecycleDelete(ctx context.Context, req *s3_lifecycle_pb.LifecycleDeleteRequest) (*s3_lifecycle_pb.LifecycleDeleteResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.beforeDelete != nil {
		b.beforeDelete(req.ObjectPath)
	}
	dir, name := path.Split(path.Join("/buckets/b", req.ObjectPath))
	entries := b.dirs[path.Clean(dir)]
	switch {
	case req.ObjectPath == b.refuse:
		return &s3_lifecycle_pb.LifecycleDeleteResponse{Outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_RETRY_LATER}, nil
	case entries[name] == nil:
		return &s3_lifecycle_pb.LifecycleDeleteResponse{Outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED, Reason: "NOT_FOUND"}, nil
	case entries[name].Attributes.Mtime != req.ExpectedIdentity.MtimeNs/int64(time.Second):
		return &s3_lifecycle_pb.LifecycleDeleteResponse{Outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_NOOP_RESOLVED, Reason: "STALE_IDENTITY"}, nil
	}
	delete(entries, name)
	return &s3_lifecycle_pb.LifecycleDeleteResponse{Outcome: s3_lifecycle_pb.LifecycleDeleteOutcome_DONE}, nil
}

// plan lists the bucket, and the returned func deletes by that plan.
func (b *trimBucket) plan(t *testing.T, keep int64, minAge time.Duration, prefix string) (trimPlan, func() (trimResult, error)) {
	t.Helper()
	trim := &bucketTrim{filerClient: b, bucketsPath: "/buckets", bucket: "b", prefix: prefix, counted: prefix, keep: keep, tooNew: trimNow.Add(-minAge).Unix() / 60}
	plan, err := trim.plan(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return plan, func() (trimResult, error) {
		return trim.trim(context.Background(), plan, trim.remover(context.Background(), b, nil))
	}
}

func (b *trimBucket) trim(t *testing.T, keep int64, minAge time.Duration, prefix string) (trimPlan, trimResult, error) {
	t.Helper()
	plan, trim := b.plan(t, keep, minAge, prefix)
	result, err := trim()
	return plan, result, err
}

// expect checks which files are left, and that nothing failed.
func (b *trimBucket) expect(t *testing.T, err error, want ...string) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	var left []string
	for dir, entries := range b.dirs {
		for name, entry := range entries {
			if !entry.IsDirectory {
				left = append(left, strings.TrimPrefix(path.Join(dir, name), "/buckets/b/"))
			}
		}
	}
	slices.Sort(left)
	if !slices.Equal(left, want) {
		t.Fatalf("left %v, want %v", left, want)
	}
}

func TestBucketTrimDeletesTheOldest(t *testing.T) {
	b := newTrimBucket()
	b.put("a", 30, time.Hour)
	b.put("b/c/old", 10, 72*time.Hour)
	b.put("b/new", 30, 2*time.Hour)
	b.put("m", 10, 48*time.Hour)
	b.put("z", 10, 71*time.Hour)

	_, result, err := b.trim(t, 75, 0, "")
	b.expect(t, err, "a", "b/new", "m")
	if result.objects != 2 || result.bytes != 20 || !result.until.Equal(trimNow.Add(-71*time.Hour)) {
		t.Fatalf("unexpected result %+v", result)
	}

	_, result, err = b.trim(t, 75, 0, "")
	b.expect(t, err, "a", "b/new", "m")
	if result.objects != 0 {
		t.Fatalf("a second run deletes again: %+v", result)
	}
}

func TestBucketTrimTakesWhatItNeedsFromOneMinute(t *testing.T) {
	b := newTrimBucket()
	for _, key := range []string{"a", "b", "c", "d", "e"} {
		b.put(key, 19, 48*time.Hour)
	}
	b.put("z-older", 5, 49*time.Hour)
	_, _, err := b.trim(t, 80, 0, "")
	b.expect(t, err, "a", "b", "c", "d")
}

func TestBucketTrimLeavesNothingOlderThanWhatItDeletes(t *testing.T) {
	b := newTrimBucket()
	b.put("a-big", 1000, 48*time.Hour)
	b.put("b-older", 10, 49*time.Hour)
	b.put("c-new", 10, time.Hour)
	_, _, err := b.trim(t, 1000, 0, "")
	b.expect(t, err, "c-new")
}

func TestBucketTrimKeepsNewObjectsAndOtherPrefixes(t *testing.T) {
	b := newTrimBucket()
	b.put("keep/oldest", 1000, 100*time.Hour)
	b.put("tmp/new", 40, time.Hour)
	b.put("tmp/old", 10, 50*time.Hour)
	b.put("tmp2", 1000, 90*time.Hour)

	plan, _, err := b.trim(t, 20, 24*time.Hour, "tmp/")
	b.expect(t, err, "keep/oldest", "tmp/new", "tmp2")
	if plan.total != 50 || plan.mayGo != 10 {
		t.Fatalf("unexpected plan %+v", plan)
	}
}

func TestBucketTrimAgeGoesByWholeMinutes(t *testing.T) {
	b := newTrimBucket()
	b.put("in-that-minute", 10, 24*time.Hour-30*time.Second)
	b.put("just-as-old", 10, 24*time.Hour)
	b.put("older", 10, 24*time.Hour+time.Second)
	_, _, err := b.trim(t, 1, 24*time.Hour, "")
	b.expect(t, err, "in-that-minute", "just-as-old")
}

func TestBucketTrimGoesByWhenAnObjectCame(t *testing.T) {
	b := newTrimBucket()
	b.put("old", 10, 50*time.Hour)
	b.put("copied-with-its-time", 10, 9000*time.Hour)
	b.dirs["/buckets/b"]["copied-with-its-time"].Attributes.Crtime = trimNow.Add(-time.Hour).Unix()
	b.put("written-again", 10, 2*time.Hour)
	b.dirs["/buckets/b"]["written-again"].Attributes.Crtime = trimNow.Add(-9000 * time.Hour).Unix()
	b.put("copied-then-a-directory/a", 10, 2*time.Hour)
	b.add("/buckets/b", &filer_pb.Entry{Name: "copied-then-a-directory", IsDirectory: true, Extended: map[string][]byte{s3_constants.SeaweedFSPrefixObject: []byte("true")},
		Attributes: &filer_pb.FuseAttributes{FileSize: 10, Mtime: trimNow.Add(-9000 * time.Hour).Unix(), Crtime: trimNow.Add(-time.Hour).Unix()}})
	plan, result, err := b.trim(t, 40, 0, "")
	b.expect(t, err, "copied-then-a-directory/a", "copied-with-its-time", "written-again")
	if plan.total != 50 || b.dirs["/buckets/b"]["copied-then-a-directory"] == nil {
		t.Fatalf("unexpected plan %+v, left %v", plan, b.dirs["/buckets/b"])
	}
	if !result.until.Equal(trimNow.Add(-50 * time.Hour)) {
		t.Fatalf("unexpected result %+v", result)
	}
}

func TestBucketTrimLeavesWhatWasWrittenAgain(t *testing.T) {
	b := newTrimBucket()
	b.put("a", 10, 72*time.Hour)
	b.put("b", 10, 71*time.Hour)
	b.put("c", 80, 70*time.Hour)
	b.beforeDelete = func(key string) {
		if key == "a" {
			b.put("a", 10, 0)
		}
	}
	_, result, err := b.trim(t, 85, 0, "")
	b.expect(t, err, "a", "c")
	if result.objects != 1 || result.bytes != 10 {
		t.Fatalf("counted an object that is still there: %+v", result)
	}
}

func tenObjectsOfOneMinute() *trimBucket {
	b := newTrimBucket()
	for _, key := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"} {
		b.put(key, 10, 48*time.Hour)
	}
	return b
}

func TestBucketTrimTwiceAtTheSameTime(t *testing.T) {
	// one run after the other, both planned before
	b := tenObjectsOfOneMinute()
	_, first := b.plan(t, 70, 0, "")
	_, second := b.plan(t, 70, 0, "")
	_, err := first()
	b.expect(t, err, "a", "b", "c", "d", "e", "f", "g")
	_, err = second()
	b.expect(t, err, "a", "b", "c", "d", "e", "f", "g")

	// the second one while the first one is halfway
	for _, planBefore := range []bool{true, false} {
		b = tenObjectsOfOneMinute()
		_, first = b.plan(t, 70, 0, "")
		_, second = b.plan(t, 70, 0, "")
		b.beforeDelete = func(key string) {
			if key == "i" {
				b.beforeDelete = nil
				if !planBefore {
					_, second = b.plan(t, 70, 0, "")
				}
				if _, err := second(); err != nil {
					t.Error(err)
				}
			}
		}
		_, err = first()
		b.expect(t, err, "a", "b", "c", "d", "e", "f", "g")
	}
}

func TestBucketTrimWhileObjectsAreDeleted(t *testing.T) {
	for _, tc := range []struct {
		gone, left []string
	}{
		{[]string{"h", "i"}, []string{"a", "b", "c", "d", "e", "f", "g"}}, // these would go anyway
		{[]string{"a"}, []string{"b", "c", "d", "e", "f", "g", "h"}},      // leaves room for another one
		{[]string{"a", "b", "c", "d"}, []string{"e", "f", "g", "h", "i", "j"}},
	} {
		b := tenObjectsOfOneMinute()
		_, trim := b.plan(t, 70, 0, "")
		for _, key := range tc.gone {
			delete(b.dirs["/buckets/b"], key)
		}
		_, err := trim()
		b.expect(t, err, tc.left...)
	}
}

func TestBucketTrimKeepsAllThatFits(t *testing.T) {
	b := newTrimBucket()
	b.put("a", 40, 72*time.Hour)
	b.add("/buckets/b", &filer_pb.Entry{Name: "without-time", Attributes: &filer_pb.FuseAttributes{FileSize: 30}})
	_, result, err := b.trim(t, 70, 0, "")
	b.expect(t, err, "a", "without-time")
	if result.objects != 0 {
		t.Fatalf("unexpected result %+v", result)
	}
}

func TestBucketTrimGoesOnAfterAFailedDelete(t *testing.T) {
	b := newTrimBucket()
	b.put("a", 10, 72*time.Hour)
	b.put("b", 10, 71*time.Hour)
	b.put("c", 10, 70*time.Hour)
	b.refuse = "a"
	_, result, err := b.trim(t, 10, 0, "")
	if err == nil || !strings.Contains(err.Error(), "1 objects could not be deleted") {
		t.Fatalf("got %v", err)
	}
	b.expect(t, nil, "a", "c")
	if result.objects != 1 {
		t.Fatalf("unexpected result %+v", result)
	}
}

func TestBucketTrimSkipsFolderObjectsAndUploads(t *testing.T) {
	b := newTrimBucket()
	b.add("/buckets/b", &filer_pb.Entry{Name: "folder", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 1, Mime: "application/octet-stream"}})
	b.put("folder/a", 50, 48*time.Hour)
	b.put(s3_constants.MultipartUploadsFolder+"/without-key/0001.part", 50, 90*time.Hour)
	b.add("/buckets/b/"+s3_constants.MultipartUploadsFolder, &filer_pb.Entry{Name: "id", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 1},
		Extended: map[string][]byte{s3_constants.ExtMultipartObjectKey: []byte("big")}})
	b.beforeDelete = func(key string) { t.Errorf("deletes %s", key) }

	plan, _, err := b.trim(t, 50, 0, "")
	b.expect(t, err, s3_constants.MultipartUploadsFolder+"/without-key/0001.part", "folder/a")
	if plan.objects != 1 || plan.total != 50 {
		t.Fatalf("unexpected plan %+v", plan)
	}
}

func TestBucketTrimStopsWithItsContext(t *testing.T) {
	b := tenObjectsOfOneMinute()
	ctx, cancel := context.WithCancel(t.Context())
	b.beforeDelete = func(key string) { cancel() }
	trim := &bucketTrim{filerClient: b, bucketsPath: "/buckets", bucket: "b", keep: 10, tooNew: trimNow.Unix() / 60}
	plan, err := trim.plan(ctx)
	if err != nil {
		t.Fatal(err)
	}
	result, err := trim.trim(ctx, plan, trim.remover(ctx, b, nil))
	if err != context.Canceled || result.objects != 1 {
		t.Errorf("got %+v, %v", result, err)
	}
	b.expect(t, nil, "a", "c", "d", "e", "f", "g", "h", "i", "j")
}

func TestTrimBucket(t *testing.T) {
	interval := trimProgressInterval
	trimProgressInterval = 0
	t.Cleanup(func() { trimProgressInterval = interval })
	old, dir := time.Now().Add(-48*time.Hour).Unix(), &filer_pb.Entry{IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	env := startStubFiler(t, &stubFilerServer{entries: map[string]*filer_pb.Entry{
		"/buckets/b":       dir,
		"/buckets/b/other": {Attributes: &filer_pb.FuseAttributes{FileSize: 9 << 20, Mtime: 1}},
		"/buckets/b/tmp":   dir,
		"/buckets/b/tmp/a": {Attributes: &filer_pb.FuseAttributes{FileSize: 2 << 20, Mtime: old}},
		"/buckets/b/tmp/b": {Attributes: &filer_pb.FuseAttributes{FileSize: 2 << 20, Mtime: old + 7200}},
	}})
	ctx, cancel := context.WithCancel(t.Context())
	var reports []string
	options := BucketTrimOptions{Bucket: "b", Prefix: "tmp/", KeepNewestMB: 1, MinAge: 47 * time.Hour, Progress: func(message string) { reports = append(reports, message) }}

	var out bytes.Buffer
	if err := TrimBucket(ctx, env, &out, options); err != nil {
		t.Fatal(err)
	}
	if got := out.String(); !strings.HasPrefix(got, "b/tmp/ has 2 objects of 4.00 MiB, 1.00 MiB may stay\nonly 2.00 MiB are older than 47h0m0s\nwould delete 1 objects of 2.00 MiB, ") {
		t.Errorf("got %q", got)
	}
	if want := []string{"listed 1 objects of 2.00 MiB", "listed 2 objects of 4.00 MiB", "would delete 0 objects of 0 B", "would delete 1 objects of 2.00 MiB"}; !slices.Equal(reports, want) {
		t.Errorf("reports %q, want %q", reports, want)
	}

	options.Progress = func(string) { cancel() }
	if err := TrimBucket(ctx, env, &out, options); ctx.Err() == nil || err == nil {
		t.Errorf("canceled while it lists: %v", err)
	}
}

func TestCheckTrimmable(t *testing.T) {
	versioned := map[string][]byte{s3_constants.ExtVersioningKey: []byte(s3_constants.VersioningSuspended)}
	for _, tc := range []struct {
		name    string
		bucket  *filer_pb.Entry
		mounts  []string
		refused string
	}{
		{"plain", &filer_pb.Entry{Name: "b"}, []string{"/buckets/b2"}, ""},
		{"versioned", &filer_pb.Entry{Name: "b", Extended: versioned}, nil, "versioning Suspended"},
		{"mounted", &filer_pb.Entry{Name: "b"}, []string{"/buckets/b"}, "remote mount"},
		{"table bucket", &filer_pb.Entry{Name: "b", Extended: map[string][]byte{s3tables.ExtendedKeyTableBucket: []byte("true")}}, nil, "table bucket"},
		{"mounted above", &filer_pb.Entry{Name: "b"}, []string{"/buckets"}, "remote mount"},
		{"mounted below", &filer_pb.Entry{Name: "b"}, []string{"/buckets/b/x"}, "remote mount"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkTrimmable(tc.bucket, "/buckets", tc.mounts)
			if (err == nil) != (tc.refused == "") || (err != nil && !strings.Contains(err.Error(), tc.refused)) {
				t.Fatalf("got %v, want %q", err, tc.refused)
			}
		})
	}
}

func TestBucketTrimRefusesBadOptions(t *testing.T) {
	for _, args := range []string{"-keepNewestMB=1", "-name=b", "-name=b -keepNewestMB=-1", "-name=b -keepNewestMB=9223372036854775807", "-name=b -keepNewestMB=1 -minAge=-1h",
		"-name=b -keepNewestMB=1 MiB -prefix=tmp/", "-name=b/tmp -keepNewestMB=1",
		"-name=b -keepNewestMB=1 -quotaPercent=80", "-name=b -quotaPercent=-1", "-name=b -quotaPercent=100.5", "-name=b -quotaPercent=NaN"} {
		if err := (&commandS3BucketTrim{}).Do(strings.Fields(args), nil, &bytes.Buffer{}); err == nil {
			t.Errorf("%q accepted", args)
		}
	}
}

func TestBucketTrimKeepsADayByDefault(t *testing.T) {
	for args, want := range map[string]time.Duration{
		"-name=b -keepNewestMB=1":            24 * time.Hour,
		"-name=b -quotaPercent=80":           24 * time.Hour,
		"-name=b -keepNewestMB=1 -minAge=0":  0,
		"-name=b -quotaPercent=80 -minAge=0": 0,
	} {
		if options, err := ParseBucketTrimOptions(strings.Fields(args), &bytes.Buffer{}); err != nil || options.MinAge != want || options.Apply {
			t.Errorf("%s: got %+v, %v", args, options, err)
		}
	}
}
