package s3api

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// waitingFiler answers a call only after wait, and a ping at once unless it hangs.
type waitingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	name  string
	wait  time.Duration
	hangs atomic.Bool
	calls atomic.Int32
}

func newHangingFiler(name string, wait time.Duration) *waitingFiler {
	f := &waitingFiler{name: name, wait: wait}
	f.hangs.Store(true)
	return f
}

func (f *waitingFiler) answer(ctx context.Context) error {
	f.calls.Add(1)
	select {
	case <-time.After(f.wait):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *waitingFiler) Ping(ctx context.Context, _ *filer_pb.PingRequest) (*filer_pb.PingResponse, error) {
	if f.hangs.Load() {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return &filer_pb.PingResponse{}, nil
}

func (f *waitingFiler) LookupDirectoryEntry(ctx context.Context, _ *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: f.name}}, f.answer(ctx)
}

func (f *waitingFiler) ListEntries(_ *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	for range 2 {
		if err := f.answer(stream.Context()); err != nil {
			return err
		}
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: &filer_pb.Entry{Name: f.name}}); err != nil {
			return err
		}
	}
	return nil
}

func (f *waitingFiler) ListEntriesRecursive(_ *filer_pb.ListEntriesRecursiveRequest, stream filer_pb.SeaweedFiler_ListEntriesRecursiveServer) error {
	if err := f.answer(stream.Context()); err != nil {
		return err
	}
	return stream.Send(&filer_pb.ListEntriesRecursiveResponse{Directory: f.name})
}

func (f *waitingFiler) AssignVolume(ctx context.Context, _ *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	return &filer_pb.AssignVolumeResponse{FileId: f.name, Location: &filer_pb.Location{Url: "v"}}, f.answer(ctx)
}

func (f *waitingFiler) CreateEntry(ctx context.Context, _ *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	return &filer_pb.CreateEntryResponse{}, f.answer(ctx)
}

// A filer that hangs keeps its connections open, and gRPC takes 80 seconds to give
// one up. Calls that only read are asked of the next filer long before.
func TestSilentFilerIsLeftForTheNext(t *testing.T) {
	// A busy machine can keep the filer that is there from a ping for hundreds of milliseconds.
	times := &silenceTimes{answer: 20 * time.Millisecond, ping: 2 * time.Second, pause: 20 * time.Millisecond}
	calls := map[string]func(s3a *S3ApiServer) (filer string, err error){
		"lookup": func(s3a *S3ApiServer) (string, error) {
			entry, err := s3a.getEntry("/buckets/b", "o")
			return entry.GetName(), err
		},
		"list": func(s3a *S3ApiServer) (string, error) {
			entries, _, err := s3a.list("/buckets/b", "", "", false, 10)
			if len(entries) != 2 || entries[0].Name != entries[1].Name {
				t.Errorf("listed %v", entries)
				return "", err
			}
			return entries[0].Name, err
		},
		"recursive list": func(s3a *S3ApiServer) (filer string, err error) {
			err = s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
				stream, err := client.ListEntriesRecursive(context.Background(), &filer_pb.ListEntriesRecursiveRequest{})
				if err != nil {
					return err
				}
				resp, err := stream.Recv()
				filer = resp.GetDirectory()
				return err
			})
			return filer, err
		},
		"assign": func(s3a *S3ApiServer) (string, error) {
			resp, err := s3a.assignUploadVolume(context.Background(), &filer_pb.AssignVolumeRequest{})
			return resp.GetFileId(), err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for _, tc := range []struct {
				first *waitingFiler
				want  string
			}{
				{newHangingFiler("first", 10*time.Second), "second"},
				{&waitingFiler{name: "first", wait: 300 * time.Millisecond}, "first"}, // slow, but there
			} {
				second := &waitingFiler{name: "second"}
				first := startFakeFiler(t, tc.first)
				s3a := newFailoverTestServer(t, first, startFakeFiler(t, second))
				s3a.silentFilers.times = times
				got, err := call(s3a)
				if err != nil || got != tc.want {
					t.Errorf("a first filer that hangs=%v: answer of %q, error %v, want that of %q", tc.first.hangs.Load(), got, err, tc.want)
				}
				if tc.want == "first" {
					if n := second.calls.Load(); n != 0 {
						t.Errorf("the second filer was asked %d times while the first was slow", n)
					}
					continue
				}
				asked := tc.first.calls.Load()
				if got, err = call(s3a); err != nil || got != "second" || tc.first.calls.Load() != asked {
					t.Errorf("the next call: answer of %q, error %v, the first filer asked %d times more, want only the second one asked", got, err, tc.first.calls.Load()-asked)
				}
				// The pings go on until there is an answer, also after the test, when
				// the port can be that of another one's server.
				tc.first.hangs.Store(false)
				waitUntilHeard(t, &s3a.silentFilers, first)
			}
		})
	}
}

// A filer that refuses connections has not answered yet.
func TestSilentFilerIsAskedLastUntilItAnswers(t *testing.T) {
	const filer = pb.ServerAddress("127.0.0.1:8888")
	silent := &silentFilers{times: &silenceTimes{}}
	pings := make(chan error)
	silent.add(filer, func() error { return <-pings })
	for _, code := range []codes.Code{codes.DeadlineExceeded, codes.Unavailable, codes.OK} {
		if !silent.has(filer) || !silent.has(filer+".18888") {
			t.Fatalf("the filer is no longer silent before a ping that returns %v", code)
		}
		pings <- status.Error(code, "")
	}
	waitUntilHeard(t, silent, filer)
}

func waitUntilHeard(t *testing.T, silent *silentFilers, filer pb.ServerAddress) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); silent.has(filer); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the filer is still silent after it answered a ping")
		}
	}
}

// A change is left to finish: the filer can still make it once it goes on.
func TestSilentFilerKeepsAChange(t *testing.T) {
	first, second := newHangingFiler("", 200*time.Millisecond), &waitingFiler{}
	s3a := newFailoverTestServer(t, startFakeFiler(t, first), startFakeFiler(t, second))
	s3a.silentFilers.times = &silenceTimes{answer: 10 * time.Millisecond, ping: 20 * time.Millisecond}
	if err := s3a.mkFile(context.Background(), "/buckets/b", "o", nil, nil); err != nil {
		t.Fatal(err)
	}
	if first.calls.Load() != 1 || second.calls.Load() != 0 {
		t.Errorf("the first filer got the create %d times, the second %d times, want 1 and 0", first.calls.Load(), second.calls.Load())
	}
}
