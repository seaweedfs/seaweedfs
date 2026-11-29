package chunkstore

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

type heldUploadStore struct {
	sessionStore
	entered chan string
	release <-chan struct{}
}

func (s *heldUploadStore) Create(ctx context.Context, rel string, data []byte, session string) error {
	select {
	case <-s.release:
		return s.sessionStore.Create(ctx, rel, data, session)
	default:
	}
	s.entered <- session
	select {
	case <-s.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	return s.sessionStore.Create(ctx, rel, data, session)
}

func TestLayoutRemoteUploadsOverlapWithoutBlockingHead(t *testing.T) {
	for _, phase := range []string{"pacing", "upload"} {
		t.Run(phase, func(t *testing.T) {
			ctx := context.Background()
			lh := newLayoutHost(t)
			r, err := NewLayoutRemote(lh.cat, lh.v, lh.me)
			if err != nil {
				t.Fatal(err)
			}
			release := make(chan struct{})
			entered := make(chan string, 4)
			if phase == "upload" {
				r.st = &heldUploadStore{sessionStore: r.st, entered: entered, release: release}
			}
			var wg sync.WaitGroup
			results := make(chan error, 4)
			var releaseOnce sync.Once
			finish := func() { releaseOnce.Do(func() { close(release) }); wg.Wait() }
			defer finish()
			for i := 0; i < 4; i++ {
				data := block(byte(i + 1))
				key := r.ChunkKey(uint64(i), layout.Sum(data))
				wg.Add(1)
				go func() {
					defer wg.Done()
					results <- r.PutPaced(ctx, key, data, func(ctx context.Context, _ int) error {
						if phase != "pacing" {
							return nil
						}
						entered <- "pacing"
						select {
						case <-release:
							return nil
						case <-ctx.Done():
							return ctx.Err()
						}
					})
				}()
			}
			timer := time.NewTimer(time.Second)
			defer timer.Stop()
			for i := 0; i < 4; i++ {
				select {
				case <-entered:
				case <-timer.C:
					t.Fatalf("only %d of 4 uploads entered %s while held", i, phase)
				}
			}
			head := make(chan error, 1)
			wg.Add(1)
			go func() { defer wg.Done(); _, err := r.GetHead(ctx); head <- err }()
			select {
			case err := <-head:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("HEAD read waited behind held uploads")
			}
			finish()
			for i := 0; i < 4; i++ {
				if err := <-results; err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestLayoutRemoteHeadReadDoesNotWaitForUpload(t *testing.T) {
	ctx := context.Background()
	lh := newLayoutHost(t)
	r, err := NewLayoutRemote(lh.cat, lh.v, lh.me)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	entered := make(chan string, 1)
	r.st = &heldUploadStore{sessionStore: r.st, entered: entered, release: release}
	var wg sync.WaitGroup
	done := make(chan error, 1)
	wg.Add(1)
	go func() { defer wg.Done(); data := block(1); done <- r.Put(ctx, r.ChunkKey(0, layout.Sum(data)), data) }()
	var releaseOnce sync.Once
	finish := func() { releaseOnce.Do(func() { close(release) }); wg.Wait() }
	defer finish()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("upload returned before Create: %v", err)
	case <-time.After(time.Second):
		t.Fatal("upload did not enter Create")
	}
	read := make(chan error, 1)
	wg.Add(1)
	go func() { defer wg.Done(); _, err := r.GetHead(ctx); read <- err }()
	select {
	case err := <-read:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("HEAD read waited behind upload")
	}
	finish()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestLayoutRemoteUploadFinishedAfterSessionEndCannotCommit(t *testing.T) {
	ctx := context.Background()
	lh := newLayoutHost(t)
	r, err := NewLayoutRemote(lh.cat, lh.v, lh.me)
	if err != nil {
		t.Fatal(err)
	}
	before, err := r.GetHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	entered := make(chan string, 1)
	r.st = &heldUploadStore{sessionStore: r.st, entered: entered, release: release}
	data := block(7)
	key := r.ChunkKey(0, layout.Sum(data))
	done := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); done <- r.Put(ctx, key, data) }()
	defer func() {
		if release != nil {
			close(release)
		}
		wg.Wait()
	}()
	var oldSession string
	select {
	case oldSession = <-entered:
	case err := <-done:
		t.Fatalf("upload returned before Create: %v", err)
	case <-time.After(time.Second):
		t.Fatal("upload did not enter Create")
	}
	if outcome, err := r.AbortOpenSession(ctx); err != nil || outcome != SessionAborted {
		t.Fatalf("abort: %s %v", outcome, err)
	}
	nextSession := make(chan string, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		s, err := r.Begin(ctx)
		if err != nil {
			nextSession <- ""
			return
		}
		nextSession <- s
	}()
	select {
	case session := <-nextSession:
		if session == "" || session == oldSession {
			t.Fatalf("new session = %q, old = %q", session, oldSession)
		}
	case <-time.After(time.Second):
		t.Fatal("new session waited behind ended upload")
	}
	// Use the new session's view: the commit must reject the object's
	// session, rather than merely reject an old HEAD version.
	before, err = r.GetHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	close(release)
	release = nil
	err = <-done
	if err != nil {
		t.Fatal(err)
	}
	next := storage.ChunkHead{Epoch: lh.me.Epoch, RemoteLSN: 1, Chunks: map[uint64]storage.ChunkRef{0: {Key: key, SHA256: layout.Sum(data), Encoding: "full"}}}
	_, err = r.CASHead(ctx, storage.ChunkHeadVersion{Gen: before.Gen, Epoch: lh.me.Epoch}, next)
	if !errors.Is(err, storage.ErrChunkHeadPrecondition) {
		t.Fatalf("commit of ended upload: %v", err)
	}
	if h := lh.head(); h.Position != 0 || h.Current != nil {
		t.Fatalf("refused commit published: %+v", h)
	}
}
