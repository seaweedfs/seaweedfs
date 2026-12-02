package nvme_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

type cancelProviderFunc func(context.Context, string) (frontend.Backend, error)

func (f cancelProviderFunc) Open(ctx context.Context, volume string) (frontend.Backend, error) {
	return f(ctx, volume)
}

type pendingOpenView struct{ observed chan struct{} }

func (v pendingOpenView) Projection() frontend.Projection {
	select {
	case v.observed <- struct{}{}:
	default:
	}
	return frontend.Projection{VolumeID: "v1"} // Never healthy during this test.
}

type cancelTestListener struct {
	conns chan net.Conn
	done  chan struct{}
	once  sync.Once
}

func (l *cancelTestListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}
func (l *cancelTestListener) Close() error   { l.once.Do(func() { close(l.done) }); return nil }
func (l *cancelTestListener) Addr() net.Addr { return &net.TCPAddr{} }

type pendingOpenWitness struct {
	ctx      chan context.Context
	returned chan error
}

func pendingReadinessTarget(t *testing.T) (*nvme.Target, context.CancelFunc, pendingOpenWitness) {
	t.Helper()
	view := pendingOpenView{observed: make(chan struct{}, 1)}
	provider, err := durable.NewDurableProvider(durable.ProviderConfig{
		Impl: durable.ImplWALStore, StorageRoot: t.TempDir(),
		NumBlocks: 32, BlockSize: 4096, OpenTimeout: time.Hour,
	}, view)
	if err != nil {
		t.Fatal(err)
	}

	// Only failure cleanup may release the wait independently of the target.
	abort, release := context.WithCancel(context.Background())

	witness := pendingOpenWitness{ctx: make(chan context.Context, 1), returned: make(chan error, 1)}
	wrapped := cancelProviderFunc(func(ctx context.Context, volume string) (frontend.Backend, error) {
		witness.ctx <- ctx
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(abort, cancel)
		defer stop()
		backend, err := provider.Open(ctx, volume)
		witness.returned <- err
		return backend, err
	})
	listener := &cancelTestListener{conns: make(chan net.Conn), done: make(chan struct{})}
	target := nvme.NewTarget(nvme.TargetConfig{
		VolumeID: "v1", Provider: wrapped, Logger: log.New(io.Discard, "", 0),
		ListenerFactory: func(nvme.Transport, string) (net.Listener, error) { return listener, nil },
	})
	if _, err := target.Start(); err != nil {
		t.Fatal(err)
	}
	client, server := net.Pipe()

	listener.conns <- server
	<-view.observed // The real DurableProvider is inside its readiness wait.
	t.Cleanup(func() { release(); _ = client.Close(); _ = target.Close(); _ = provider.Close() })
	return target, release, witness
}

func TestTargetCloseCancelsPendingProviderReadiness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		target, release, witness := pendingReadinessTarget(t)
		openCtx := <-witness.ctx
		closed := make(chan error, 1)
		go func() { closed <- target.Close() }()
		synctest.Wait()
		select {
		case err := <-closed:
			if err != nil {
				t.Fatal(err)
			}
			if err := openCtx.Err(); !errors.Is(err, context.Canceled) {
				t.Errorf("target-supplied Open context: %v; want cancellation", err)
			}
			select {
			case err := <-witness.returned:
				if !errors.Is(err, frontend.ErrNotReady) {
					t.Errorf("Open settled with %v; want not-ready from the cancelled wait", err)
				}
			default:
				t.Error("target Close returned before Open settled")
			}
		default:
			t.Error("target Close waits for provider readiness instead of cancelling it")
			release()
			<-closed // Join even when the cancellation assertion fails.
		}
	})
}

// This child owns the same real Target and DurableProvider as the holder. Its
// stdin EOF is the stop event; no readiness publication or provider close may
// help the target finish. This is a component process, not a blockvolume replay.
func TestNVMeReadinessCancelProcess(t *testing.T) {
	if os.Getenv("SWBLOCK_NVME_CANCEL_HELPER") == "1" {
		target, _, _ := pendingReadinessTarget(t)
		fmt.Println("provider-readiness-wait")
		if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
			t.Fatal(err)
		}
		if err := target.Close(); err != nil {
			t.Fatal(err)
		}
		return
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, kill := context.WithCancel(context.Background())
	defer kill()
	cmd := exec.CommandContext(ctx, executable, "-test.run=^TestNVMeReadinessCancelProcess$", "-test.count=1")
	cmd.Env = append(os.Environ(), "SWBLOCK_NVME_CANCEL_HELPER=1")
	input, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	output, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var waitErr error
	go func() { waitErr = cmd.Wait(); close(done) }()
	t.Cleanup(func() {
		kill()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("child did not join after kill")
		}
	})
	observed := make(chan bool, 1)
	go func() {
		scanner := bufio.NewScanner(output)
		for scanner.Scan() {
			if scanner.Text() == "provider-readiness-wait" {
				observed <- true
				return
			}
		}
		observed <- false
	}()
	select {
	case ok := <-observed:
		if !ok {
			t.Fatal("child did not enter provider readiness")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("child readiness witness timed out")
	}
	if err := input.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
		if waitErr != nil {
			t.Fatalf("cancelled component exit: %v\n%s", waitErr, stderr.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancelled component exceeded the 5s stop budget")
	}
}
