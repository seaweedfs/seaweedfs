package main_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func retryControllerInstance(answer string) (int, error) {
	var instance, cntlid int
	if n, err := fmt.Sscanf(strings.TrimSpace(answer), "instance=%d,cntlid=%d", &instance, &cntlid); err != nil || n != 2 || instance < 0 || cntlid < 0 {
		return 0, fmt.Errorf("invalid acquired controller identity %q", answer)
	}
	return instance, nil
}

// path is the acquired fabrics instance, never a discovered/global controller.
// The caller retains the fabrics handle until this bounded check completes.
func disconnectRetryController(ctx context.Context, path, nqn string) error {
	original, err := os.Stat(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("stat acquired controller: %w", err)
	}
	identity, err := os.ReadFile(filepath.Join(path, "subsysnqn"))
	if err != nil {
		return fmt.Errorf("read owned identity: %w", err)
	}
	if strings.TrimSpace(string(identity)) != nqn {
		return fmt.Errorf("acquired controller identity changed: %q", identity)
	}
	if err := os.WriteFile(filepath.Join(path, "delete_controller"), []byte("1"), 0200); err != nil {
		return fmt.Errorf("request owned deletion: %w", err)
	}
	for {
		current, err := os.Stat(path)
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("verify owned deletion: %w", err)
		}
		if !os.SameFile(original, current) {
			return fmt.Errorf("controller path replaced while awaiting deletion")
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("owned controller still present: %w", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestRetryControllerCleanupRefusesUnknownIdentity(t *testing.T) {
	path := t.TempDir()
	marker := filepath.Join(path, "delete_controller")
	if err := os.WriteFile(marker, []byte("untouched"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, identity := range []string{"", "another-controller"} {
		if identity != "" {
			if err := os.WriteFile(filepath.Join(path, "subsysnqn"), []byte(identity), 0600); err != nil {
				t.Fatal(err)
			}
		}
		if err := disconnectRetryController(context.Background(), path, "own"); err == nil {
			t.Fatal("unknown identity deletion accepted")
		}
		if got, err := os.ReadFile(marker); err != nil || string(got) != "untouched" {
			t.Fatalf("unproved controller changed: %q %v", got, err)
		}
	}
}

func TestRetryControllerCleanupAwaitsOwnedRemoval(t *testing.T) {
	for _, remove := range []bool{false, true} {
		t.Run(fmt.Sprint(remove), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "controller")
			if err := os.Mkdir(path, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(path, "subsysnqn"), []byte("own"), 0600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			joined := make(chan struct{})
			if remove {
				go func() {
					defer close(joined)
					for {
						if _, err := os.Stat(filepath.Join(path, "delete_controller")); err == nil {
							break
						}
						select {
						case <-ctx.Done():
							return
						case <-time.After(time.Millisecond):
						}
					}
					_ = os.RemoveAll(path)
				}()
			} else {
				close(joined)
			}
			err := disconnectRetryController(ctx, path, "own")
			<-joined
			if (err == nil) != remove {
				t.Fatalf("remove=%t cleanup=%v", remove, err)
			}
		})
	}
}

func TestRetryControllerAcquiredIdentity(t *testing.T) {
	if got, err := retryControllerInstance("instance=12,cntlid=3\n"); err != nil || got != 12 {
		t.Fatalf("identity %d %v", got, err)
	}
	for _, bad := range []string{"", "instance=-1,cntlid=-1", "instance=3", "garbage"} {
		if _, err := retryControllerInstance(bad); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
}
