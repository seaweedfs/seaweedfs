//go:build !windows

package command

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestFilerCopyDoesNotWaitForAWriterOfANamedPipe(t *testing.T) {
	fake := &copyTestFiler{}
	filerAddress := startCopyTestFiler(t, fake)
	initCopyTestOptions(t)

	pipe := filepath.Join(t.TempDir(), "pipe")
	if err := syscall.Mkfifo(pipe, 0600); err != nil {
		t.Fatal(err)
	}
	done := make(chan bool, 1)
	go func() { done <- runCopy(cmdFilerCopy, []string{pipe, "http://" + string(filerAddress) + "/dest/"}) }()
	select {
	case ok := <-done:
		if !ok || CommandExitStatus() != 0 {
			t.Fatalf("copy failed, exit status %d", CommandExitStatus())
		}
	case <-time.After(10 * time.Second):
		if w, err := os.OpenFile(pipe, os.O_WRONLY|syscall.O_NONBLOCK, 0); err == nil {
			w.Close()
			<-done
		}
		t.Fatal("the copy waits for a writer")
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.created) != 1 || os.FileMode(fake.created[0].Attributes.FileMode)&os.ModeNamedPipe == 0 {
		t.Errorf("created entries = %v, want the named pipe", fake.created)
	}
}
