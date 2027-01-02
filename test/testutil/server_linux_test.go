package testutil

import (
	"bufio"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestServerCommandEndsWithAKilledTest(t *testing.T) {
	if os.Getenv("SEAWEEDFS_TEST_START_SERVER") != "" {
		server := ServerCommand("sleep", "60")
		server.Stdout = os.Stdout
		if err := server.Start(); err != nil {
			t.Fatal(err)
		}
		os.Stdout.WriteString("started\n")
		select {}
	}

	test := exec.Command(os.Args[0], "-test.run=^TestServerCommandEndsWithAKilledTest$")
	test.Env = append(os.Environ(), "SEAWEEDFS_TEST_START_SERVER=1")
	out, err := test.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := test.Start(); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(out)
	line, err := reader.ReadString('\n')
	if killErr := test.Process.Kill(); killErr != nil {
		t.Fatal(killErr)
	}
	if err != nil || strings.TrimSpace(line) != "started" {
		t.Fatalf("server did not start: %q, %v", line, err)
	}

	// The server holds the other end of the pipe until it ends.
	closed := make(chan struct{})
	go func() {
		_, _ = reader.ReadString(0)
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Error("the server outlives the test that started it")
	}
	_ = test.Wait()
}
