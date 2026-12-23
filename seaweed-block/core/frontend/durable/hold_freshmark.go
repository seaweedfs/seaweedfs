//go:build freshmark

package durable

import (
	"fmt"
	"log"
	"os"
	"os/exec"
	"strings"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// THE FRESHMARK HOLD (test-only; the freshmark tag is never released). With
// SWBLOCK_FRESHMARK_CMD set, the process runs "<cmd> mark" and waits for it
// at ONE point, chosen by SWBLOCK_FRESHMARK_AT:
//
//	after  (the default): right after the local root's fresh flag is cleared
//	       (the publish returned): the copy that will serve;
//	before: at the attach's boundary before the fresh marker is retired (the
//	       attach commit): the claim landed, nothing attached or served.
//
// Under the dm-log-writes harness that writes the log's mark at exactly that
// instant, so a replay to the mark is the power cut there. Unset, nothing.
func init() {
	clear := clearLocalFresh
	clearLocalFresh = func(ws *storage.WALStore, id string) error {
		if err := clear(ws, id); err != nil {
			return err
		}
		if freshMarkAt() != "after" {
			return nil
		}
		return MarkAfterFreshClearForTest()
	}
}

func freshMarkAt() string {
	if at := os.Getenv("SWBLOCK_FRESHMARK_AT"); at != "" {
		return at
	}
	return "after"
}

// MarkAfterFreshClearForTest runs the freshmark command, if set.
func MarkAfterFreshClearForTest() error {
	cmd := os.Getenv("SWBLOCK_FRESHMARK_CMD")
	if cmd == "" {
		return nil
	}
	out, err := exec.Command(cmd, "mark").CombinedOutput()
	if err != nil {
		return fmt.Errorf("freshmark: %s mark: %v %s", cmd, err, strings.TrimSpace(string(out)))
	}
	log.Printf("freshmark: marked %s the fresh %s: %s", freshMarkAt(), map[string]string{"after": "clear", "before": "marker's retire"}[freshMarkAt()], strings.TrimSpace(string(out)))
	return nil
}

// MarkBeforeFreshRetireForTest arms the "before" point on this provider.
func (p *DurableProvider) MarkBeforeFreshRetireForTest() {
	if freshMarkAt() != "before" || os.Getenv("SWBLOCK_FRESHMARK_CMD") == "" {
		return
	}
	p.testBeforeChunkFreshRetire = MarkAfterFreshClearForTest
}
