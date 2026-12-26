package volume

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

// THE SCHEDULE's "NOW" CLAIMS NOTHING. The request only queues an attempt of
// the existing scheduler: its answer is 200 "queued", as before, for every
// volume, and its body says in words that no snapshot is promised and where
// to look. Why: a scheduled snapshot is named by the
// SECOND OF ITS ATTEMPT, and an attempt whose name exists is that snapshot's
// retry and makes nothing; the scheduler picks the attempt's time when it
// takes the queued attempt, after this answer. So no answer can say what the
// attempt will make, and no text of it says a write is covered. (What gives
// that claim today: the stop's exit 0 after its confirmed final cut, and
// the detach's seal.)
//
// WHAT THIS TEST SHOWS AND WHAT IT DOES NOT: the scheduler here is a stub
// that names its attempt at ONE FIXED TIME for both requests: the two
// attempts have THE SAME NAME (so the second can make nothing), and both
// requests were answered 200 "queued" with the same words. It does not run the real
// scheduler: where the real attempt's time is picked is the worker's
// (chunk_snapshot_schedule.go, after the dequeue).
func TestTheSchedulesNowAnswersQueuedAndClaimsNothing(t *testing.T) {
	c := &fixedAttemptSchedule{attempt: time.Date(2026, 12, 20, 19, 51, 40, 250_000_000, time.UTC)}
	s := chunkServer(t, c, true)
	for i := 0; i < 2; i++ {
		w := serve(t, s, http.MethodPost, "/chunk/schedule/now", `{"volumeID":"v1"}`, "")
		var answer struct {
			VolumeID string `json:"volumeID"`
			State    string `json:"state"`
			Message  string `json:"message"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &answer); err != nil {
			t.Fatalf("the answer: %v: %s", err, w.Body.String())
		}
		if w.Code != http.StatusOK || answer.State != "queued" || answer.VolumeID != "v1" {
			t.Fatalf("request %d: %d %s; want 200 with state queued", i+1, w.Code, w.Body.String())
		}
		text := strings.ToLower(w.Body.String())
		if !strings.Contains(text, "no snapshot is promised") || !strings.Contains(text, "snapshot list") {
			t.Fatalf("request %d: the answer does not say that nothing is promised and where to look: %s", i+1, w.Body.String())
		}
		for _, claim := range []string{"covered", "taken", "created", "done", "completed"} {
			if strings.Contains(strings.ReplaceAll(text, "no snapshot is promised", ""), claim) {
				t.Fatalf("request %d: the answer says %q: %s", i+1, claim, w.Body.String())
			}
		}
	}
	if len(c.names) != 2 || c.names[0] != c.names[1] || c.names[0] != "sched-20261220T195140Z" {
		t.Fatalf("the two queued attempts were named %q; want two attempts with THE SAME NAME (one fixed attempt time): the second is the first's retry", c.names)
	}
}

// fixedAttemptSchedule is a chunk control whose schedule names every queued
// attempt at one fixed time, as the worker would if it took both in one
// second.
type fixedAttemptSchedule struct {
	fakeChunkControl
	attempt time.Time
	names   []string
}

func (c *fixedAttemptSchedule) ScheduleSnapshotNow(string) bool {
	c.names = append(c.names, ScheduledSnapshotName(c.attempt))
	return true
}
