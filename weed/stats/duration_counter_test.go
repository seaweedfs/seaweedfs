package stats

import (
	"encoding/json"
	"sync"
	"testing"
	"time"
)

func TestRobinCounter(t *testing.T) {
	rrc := NewRoundRobinCounter(60)
	rrc.Add(0, 1)
	rrc.Add(50, 2)
	if rrc.Count() != 2 {
		t.Fatal()
	}
	if rrc.Sum() != 3 {
		t.Fatal()
	}
	/*
		index out of range
	*/
	rrc.Add(61, 1)
}

// The stats goroutine adds while the status pages and JSON handlers read.
func TestRoundRobinCounterConcurrent(t *testing.T) {
	ss := NewServerStats()
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			ss.Requests.Add(NewTimedValue(time.Unix(int64(i), 0), 1))
		}
	}()
	for i := 0; i < 2000; i++ {
		c := ss.Requests.MinuteCounter
		_ = c.Sum()
		_ = c.Count()
		_ = c.Max()
		_ = c.ToList()
		if _, err := json.Marshal(ss); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
}
