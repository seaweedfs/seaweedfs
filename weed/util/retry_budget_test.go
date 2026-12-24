package util

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// useFakeRetryClock sets the retry knobs and replaces the clock and the sleep
// of the bounded loops: a sleep moves the clock, so a five-minute budget runs
// at once. It returns the sleeps the loop asked for.
func useFakeRetryClock(t *testing.T, waitTime, totalTime time.Duration) *[]time.Duration {
	t.Helper()
	now := time.Unix(0, 0)
	sleeps := &[]time.Duration{}
	oldNow, oldSleep, oldWait, oldTotal := retryNow, retrySleep, RetryWaitTime, RetryTotalTime
	retryNow = func() time.Time { return now }
	retrySleep = func(d time.Duration) {
		*sleeps = append(*sleeps, d)
		now = now.Add(d)
	}
	RetryWaitTime, RetryTotalTime = waitTime, totalTime
	t.Cleanup(func() {
		retryNow, retrySleep, RetryWaitTime, RetryTotalTime = oldNow, oldSleep, oldWait, oldTotal
	})
	return sleeps
}

// hintedErr is a transient error carrying a server's Retry-After.
type hintedErr struct{ delay time.Duration }

func (e hintedErr) Error() string             { return "read: connection reset by peer" }
func (e hintedErr) RetryAfter() time.Duration { return e.delay }

// boundedLoops are the three loops that share RetryBackoff, each retrying the
// transient errors these tests return.
var boundedLoops = map[string]func(job func() error) error{
	"Retry": func(job func() error) error { return Retry("test", job) },
	"MultiRetry": func(job func() error) error {
		return MultiRetry("test", []string{"connection reset"}, job)
	},
	"RetryOnError": func(job func() error) error { return RetryOnError("test", IsTransientError, job) },
}

func sum(ds []time.Duration) (total time.Duration) {
	for _, d := range ds {
		total += d
	}
	return total
}

// Without a time budget the loops make the attempts they always made, wait
// what they always waited, and ignore a Retry-After. At a RetryWaitTime of 1s
// or less they used to make none.
func TestBoundedRetryWithoutBudgetKeepsAttemptCount(t *testing.T) {
	ms := func(f float64) time.Duration { return time.Duration(f * float64(time.Millisecond)) }
	for _, c := range []struct {
		waitTime time.Duration
		sleeps   []time.Duration
	}{
		{6 * time.Second, []time.Duration{ms(1000), ms(1500), ms(2250), ms(3375), ms(5062.5)}},
		{2 * time.Second, []time.Duration{ms(1000), ms(1500)}},
		{time.Second, []time.Duration{ms(1000)}},
	} {
		for name, loop := range boundedLoops {
			t.Run(fmt.Sprintf("%s/wait=%v", name, c.waitTime), func(t *testing.T) {
				sleeps := useFakeRetryClock(t, c.waitTime, 0)
				calls := 0
				err := loop(func() error {
					calls++
					return fmt.Errorf("attempt %d: %w", calls, hintedErr{delay: time.Minute})
				})
				if calls != len(c.sleeps) {
					t.Fatalf("%d attempts, want %d", calls, len(c.sleeps))
				}
				if calls > 0 && err == nil {
					t.Fatal("expected the last error")
				}
				if fmt.Sprint(*sleeps) != fmt.Sprint(c.sleeps) {
					t.Fatalf("slept %v, want %v", *sleeps, c.sleeps)
				}
			})
		}
	}
}

// With a budget, a job refused for far longer than the old five attempts
// succeeds once the server recovers, the waits growing to RetryWaitTime.
func TestBoundedRetryWithBudgetOutlastsAttemptCount(t *testing.T) {
	for name, loop := range boundedLoops {
		t.Run(name, func(t *testing.T) {
			sleeps := useFakeRetryClock(t, 15*time.Second, 5*time.Minute)
			calls := 0
			err := loop(func() error {
				calls++
				if calls <= 20 {
					return hintedErr{}
				}
				return nil
			})
			if err != nil || calls != 21 {
				t.Fatalf("err %v after %d attempts, want success after 21", err, calls)
			}
			want := []time.Duration{time.Second, 1500 * time.Millisecond, 2250 * time.Millisecond}
			if fmt.Sprint((*sleeps)[:3]) != fmt.Sprint(want) {
				t.Fatalf("first waits %v, want %v", (*sleeps)[:3], want)
			}
			for _, d := range *sleeps {
				if d > 15*time.Second {
					t.Fatalf("waited %v, more than RetryWaitTime", d)
				}
			}
			if last := (*sleeps)[len(*sleeps)-1]; last != 15*time.Second {
				t.Fatalf("last wait %v, want the 15s cap", last)
			}
		})
	}
}

// Once the next attempt would start past the budget the loop returns the last
// error, without waiting past the budget and without giving up more than one
// wait early.
func TestBoundedRetryWithBudgetGivesUpWithLastError(t *testing.T) {
	const waitTime, budget = 15 * time.Second, 5 * time.Minute
	for name, loop := range boundedLoops {
		t.Run(name, func(t *testing.T) {
			sleeps := useFakeRetryClock(t, waitTime, budget)
			calls := 0
			err := loop(func() error {
				calls++
				return fmt.Errorf("attempt %d: %w", calls, hintedErr{})
			})
			if want := fmt.Sprintf("attempt %d: ", calls); err == nil || !strings.HasPrefix(err.Error(), want) {
				t.Fatalf("got %v after %d attempts, want the last attempt's error", err, calls)
			}
			slept := sum(*sleeps)
			if slept >= budget || slept+waitTime < budget {
				t.Fatalf("slept %v in %d attempts, want within one %v wait under the %v budget", slept, calls, waitTime, budget)
			}
		})
	}
}

// A server's Retry-After is the least the loop waits, past RetryWaitTime too;
// a shorter one leaves the backoff's own wait.
func TestBoundedRetryWithBudgetHonoursRetryAfter(t *testing.T) {
	for _, c := range []struct {
		hint, want time.Duration
	}{
		{4 * time.Second, 4 * time.Second},
		{time.Minute, time.Minute},
		{500 * time.Millisecond, time.Second},
		{0, time.Second},
	} {
		for name, loop := range boundedLoops {
			t.Run(fmt.Sprintf("%s/%v", name, c.hint), func(t *testing.T) {
				sleeps := useFakeRetryClock(t, 15*time.Second, 5*time.Minute)
				calls := 0
				err := loop(func() error {
					calls++
					if calls == 1 {
						return fmt.Errorf("upload: %w", hintedErr{delay: c.hint})
					}
					return nil
				})
				if err != nil || len(*sleeps) != 1 || (*sleeps)[0] != c.want {
					t.Fatalf("err %v, waits %v, want one wait of %v", err, *sleeps, c.want)
				}
			})
		}
	}
}

// A server asking for a longer wait than the budget has left gets its error
// returned at once: the attempt it allows would start past the budget.
func TestBoundedRetryWithBudgetGivesUpOnRetryAfterPastBudget(t *testing.T) {
	for name, loop := range boundedLoops {
		t.Run(name, func(t *testing.T) {
			sleeps := useFakeRetryClock(t, 15*time.Second, 5*time.Minute)
			calls := 0
			err := loop(func() error {
				calls++
				// the second refusal, 3m in, asks for 6m with 2m left
				return fmt.Errorf("attempt %d: %w", calls, hintedErr{delay: time.Duration(calls) * 3 * time.Minute})
			})
			if calls != 2 || err == nil || !strings.HasPrefix(err.Error(), "attempt 2: ") {
				t.Fatalf("got %v after %d attempts, want the second attempt's error", err, calls)
			}
			if want := []time.Duration{3 * time.Minute}; fmt.Sprint(*sleeps) != fmt.Sprint(want) {
				t.Fatalf("slept %v, want %v", *sleeps, want)
			}
		})
	}
}

// Under a budget no attempt starts once the budget is spent, even one the
// loop makes without a wait (fresh locations) or after a wait that overran.
// Without a budget the clock does not matter: the attempt count does.
func TestRetryBackoffRetryingStopsOnceBudgetIsSpent(t *testing.T) {
	useFakeRetryClock(t, 6*time.Second, time.Minute)
	b := NewRetryBackoff()
	if !b.Retrying() {
		t.Fatal("the first attempt must be allowed")
	}
	retrySleep(time.Minute - time.Nanosecond)
	if !b.Retrying() {
		t.Fatal("an attempt within the budget must be allowed")
	}
	retrySleep(time.Nanosecond)
	if b.Retrying() {
		t.Fatal("an attempt once the budget is spent must not start")
	}

	RetryTotalTime = 0
	b = NewRetryBackoff()
	retrySleep(time.Hour)
	for attempt := 1; attempt <= 5; attempt++ {
		if !b.Retrying() || b.PastAttemptCount() {
			t.Fatalf("attempt %d refused without a budget", attempt)
		}
		b.Next(hintedErr{})
	}
	if b.Retrying() || b.PastAttemptCount() {
		t.Fatal("without a budget the loop stops after five attempts, and only there")
	}
}

func TestBoundedRetryStopsAtOnceOnPermanentError(t *testing.T) {
	for _, budget := range []time.Duration{0, 5 * time.Minute} {
		for name, loop := range boundedLoops {
			t.Run(fmt.Sprintf("%s/budget=%v", name, budget), func(t *testing.T) {
				sleeps := useFakeRetryClock(t, 15*time.Second, budget)
				permanent := errors.New("AccessDenied: Access Denied")
				calls := 0
				err := loop(func() error {
					calls++
					return permanent
				})
				if err != permanent || calls != 1 || len(*sleeps) != 0 {
					t.Fatalf("err %v after %d attempts and waits %v, want the error at once", err, calls, *sleeps)
				}
			})
		}
	}
}

func TestParseRetryAfter(t *testing.T) {
	for value, want := range map[string]time.Duration{
		"2":                             2 * time.Second,
		" 120 ":                         2 * time.Minute,
		"0":                             0,
		"-1":                            0,
		"1.5":                           0,
		"":                              0,
		"Wed, 21 Oct 2015 07:28:00 GMT": 0,
		"99999999999":                   0,
	} {
		if got := ParseRetryAfter(value); got != want {
			t.Errorf("ParseRetryAfter(%q) = %v, want %v", value, got, want)
		}
	}
}

// However short the limits, the job runs once: a loop that made no attempt
// would report success for work it never did.
func TestBoundedRetryAlwaysMakesOneAttempt(t *testing.T) {
	refused := hintedErr{}
	for _, c := range []struct {
		name                string
		waitTime, totalTime time.Duration
	}{
		{"budget", 6 * time.Second, time.Nanosecond},
		{"attempt count", time.Second, 0},
	} {
		for name, retry := range boundedLoops {
			t.Run(c.name+"/"+name, func(t *testing.T) {
				useFakeRetryClock(t, c.waitTime, c.totalTime)
				// The clock passes the budget between the start of the loop
				// and its first attempt.
				clock := retryNow
				retryNow = func() time.Time {
					now := clock()
					retrySleep(time.Second)
					return now
				}
				calls := 0
				err := retry(func() error { calls++; return refused })
				if calls != 1 || err != refused {
					t.Fatalf("%d attempts, err %v, want one attempt and its error", calls, err)
				}
			})
		}
	}
}
