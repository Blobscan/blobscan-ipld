package generator

import (
	"testing"
	"time"
)

// fakeClock lets the test move time and fire the scheduled call by hand.
type fakeClock struct {
	t         time.Time
	scheduled []func()
	waits     []time.Duration
}

func (c *fakeClock) limiter(interval time.Duration) *rebuildLimiter {
	l := newRebuildLimiter(interval)
	l.now = func() time.Time { return c.t }
	l.afterFunc = func(d time.Duration, f func()) {
		c.waits = append(c.waits, d)
		c.scheduled = append(c.scheduled, f)
	}
	return l
}

func TestRebuildLimiter_FirstRunsAtOnceRestCollapse(t *testing.T) {
	c := &fakeClock{t: time.Unix(1_000_000, 0)}
	l := c.limiter(10 * time.Minute)
	runs := 0
	fn := func() { runs++ }

	if !l.Request(fn) || runs != 1 {
		t.Fatalf("first request must run at once (runs=%d)", runs)
	}

	c.t = c.t.Add(3 * time.Minute)
	if l.Request(fn) {
		t.Fatal("a request inside the interval must not run now")
	}
	c.t = c.t.Add(2 * time.Minute)
	l.Request(fn)
	l.Request(fn)
	if runs != 1 {
		t.Fatalf("runs = %d, nothing else may run before the timer", runs)
	}
	if len(c.scheduled) != 1 {
		t.Fatalf("scheduled %d timers, want exactly 1 (requests collapse)", len(c.scheduled))
	}
	if c.waits[0] != 7*time.Minute {
		t.Errorf("timer wait = %v, want the 7m left of the interval", c.waits[0])
	}

	c.t = c.t.Add(7 * time.Minute)
	c.scheduled[0]()
	if runs != 2 {
		t.Fatalf("runs = %d after the timer fired, want 2", runs)
	}
}

func TestRebuildLimiter_RunsAtOnceAfterQuietPeriod(t *testing.T) {
	c := &fakeClock{t: time.Unix(1_000_000, 0)}
	l := c.limiter(10 * time.Minute)
	runs := 0
	l.Request(func() { runs++ })
	c.t = c.t.Add(11 * time.Minute)
	if !l.Request(func() { runs++ }) || runs != 2 {
		t.Fatalf("a request after the interval must run at once (runs=%d)", runs)
	}
	if len(c.scheduled) != 0 {
		t.Errorf("no timer expected, got %d", len(c.scheduled))
	}
}

func TestRebuildLimiter_TimerRunResetsTheInterval(t *testing.T) {
	c := &fakeClock{t: time.Unix(1_000_000, 0)}
	l := c.limiter(10 * time.Minute)
	runs := 0
	fn := func() { runs++ }
	l.Request(fn)
	c.t = c.t.Add(time.Minute)
	l.Request(fn)
	c.t = c.t.Add(9 * time.Minute)
	c.scheduled[0]() // timer run, at t=10m

	c.t = c.t.Add(time.Minute) // 1m after the timer run
	if l.Request(fn) {
		t.Fatal("1m after a timer run is still inside the interval")
	}
	if len(c.scheduled) != 2 || c.waits[1] != 9*time.Minute {
		t.Errorf("second timer waits %v (timers %d), want 9m", c.waits, len(c.scheduled))
	}
}

func TestRebuildLimiter_ZeroIntervalNeverDefers(t *testing.T) {
	c := &fakeClock{t: time.Unix(1_000_000, 0)}
	l := c.limiter(0)
	runs := 0
	for i := 0; i < 5; i++ {
		if !l.Request(func() { runs++ }) {
			t.Fatal("interval 0 must always run at once")
		}
	}
	if runs != 5 || len(c.scheduled) != 0 {
		t.Errorf("runs=%d timers=%d, want 5 and 0", runs, len(c.scheduled))
	}
}
