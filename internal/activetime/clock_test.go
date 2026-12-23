package activetime

import (
	"sync"
	"testing"
	"time"
)

type fakeNow struct {
	mu sync.Mutex
	t  time.Time
}

func (f *fakeNow) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.t
}

func (f *fakeNow) Advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.t = f.t.Add(d)
}

func TestClockExcludesPausedTimeAndSupportsConcurrentMarks(t *testing.T) {
	fn := &fakeNow{t: time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)}
	clk := New(fn.Now)

	startA := clk.ActiveNow()
	fn.Advance(4200 * time.Millisecond)

	clk.Pause()
	if !clk.IsPaused() {
		t.Fatal("expected paused after Pause")
	}
	// Idempotent second Pause must not double-add.
	clk.Pause()
	fn.Advance(5000 * time.Millisecond)

	// Mark taken while paused starts accruing only once resumed.
	startWhilePaused := clk.ActiveNow()
	fn.Advance(2500 * time.Millisecond)

	clk.Resume()
	if clk.IsPaused() {
		t.Fatal("expected active after Resume")
	}
	// Idempotent second Resume must not lose the time before it.
	fn.Advance(800 * time.Millisecond)
	clk.Resume()
	fn.Advance(1000 * time.Millisecond)

	end := clk.ActiveNow()
	if got := ElapsedMS(0, startA, end, 0); got != 6000 {
		t.Fatalf("startA elapsed = %d ms, want 6000", got)
	}
	if got := ElapsedMS(0, startWhilePaused, end, 0); got != 1800 {
		t.Fatalf("startWhilePaused elapsed = %d ms, want 1800", got)
	}
	// Resumed base elapsed adds onto active delta.
	if got := ElapsedMS(15*time.Second, startWhilePaused, end, 0); got != 16800 {
		t.Fatalf("resumed elapsed = %d ms, want 16800", got)
	}
}

func TestClockClampsBackwardJumpAndNilReceiver(t *testing.T) {
	fn := &fakeNow{t: time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)}
	clk := New(fn.Now)
	mark := clk.ActiveNow()
	fn.Advance(-10 * time.Second)
	if got := ElapsedMS(0, mark, clk.ActiveNow(), 0); got != 0 {
		t.Fatalf("backward clock elapsed = %d, want 0", got)
	}
	var nilClock *Clock
	nilClock.Pause()
	nilClock.Resume()
	if nilClock.ActiveNow() != 0 || nilClock.IsPaused() {
		t.Fatal("nil clock must return zero/false safely")
	}
}

func TestClockNeverFallsWhenSetBack(t *testing.T) {
	fn := &fakeNow{t: time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)}
	clk := New(fn.Now)
	for i, step := range []struct {
		advance time.Duration
		after   func()
		want    time.Duration
	}{
		{10 * time.Second, nil, 10 * time.Second},
		// Set back: nothing is taken away, and time goes on from here.
		{-5 * time.Second, nil, 10 * time.Second},
		{2 * time.Second, nil, 12 * time.Second},
		// Set back right before a pause and during it.
		{-time.Hour, clk.Pause, 12 * time.Second},
		{-time.Hour, clk.Resume, 12 * time.Second},
		{3 * time.Second, nil, 15 * time.Second},
	} {
		fn.Advance(step.advance)
		if step.after != nil {
			step.after()
		}
		if got := clk.ActiveNow(); got != step.want {
			t.Fatalf("step %d: active time = %v, want %v", i, got, step.want)
		}
	}
}

func TestClockZeroAllocsOnSteadyPath(t *testing.T) {
	fn := &fakeNow{t: time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)}
	clk := New(fn.Now)
	allocs := testing.AllocsPerRun(100, func() {
		_ = clk.ActiveNow()
		clk.Pause()
		clk.Resume()
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/run, got %v", allocs)
	}
}

func TestClockConcurrentRaceSafety(t *testing.T) {
	fn := &fakeNow{t: time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)}
	clk := New(fn.Now)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				fn.Advance(time.Millisecond)
				_ = clk.ActiveNow()
				if j%3 == 0 {
					clk.Pause()
				} else {
					clk.Resume()
				}
			}
		}()
	}
	wg.Wait()
}
