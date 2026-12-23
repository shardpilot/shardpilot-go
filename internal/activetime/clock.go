// Package activetime measures cumulative active foreground duration without
// background intervals, per-frame ticks, or per-object registries.
package activetime

import (
	"sync"
	"time"
)

// Clock accumulates active foreground duration while ignoring intervals spent
// paused (backgrounded). Callers record a start mark with ActiveNow and later
// compute elapsed active time by subtracting the start mark from a newer
// ActiveNow reading.
type Clock struct {
	mu           sync.Mutex
	now          func() time.Time
	initialized  bool
	backgrounded bool
	activeTotal  time.Duration
	resumedAt    time.Time
}

// New returns an active-time clock backed by now. If now is nil, time.Now is
// used.
func New(now func() time.Time) *Clock {
	if now == nil {
		now = time.Now
	}
	return &Clock{
		now:         now,
		initialized: true,
		resumedAt:   now(),
	}
}

func (c *Clock) currentNowLocked() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *Clock) ensureInitLocked(t time.Time) {
	if !c.initialized {
		c.initialized = true
		c.resumedAt = t
	}
}

// ActiveNow returns the cumulative active foreground duration elapsed on this
// clock. Backward wall-clock jumps are clamped to zero so active time is
// monotonic non-decreasing.
func (c *Clock) ActiveNow() time.Duration {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.currentNowLocked()
	c.ensureInitLocked(t)
	if c.backgrounded {
		return c.activeTotal
	}
	if delta := t.Sub(c.resumedAt); delta > 0 {
		return c.activeTotal + delta
	}
	return c.activeTotal
}

// Pause freezes active-time accumulation until Resume is called. Calling Pause
// while already paused is a no-op.
func (c *Clock) Pause() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.currentNowLocked()
	c.ensureInitLocked(t)
	if c.backgrounded {
		return
	}
	if delta := t.Sub(c.resumedAt); delta > 0 {
		c.activeTotal += delta
	}
	c.backgrounded = true
}

// Resume restarts active-time accumulation after Pause. Calling Resume while
// already active is a no-op.
func (c *Clock) Resume() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.currentNowLocked()
	c.ensureInitLocked(t)
	if !c.backgrounded {
		return
	}
	c.resumedAt = t
	c.backgrounded = false
}

// IsPaused reports whether active-time accumulation is currently paused.
func (c *Clock) IsPaused() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.backgrounded
}

// ElapsedMS computes non-negative active milliseconds from base plus the delta
// between startMark and endMark, clamped to [0, maxMS].
func ElapsedMS(base, startMark, endMark time.Duration, maxMS int64) int64 {
	total := base
	if delta := endMark - startMark; delta > 0 {
		total += delta
	}
	if total < 0 {
		return 0
	}
	ms := total.Milliseconds()
	if ms < 0 {
		return 0
	}
	if maxMS > 0 && ms > maxMS {
		return maxMS
	}
	return ms
}
