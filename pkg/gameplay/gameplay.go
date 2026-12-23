// Package gameplay provides the optional ShardPilot Gameplay Layer for Go
// game servers: stateful per-player progressions (matches, rounds, levels,
// runs, quests, races, waves) and server-authoritative resource transactions
// over a core shardpilot.Client.
//
// Every call takes the player identifier as its first argument; callers own
// the returned Progression handles (for example, eight Progression handles for
// an eight-player match).
package gameplay

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	shardpilot "github.com/shardpilot/shardpilot-go"
	"github.com/shardpilot/shardpilot-go/internal/activetime"
)

const (
	maxKindLength   = 40
	maxStringRunes  = 128
	maxUint32Int64  = int64(math.MaxUint32)
	maxFiniteNumber = 1e308
	reservedPrefix  = "sp_"
	nilUUID         = "00000000-0000-0000-0000-000000000000"
)

// ClientOption configures a gameplay Client.
type ClientOption func(*Client)

// WithClock overrides the clock used to measure active progression duration
// and deferred start timestamps. If now is nil, time.Now is used.
func WithClock(now func() time.Time) ClientOption {
	return func(c *Client) {
		if now != nil {
			c.nowFn = now
			c.clock = activetime.New(now)
		}
	}
}

type pendingStart struct {
	prog        *Progression
	event       shardpilot.Event
	denialEpoch uint64
}

type failedStart struct {
	prog *Progression
	err  error
}

// Client wraps a core shardpilot.Client (configured with SourceBackend) to emit
// optional Gameplay Layer events (progression_start v2, progression_end v2,
// economy_tx v2).
// A nil Client or one wrapping a nil core client refuses calls with
// ErrClientNotInitialized without panicking.
type Client struct {
	core  *shardpilot.Client
	nowFn func() time.Time
	clock *activetime.Clock

	closing atomic.Bool

	pendingMu      sync.Mutex
	pendingStarts  []*pendingStart
	drainerRunning bool
	drainerStop    chan struct{}
	drainerDone    chan struct{}
}

// New constructs an optional Gameplay Layer client around an existing core
// shardpilot.Client.
func New(core *shardpilot.Client, opts ...ClientOption) *Client {
	c := &Client{
		core:  core,
		nowFn: time.Now,
		clock: activetime.New(time.Now),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

func (c *Client) nowUTC() time.Time {
	if c != nil && c.nowFn != nil {
		return c.nowFn().UTC()
	}
	return time.Now().UTC()
}

func (c *Client) requireBackendSource(eventName string) error {
	if c == nil || c.core == nil {
		return ErrClientNotInitialized
	}
	if c.closing.Load() {
		return shardpilot.ErrClosed
	}
	if src := c.core.Source(); src != shardpilot.SourceBackend {
		return fmt.Errorf("%w: %s v2 is pinned to source %q and this client is configured with source %q",
			shardpilot.ErrBackendSourceRequired, eventName, shardpilot.SourceBackend, src)
	}
	return nil
}

// Core returns the underlying shardpilot.Client, or nil if unset.
func (c *Client) Core() *shardpilot.Client {
	if c == nil {
		return nil
	}
	return c.core
}

// Flush drains any progression_start events that waited for queue room and
// flushes the underlying client, repeating as long as ctx allows (never capped
// at a fixed number of rounds).
func (c *Client) Flush(ctx context.Context) error {
	if c == nil || c.core == nil {
		return ErrClientNotInitialized
	}
	return c.drainAllPending(ctx)
}

// Close stops admitting new gameplay events, drains all accepted waiting
// progression_start events as long as ctx's deadline allows (never capped at a
// fixed number of rounds), and then closes the underlying shardpilot.Client.
func (c *Client) Close(ctx context.Context) error {
	if c == nil || c.core == nil {
		return ErrClientNotInitialized
	}
	c.pendingMu.Lock()
	c.closing.Store(true)
	stopCh := c.drainerStop
	doneCh := c.drainerDone
	if stopCh != nil {
		c.drainerStop = nil
		close(stopCh)
	}
	c.pendingMu.Unlock()

	if doneCh != nil {
		if ctx != nil {
			select {
			case <-doneCh:
			case <-ctx.Done():
			}
		} else {
			<-doneCh
		}
	}

	var drainErr error
	if c.hasPendingStarts() {
		drainErr = c.drainAllPending(ctx)
	}
	closeErr := c.core.Close(ctx)
	if drainErr != nil && closeErr != nil {
		if errors.Is(closeErr, drainErr) {
			return closeErr
		}
		return errors.Join(drainErr, closeErr)
	}
	if closeErr != nil {
		return closeErr
	}
	return drainErr
}

func (c *Client) drainAllPending(ctx context.Context) error {
	for {
		c.drainPendingStarts()
		if err := c.core.Flush(ctx); err != nil {
			return err
		}
		if !c.hasPendingStarts() {
			return nil
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if c.drainPendingStarts() {
			continue
		}
		if !c.hasPendingStarts() {
			return nil
		}
		if ctx == nil {
			return shardpilot.ErrQueueFull
		}
		timer := time.NewTimer(5 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func notifyFailedStarts(failed []failedStart) {
	for _, f := range failed {
		if f.prog != nil {
			f.prog.markStartFailed(f.err)
		}
	}
}

func (c *Client) ensureDrainerLocked() {
	if c.drainerRunning || c.closing.Load() {
		return
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	c.drainerRunning = true
	c.drainerStop = stop
	c.drainerDone = done
	go c.runPendingDrainer(stop, done)
}

func (c *Client) runPendingDrainer(stop, done chan struct{}) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			c.pendingMu.Lock()
			c.drainerRunning = false
			if c.drainerDone == done {
				c.drainerDone = nil
			}
			close(done)
			c.pendingMu.Unlock()
			return
		case <-ticker.C:
			c.pendingMu.Lock()
			var failed []failedStart
			if !c.closing.Load() && len(c.pendingStarts) > 0 {
				_, failed = c.drainPendingStartsLocked()
			}
			shouldExit := c.closing.Load() || len(c.pendingStarts) == 0
			if shouldExit {
				c.drainerRunning = false
				if c.drainerStop == stop {
					c.drainerStop = nil
				}
				if c.drainerDone == done {
					c.drainerDone = nil
				}
				close(done)
			}
			c.pendingMu.Unlock()
			notifyFailedStarts(failed)
			if shouldExit {
				return
			}
		}
	}
}

// drainPendingStarts attempts to enqueue waiting progression_start events in
// FIFO order, stopping at the first ErrQueueFull. It reports whether at least
// one entry was removed from the waiting list.
func (c *Client) drainPendingStarts() bool {
	if c == nil || c.core == nil {
		return false
	}
	c.pendingMu.Lock()
	progressed, failed := c.drainPendingStartsLocked()
	c.pendingMu.Unlock()
	notifyFailedStarts(failed)
	return progressed
}

func (c *Client) drainPendingStartsLocked() (bool, []failedStart) {
	if len(c.pendingStarts) == 0 {
		return false, nil
	}
	progressed := false
	var failed []failedStart
	for len(c.pendingStarts) > 0 {
		entry := c.pendingStarts[0]
		if c.core.ConsentDenialEpoch() != entry.denialEpoch {
			c.pendingStarts[0] = nil
			c.pendingStarts = c.pendingStarts[1:]
			progressed = true
			failed = append(failed, failedStart{prog: entry.prog, err: shardpilot.ErrConsentDenied})
			continue
		}
		err := c.core.Enqueue(entry.event)
		if errors.Is(err, shardpilot.ErrQueueFull) {
			break
		}
		c.pendingStarts[0] = nil
		c.pendingStarts = c.pendingStarts[1:]
		progressed = true
		if err != nil {
			failed = append(failed, failedStart{prog: entry.prog, err: err})
		}
	}
	if len(c.pendingStarts) == 0 {
		c.pendingStarts = nil
	}
	return progressed, failed
}

func (c *Client) hasPendingStarts() bool {
	if c == nil {
		return false
	}
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	return len(c.pendingStarts) > 0
}

func (c *Client) hasPendingStartFor(p *Progression) bool {
	if c == nil || p == nil {
		return false
	}
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	for _, entry := range c.pendingStarts {
		if entry.prog == p {
			return true
		}
	}
	return false
}

func (c *Client) enqueueOrDeferStart(p *Progression, event shardpilot.Event, denialEpoch uint64) error {
	c.pendingMu.Lock()
	_, failed := c.drainPendingStartsLocked()
	if c.closing.Load() {
		c.pendingMu.Unlock()
		notifyFailedStarts(failed)
		return shardpilot.ErrClosed
	}
	if len(c.pendingStarts) > 0 {
		if event.Timestamp.IsZero() {
			event.Timestamp = c.nowUTC()
		}
		if err := c.core.ValidateEvent(event); err != nil {
			c.pendingMu.Unlock()
			notifyFailedStarts(failed)
			return err
		}
		if c.core.ConsentDenialEpoch() != denialEpoch {
			c.pendingMu.Unlock()
			notifyFailedStarts(failed)
			return shardpilot.ErrConsentDenied
		}
		c.pendingStarts = append(c.pendingStarts, &pendingStart{
			prog:        p,
			event:       event,
			denialEpoch: denialEpoch,
		})
		c.ensureDrainerLocked()
		c.pendingMu.Unlock()
		notifyFailedStarts(failed)
		return nil
	}

	err := c.core.Enqueue(event)
	if errors.Is(err, shardpilot.ErrQueueFull) {
		if c.core.ConsentDenialEpoch() != denialEpoch {
			c.pendingMu.Unlock()
			notifyFailedStarts(failed)
			return shardpilot.ErrConsentDenied
		}
		if event.Timestamp.IsZero() {
			event.Timestamp = c.nowUTC()
		}
		c.pendingStarts = append(c.pendingStarts, &pendingStart{
			prog:        p,
			event:       event,
			denialEpoch: denialEpoch,
		})
		c.ensureDrainerLocked()
		c.pendingMu.Unlock()
		notifyFailedStarts(failed)
		return nil
	}
	c.pendingMu.Unlock()
	notifyFailedStarts(failed)
	return err
}

// OnBackground pauses active duration timing on this gameplay client until
// OnForeground is called. Safe on nil receivers and idempotent.
func (c *Client) OnBackground() {
	if c == nil || c.clock == nil {
		return
	}
	c.clock.Pause()
}

// OnForeground resumes active duration timing after OnBackground. Safe on nil
// receivers and idempotent.
func (c *Client) OnForeground() {
	if c == nil || c.clock == nil {
		return
	}
	c.clock.Resume()
}

func (c *Client) activeNow() time.Duration {
	if c == nil || c.clock == nil {
		return 0
	}
	return c.clock.ActiveNow()
}

// Int64 returns a pointer to v for optional integer fields such as Index,
// Attempt, or DurationMS.
func Int64(v int64) *int64 {
	return &v
}

// Float64 returns a pointer to v for optional float fields such as Score or
// BalanceAfter.
func Float64(v float64) *float64 {
	return &v
}

// isValidKind checks ^[a-z_]{1,40}$ (ASCII lowercase letters and underscore
// only; digits and uppercase letters are refused).
func isValidKind(kind string) bool {
	if len(kind) < 1 || len(kind) > maxKindLength {
		return false
	}
	for i := 0; i < len(kind); i++ {
		ch := kind[i]
		if !((ch >= 'a' && ch <= 'z') || ch == '_') {
			return false
		}
	}
	return true
}

// isValidUUID checks the canonical 36-character RFC UUID form and rejects the
// nil UUID (00000000-0000-0000-0000-000000000000).
func isValidUUID(s string) bool {
	if len(s) != 36 || s == nilUUID {
		return false
	}
	for i := 0; i < 36; i++ {
		ch := s[i]
		switch i {
		case 8, 13, 18, 23:
			if ch != '-' {
				return false
			}
		default:
			isHex := (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F')
			if !isHex {
				return false
			}
		}
	}
	return true
}

func validStringLen(s string, maxRunes int) bool {
	n := utf8.RuneCountInString(s)
	return n >= 1 && n <= maxRunes
}

func isFiniteBounded(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && math.Abs(v) <= maxFiniteNumber
}

func validateCustomProps(props map[string]any) error {
	for k := range props {
		if strings.HasPrefix(k, reservedPrefix) {
			return fmt.Errorf("%w: key %q", ErrReservedPropPrefix, k)
		}
	}
	return nil
}

func copyProps(in map[string]any, extraCap int) map[string]any {
	out := make(map[string]any, len(in)+extraCap)
	for k, v := range in {
		out[k] = v
	}
	return out
}
