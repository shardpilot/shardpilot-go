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
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	shardpilot "github.com/shardpilot/shardpilot-go"
	"github.com/shardpilot/shardpilot-go/internal/activetime"
	"github.com/shardpilot/shardpilot-go/internal/corehook"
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

// WithClock overrides the clock used to measure active progression duration. If
// now is nil, time.Now is used.
func WithClock(now func() time.Time) ClientOption {
	return func(c *Client) {
		if now != nil {
			c.clock = activetime.New(now)
		}
	}
}

// Client wraps a core shardpilot.Client (configured with SourceBackend) to emit
// optional Gameplay Layer events (progression_start v2, progression_end v2,
// economy_tx v2).
// A nil Client or one wrapping a nil core client refuses calls with
// ErrClientNotInitialized without panicking.
//
// A call that answers without an error means that its event will be sent, unless
// consent is withdrawn or Close runs out of time first; a refused call changes
// nothing. Accepted events live in the core client, so a Client runs no goroutine
// of its own.
type Client struct {
	core  *shardpilot.Client
	clock *activetime.Clock
}

// New constructs an optional Gameplay Layer client around an existing core
// shardpilot.Client.
func New(core *shardpilot.Client, opts ...ClientOption) *Client {
	c := &Client{
		core:  core,
		clock: activetime.New(time.Now),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

func (c *Client) requireBackendSource(eventName string) error {
	if c == nil || c.core == nil {
		return ErrClientNotInitialized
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

// Flush flushes the underlying client: every accepted event, including each
// progression_start that waits for room in the queue. A failed Flush loses
// nothing that another attempt could still deliver.
func (c *Client) Flush(ctx context.Context) error {
	if c == nil || c.core == nil {
		return ErrClientNotInitialized
	}
	return c.core.Flush(ctx)
}

// Close stops admitting events, sends what was accepted and closes the
// underlying shardpilot.Client.
//
// A delivery that fails for a reason another attempt can cure, such as a 503 or a
// refused connection, is repeated for as long as ctx's deadline allows, at the
// pace the server asks for with Retry-After. Without a deadline the first such
// failure ends the attempts, so pass a context that has one. An error means
// that accepted events may not have been delivered: a batch that was refused for
// good is reported even when the later attempts succeed.
//
// A ctx that has already ended only stops new events. Call Close again with a
// live one to send the accepted events and stop the client.
func (c *Client) Close(ctx context.Context) error {
	if c == nil || c.core == nil {
		return ErrClientNotInitialized
	}
	return corehook.Close(ctx, c.core)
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

// encodeProps returns the caller's own properties as an event carries them, with
// room for extra typed keys, or the reason to refuse them.
//
// It is the only place that runs the JSON form of a caller's value, and no lock of
// this package may be held around it: a MarshalJSON can read the progression, or
// take a lock that the game holds while it calls the progression. The event gets
// the resulting bytes, so a value that has no JSON form (NaN, a channel, a cycle)
// refuses the call instead of losing an event that was accepted.
func encodeProps(props map[string]any, extra int) (map[string]any, error) {
	for key := range props {
		if strings.HasPrefix(key, reservedPrefix) {
			return nil, fmt.Errorf("%w: key %q", ErrReservedPropPrefix, key)
		}
	}
	out := make(map[string]any, len(props)+extra)
	for key, value := range props {
		switch value.(type) {
		case nil, bool, string, int, int32, int64:
			out[key] = value
			continue
		}
		raw, err := json.Marshal(value)
		if err != nil {
			return nil, fmt.Errorf("%w: key %q: %v", ErrInvalidProps, key, err)
		}
		out[key] = json.RawMessage(raw)
	}
	return out, nil
}
