package gameplay

import (
	"fmt"
	"strings"
	"sync"
	"time"

	shardpilot "github.com/shardpilot/shardpilot-go"
	"github.com/shardpilot/shardpilot-go/internal/corehook"
	"github.com/shardpilot/shardpilot-go/internal/uuidv7"
)

const (
	eventProgressionStart        = "progression_start"
	eventProgressionEnd          = "progression_end"
	serverProgressionSchemaVer   = 2
	maxSafeServerProgressionTime = int64(1<<62 - 1)
)

// Result is the mandatory terminal outcome passed to Progression.Finish.
// There is no default result.
type Result string

const (
	ResultSuccess   Result = "success"
	ResultFailure   Result = "failure"
	ResultDraw      Result = "draw"
	ResultAbandoned Result = "abandoned"
	ResultEnded     Result = "ended"
)

func isValidResult(r Result) bool {
	switch r {
	case ResultSuccess, ResultFailure, ResultDraw, ResultAbandoned, ResultEnded:
		return true
	default:
		return false
	}
}

// StartOptions configures Client.StartProgression.
type StartOptions struct {
	Index           *int64
	Attempt         *int64
	Mode            string
	UUID            string
	Parent          *Progression
	ParentID        string
	Props           map[string]any
	AnonymousID     string
	SessionID       string
	SessionSequence int64
	EventID         string
	Timestamp       time.Time
}

// RestoreOptions configures Client.RestoreProgression.
type RestoreOptions struct {
	Index       *int64
	Attempt     *int64
	Mode        string
	Parent      *Progression
	ParentID    string
	ElapsedMS   int64
	AnonymousID string
	SessionID   string
}

// FinishOptions configures Progression.Finish.
type FinishOptions struct {
	Score      *float64
	Reason     string
	DurationMS *int64
	Props      map[string]any
	EventID    string
	Timestamp  time.Time
}

// Progression represents one player's open or finished progression (a match,
// round, level, run, quest, race, wave, or any studio-defined unit).
//
// StartProgression and RestoreProgression always return a non-nil Progression.
// When creation was refused, Valid returns false, Err returns the refusal
// error, and Finish / Reopen refuse with that same error.
//
// Callers own Progression handles; dropping an open Progression sends no end
// event. A Progression ends via Finish and may be continued via Reopen (which
// increments continues and resumes active timing without counting the paused
// interval between Finish and Reopen).
//
// Withdrawing analytics consent empties every Progression that exists at that
// moment: from then on Finish and Reopen refuse with shardpilot.ErrConsentDenied,
// also after consent is granted again.
type Progression struct {
	client     *Client
	refusedErr error

	player     string
	id         string
	kind       string
	name       string
	hasIndex   bool
	index      int64
	hasAttempt bool
	attempt    int64
	mode       string
	parentID   string

	anonymousID string
	sessionID   string
	// began is the receipt of the start event, or stands for it after a restore.
	// Every later event of the progression is admitted after it.
	began corehook.Receipt

	mu           sync.Mutex
	accumulated  time.Duration
	segmentStart time.Duration
	ended        bool
	continues    int64
}

func refusedProgression(err error) *Progression {
	return &Progression{refusedErr: err}
}

// emptied reports whether consent was withdrawn since p was started or restored.
// A denial moves the client on from that generation for good.
func (p *Progression) emptied() bool {
	epoch, _ := corehook.State(p.client.core)
	return epoch != p.began.Epoch
}

// elapsedLocked is the active duration so far; p.mu is held.
func (p *Progression) elapsedLocked() time.Duration {
	if p.ended {
		return p.accumulated
	}
	return p.accumulated + max(p.client.activeNow()-p.segmentStart, 0)
}

// Valid reports whether this Progression handle is usable (not nil and not
// refused at creation).
func (p *Progression) Valid() bool {
	return p != nil && p.refusedErr == nil && p.client != nil && p.client.core != nil
}

// Err returns the refusal error if StartProgression or RestoreProgression was
// refused, ErrClientNotInitialized on a nil receiver, or nil on a valid handle.
func (p *Progression) Err() error {
	if p == nil {
		return ErrClientNotInitialized
	}
	return p.refusedErr
}

// ID returns the progression's stable UUID, or "" on a nil or refused handle.
func (p *Progression) ID() string {
	if !p.Valid() {
		return ""
	}
	return p.id
}

// Player returns the player identifier bound to this progression.
func (p *Progression) Player() string {
	if !p.Valid() {
		return ""
	}
	return p.player
}

// Kind returns the progression's kind, or "" on a nil or refused handle.
func (p *Progression) Kind() string {
	if !p.Valid() {
		return ""
	}
	return p.kind
}

// Name returns the progression's name, or "" when omitted or refused.
func (p *Progression) Name() string {
	if !p.Valid() {
		return ""
	}
	return p.name
}

// Mode returns the progression's mode, or "" when omitted or refused.
func (p *Progression) Mode() string {
	if !p.Valid() {
		return ""
	}
	return p.mode
}

// ParentID returns the parent progression UUID, or "" when top-level or refused.
func (p *Progression) ParentID() string {
	if !p.Valid() {
		return ""
	}
	return p.parentID
}

// Ended reports whether this progression is currently in the finished state.
func (p *Progression) Ended() bool {
	if !p.Valid() {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.ended
}

// Continues returns the number of times Reopen has succeeded on this handle.
func (p *Progression) Continues() int64 {
	if !p.Valid() {
		return 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.continues
}

// ElapsedMS returns the active duration accumulated for this progression in
// milliseconds. While finished, ElapsedMS remains frozen at the value recorded
// when Finish ran; time spent closed between Finish and Reopen is never counted.
func (p *Progression) ElapsedMS() int64 {
	if !p.Valid() {
		return 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.elapsedLocked().Milliseconds()
}

// StartProgression opens a new progression for player and enqueues
// progression_start (schema_version 2). It never returns nil: on validation or
// enqueue failure it returns a refused Progression whose Err() explains why.
//
// A full queue does not refuse a start: its event waits in memory and is sent, as
// it was at this call, once there is room. Until then Finish of this progression,
// and Earn and Spend that name it, are refused with shardpilot.ErrQueueFull, so
// its start always goes first. As many starts wait as the queue holds events, and
// at least 1000; past that a start is refused with the same error.
func (c *Client) StartProgression(player, kind, name string, opts *StartOptions) *Progression {
	if err := c.requireBackendSource(eventProgressionStart); err != nil {
		return refusedProgression(err)
	}
	if !isValidKind(kind) {
		return refusedProgression(fmt.Errorf("%w: got %q", ErrInvalidKind, kind))
	}

	trimmedName, err := validateOptionalString(name, ErrInvalidName)
	if err != nil {
		return refusedProgression(err)
	}

	var cfg StartOptions
	if opts != nil {
		cfg = *opts
	}

	if cfg.Index != nil && (*cfg.Index < 0 || *cfg.Index > maxUint32Int64) {
		return refusedProgression(fmt.Errorf("%w: got %d", ErrInvalidIndex, *cfg.Index))
	}
	if cfg.Attempt != nil && (*cfg.Attempt < 1 || *cfg.Attempt > maxUint32Int64) {
		return refusedProgression(fmt.Errorf("%w: got %d", ErrInvalidAttempt, *cfg.Attempt))
	}

	mode, err := validateOptionalString(cfg.Mode, ErrInvalidMode)
	if err != nil {
		return refusedProgression(err)
	}

	var id string
	if cfg.UUID != "" {
		trimmed := strings.TrimSpace(cfg.UUID)
		if !isValidUUID(trimmed) {
			return refusedProgression(fmt.Errorf("%w: got %q", ErrInvalidUUID, cfg.UUID))
		}
		id = trimmed
	} else {
		generated, genErr := uuidv7.New()
		if genErr != nil {
			return refusedProgression(fmt.Errorf("%w: generate uuid: %v", ErrInvalidUUID, genErr))
		}
		id = generated
	}

	parentID, err := resolveParentID(cfg.Parent, cfg.ParentID)
	if err != nil {
		return refusedProgression(err)
	}
	if err := validateCustomProps(cfg.Props); err != nil {
		return refusedProgression(err)
	}

	p := &Progression{
		client:       c,
		player:       strings.TrimSpace(player),
		id:           id,
		kind:         kind,
		name:         trimmedName,
		hasIndex:     cfg.Index != nil,
		hasAttempt:   cfg.Attempt != nil,
		mode:         mode,
		parentID:     parentID,
		anonymousID:  strings.TrimSpace(cfg.AnonymousID),
		sessionID:    strings.TrimSpace(cfg.SessionID),
		segmentStart: c.activeNow(),
	}
	if cfg.Index != nil {
		p.index = *cfg.Index
	}
	if cfg.Attempt != nil {
		p.attempt = *cfg.Attempt
	}

	props := copyProps(cfg.Props, 7)
	p.stampStartProps(props)
	delete(props, "late")

	version := serverProgressionSchemaVer
	p.began, err = corehook.Enqueue(c.core, shardpilot.Event{
		ID:              cfg.EventID,
		Name:            eventProgressionStart,
		SchemaVersion:   &version,
		Timestamp:       cfg.Timestamp,
		UserID:          p.player,
		AnonymousID:     p.anonymousID,
		SessionID:       p.sessionID,
		SessionSequence: cfg.SessionSequence,
		Props:           props,
	}, corehook.Admission{Wait: true})
	if err != nil {
		return refusedProgression(err)
	}
	return p
}

// RestoreProgression resumes a progression after a server restart without
// emitting progression_start. It never returns nil: on validation failure, and
// while analytics consent is denied, it returns a refused Progression whose Err()
// explains why. One refused for consent stays refused after a later grant.
func (c *Client) RestoreProgression(player, id, kind, name string, opts *RestoreOptions) *Progression {
	if err := c.requireBackendSource(eventProgressionEnd); err != nil {
		return refusedProgression(err)
	}
	trimmedID := strings.TrimSpace(id)
	if !isValidUUID(trimmedID) {
		return refusedProgression(fmt.Errorf("%w: got %q", ErrInvalidUUID, id))
	}
	if !isValidKind(kind) {
		return refusedProgression(fmt.Errorf("%w: got %q", ErrInvalidKind, kind))
	}

	trimmedName, err := validateOptionalString(name, ErrInvalidName)
	if err != nil {
		return refusedProgression(err)
	}

	var cfg RestoreOptions
	if opts != nil {
		cfg = *opts
	}

	if cfg.Index != nil && (*cfg.Index < 0 || *cfg.Index > maxUint32Int64) {
		return refusedProgression(fmt.Errorf("%w: got %d", ErrInvalidIndex, *cfg.Index))
	}
	if cfg.Attempt != nil && (*cfg.Attempt < 1 || *cfg.Attempt > maxUint32Int64) {
		return refusedProgression(fmt.Errorf("%w: got %d", ErrInvalidAttempt, *cfg.Attempt))
	}
	mode, err := validateOptionalString(cfg.Mode, ErrInvalidMode)
	if err != nil {
		return refusedProgression(err)
	}
	parentID, err := resolveParentID(cfg.Parent, cfg.ParentID)
	if err != nil {
		return refusedProgression(err)
	}
	if cfg.ElapsedMS < 0 || cfg.ElapsedMS > maxSafeServerProgressionTime/int64(time.Millisecond) {
		return refusedProgression(fmt.Errorf("%w: got %d", ErrInvalidElapsedMS, cfg.ElapsedMS))
	}

	epoch, refusal := corehook.State(c.core)
	if refusal != nil {
		return refusedProgression(refusal)
	}
	p := &Progression{
		client:       c,
		player:       strings.TrimSpace(player),
		id:           trimmedID,
		kind:         kind,
		name:         trimmedName,
		hasIndex:     cfg.Index != nil,
		hasAttempt:   cfg.Attempt != nil,
		mode:         mode,
		parentID:     parentID,
		anonymousID:  strings.TrimSpace(cfg.AnonymousID),
		sessionID:    strings.TrimSpace(cfg.SessionID),
		began:        corehook.Receipt{Epoch: epoch},
		accumulated:  time.Duration(cfg.ElapsedMS) * time.Millisecond,
		segmentStart: c.activeNow(),
	}
	if cfg.Index != nil {
		p.index = *cfg.Index
	}
	if cfg.Attempt != nil {
		p.attempt = *cfg.Attempt
	}
	return p
}

// Finish ends this progression with an explicit result (success, failure, draw,
// abandoned, or ended) and enqueues progression_end (schema_version 2).
//
// All typed start fields are repeated on progression_end; start's custom props
// are not repeated. Calling Finish again without Reopen returns ErrAlreadyEnded.
// A refused Finish, with shardpilot.ErrQueueFull for example, leaves the
// progression open with its clock running, and may be called again.
func (p *Progression) Finish(result Result, opts *FinishOptions) error {
	if p == nil {
		return ErrClientNotInitialized
	}
	if p.refusedErr != nil {
		return p.refusedErr
	}
	if err := p.client.requireBackendSource(eventProgressionEnd); err != nil {
		return err
	}
	if !isValidResult(result) {
		return fmt.Errorf("%w: got %q", ErrInvalidResult, result)
	}

	var cfg FinishOptions
	if opts != nil {
		cfg = *opts
	}
	if cfg.Score != nil && !isFiniteBounded(*cfg.Score) {
		return fmt.Errorf("%w: got %v", ErrInvalidScore, *cfg.Score)
	}
	reason, err := validateOptionalString(cfg.Reason, ErrInvalidReason)
	if err != nil {
		return err
	}
	if cfg.DurationMS != nil && *cfg.DurationMS < 0 {
		return fmt.Errorf("%w: got %d", ErrInvalidDurationMS, *cfg.DurationMS)
	}
	if err := validateCustomProps(cfg.Props); err != nil {
		return err
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.emptied() {
		return shardpilot.ErrConsentDenied
	}
	if p.ended {
		return ErrAlreadyEnded
	}

	elapsed := p.elapsedLocked()
	durationMS := elapsed.Milliseconds()
	if cfg.DurationMS != nil {
		durationMS = *cfg.DurationMS
	}

	props := copyProps(cfg.Props, 12)
	p.stampStartProps(props)
	props["result"] = string(result)
	props["duration_ms"] = durationMS
	if cfg.Score != nil {
		props["score"] = *cfg.Score
	} else {
		delete(props, "score")
	}
	if reason != "" {
		props["reason"] = reason
	} else {
		delete(props, "reason")
	}
	if p.continues > 0 {
		props["continues"] = p.continues
	} else {
		delete(props, "continues")
	}
	delete(props, "late")

	version := serverProgressionSchemaVer
	if _, err := corehook.Enqueue(p.client.core, shardpilot.Event{
		ID:            cfg.EventID,
		Name:          eventProgressionEnd,
		SchemaVersion: &version,
		Timestamp:     cfg.Timestamp,
		UserID:        p.player,
		AnonymousID:   p.anonymousID,
		SessionID:     p.sessionID,
		Props:         props,
	}, corehook.Admission{After: &p.began}); err != nil {
		return err
	}

	p.accumulated = elapsed
	p.ended = true
	return nil
}

// Reopen resumes a finished progression (for example, after a continue/revive
// inside the same attempt). It increments continues and restarts active timing
// so the interval spent closed counts nowhere. Calling Reopen on an open
// progression returns ErrNotEnded.
func (p *Progression) Reopen() error {
	if p == nil {
		return ErrClientNotInitialized
	}
	if p.refusedErr != nil {
		return p.refusedErr
	}
	if err := p.client.requireBackendSource(eventProgressionEnd); err != nil {
		return err
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	epoch, refusal := corehook.State(p.client.core)
	if epoch != p.began.Epoch {
		return shardpilot.ErrConsentDenied
	}
	if refusal != nil {
		return refusal
	}
	if !p.ended {
		return ErrNotEnded
	}

	p.ended = false
	p.continues++
	p.segmentStart = p.client.activeNow()
	return nil
}

func (p *Progression) stampStartProps(props map[string]any) {
	props["progression_id"] = p.id
	props["kind"] = p.kind
	if p.name != "" {
		props["name"] = p.name
	} else {
		delete(props, "name")
	}
	if p.hasIndex {
		props["index"] = p.index
	} else {
		delete(props, "index")
	}
	if p.hasAttempt {
		props["attempt"] = p.attempt
	} else {
		delete(props, "attempt")
	}
	if p.mode != "" {
		props["mode"] = p.mode
	} else {
		delete(props, "mode")
	}
	if p.parentID != "" {
		props["parent_id"] = p.parentID
	} else {
		delete(props, "parent_id")
	}
}

func validateOptionalString(raw string, errSentinel error) (string, error) {
	if raw == "" {
		return "", nil
	}
	trimmed := strings.TrimSpace(raw)
	if !validStringLen(trimmed, maxStringRunes) {
		return "", fmt.Errorf("%w: length must be 1..%d", errSentinel, maxStringRunes)
	}
	return trimmed, nil
}

func resolveParentID(parent *Progression, parentID string) (string, error) {
	if parent != nil {
		if !parent.Valid() {
			return "", fmt.Errorf("%w: parent progression is invalid", ErrInvalidParentID)
		}
		if parent.emptied() {
			return "", shardpilot.ErrConsentDenied
		}
		return parent.ID(), nil
	}
	if parentID == "" {
		return "", nil
	}
	trimmed := strings.TrimSpace(parentID)
	if !isValidUUID(trimmed) {
		return "", fmt.Errorf("%w: got %q", ErrInvalidParentID, parentID)
	}
	return trimmed, nil
}
