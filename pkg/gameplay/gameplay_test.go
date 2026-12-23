package gameplay_test

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	shardpilot "github.com/shardpilot/shardpilot-go"
	"github.com/shardpilot/shardpilot-go/pkg/gameplay"
)

type capturedWireEvent struct {
	EventID       string         `json:"event_id"`
	EventName     string         `json:"event_name"`
	EventTS       string         `json:"event_ts"`
	SchemaVersion int            `json:"schema_version"`
	Source        string         `json:"source"`
	UserID        string         `json:"user_id"`
	SessionID     string         `json:"session_id"`
	Props         map[string]any `json:"props"`
}

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type gameplayHarness struct {
	t           *testing.T
	clock       *fakeClock
	core        *shardpilot.Client
	gp          *gameplay.Client
	batchSize   int
	mu          sync.Mutex
	events      []capturedWireEvent
	gate        chan struct{}
	reqHeld     chan struct{}
	reqHeldOnce sync.Once
}

func newGameplayHarness(t *testing.T) *gameplayHarness {
	t.Helper()
	return newGameplayHarnessWithBuffer(t, 100, 500, false)
}

func newGameplayHarnessWithBuffer(t *testing.T, batchSize, bufferSize int, gated bool) *gameplayHarness {
	t.Helper()

	h := &gameplayHarness{
		t:         t,
		clock:     newFakeClock(time.Date(2026, time.June, 15, 12, 0, 0, 0, time.UTC)),
		batchSize: batchSize,
	}
	if gated {
		h.gate = make(chan struct{})
		h.reqHeld = make(chan struct{})
	}
	releaseGate := func() {
		h.mu.Lock()
		g := h.gate
		h.gate = nil
		h.mu.Unlock()
		if g != nil {
			close(g)
		}
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/events:batch" {
			http.Error(w, "unexpected endpoint", http.StatusNotFound)
			return
		}
		var reader io.Reader = r.Body
		if r.Header.Get("Content-Encoding") == "gzip" {
			gz, gzErr := gzip.NewReader(r.Body)
			if gzErr != nil {
				http.Error(w, "gzip open failed", http.StatusBadRequest)
				return
			}
			defer gz.Close()
			reader = gz
		}
		body, err := io.ReadAll(reader)
		if err != nil {
			http.Error(w, "read failed", http.StatusInternalServerError)
			return
		}
		var batch struct {
			Events []capturedWireEvent `json:"events"`
		}
		if err := json.Unmarshal(body, &batch); err != nil {
			http.Error(w, "decode failed", http.StatusBadRequest)
			return
		}
		if len(batch.Events) == 0 {
			http.Error(w, "empty batch", http.StatusBadRequest)
			return
		}

		h.mu.Lock()
		g := h.gate
		h.mu.Unlock()
		if g != nil {
			// Signal only after the batch request has been received, decoded,
			// and validated so callers prove the worker is genuinely held here.
			h.reqHeldOnce.Do(func() { close(h.reqHeld) })
			select {
			case <-g:
			case <-r.Context().Done():
				return
			}
		}

		h.mu.Lock()
		h.events = append(h.events, batch.Events...)
		h.mu.Unlock()

		statuses := make([]map[string]string, 0, len(batch.Events))
		for _, ev := range batch.Events {
			statuses = append(statuses, map[string]string{
				"event_id": ev.EventID,
				"status":   "accepted",
			})
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"accepted": len(batch.Events),
			"rejected": 0,
			"events":   statuses,
		})
	}))
	t.Cleanup(server.Close)

	core, err := shardpilot.NewClient(shardpilot.Config{
		IngestURL:                   server.URL,
		ServiceToken:                "test-service-token",
		WorkspaceKey:                "ws-test",
		AppKey:                      "app-test",
		EnvironmentKey:              "develop",
		Source:                      shardpilot.SourceBackend,
		FlushInterval:               time.Hour,
		BatchSize:                   batchSize,
		BufferSize:                  bufferSize,
		AllowInsecurePrivateNetwork: true,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() {
		releaseGate()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = core.Close(ctx)
	})

	h.core = core
	h.gp = gameplay.New(core, gameplay.WithClock(h.clock.Now))
	return h
}

func (h *gameplayHarness) flushAndDrain() []capturedWireEvent {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.core.Flush(ctx); err != nil {
		h.t.Fatalf("Flush: %v", err)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	out := append([]capturedWireEvent(nil), h.events...)
	h.events = nil
	return out
}

func TestProgressionLifecycleFinishReopenAndClockFreeze(t *testing.T) {
	t.Parallel()
	h := newGameplayHarness(t)

	p := h.gp.StartProgression("player_1", "level", "castle_01", &gameplay.StartOptions{
		Index:   gameplay.Int64(1),
		Attempt: gameplay.Int64(2),
		Mode:    "ranked",
		Props:   map[string]any{"biome": "snow", "kind": "spoofed_by_caller"},
	})
	if !p.Valid() || p.Err() != nil {
		t.Fatalf("StartProgression refused: %v", p.Err())
	}
	if p.ID() == "" || p.Player() != "player_1" || p.Kind() != "level" {
		t.Fatalf("unexpected handle metadata: id=%q player=%q kind=%q", p.ID(), p.Player(), p.Kind())
	}

	// Reopen on an open progression must be refused with not_ended.
	if err := p.Reopen(); gameplay.ErrorCode(err) != "not_ended" || !errors.Is(err, gameplay.ErrNotEnded) {
		t.Fatalf("Reopen on open handle = %v (code %q), want not_ended", err, gameplay.ErrorCode(err))
	}

	h.clock.Advance(30 * time.Second)
	if got := p.ElapsedMS(); got != 30000 {
		t.Fatalf("ElapsedMS while open = %d, want 30000", got)
	}

	// First Finish: failure, omits continues, does not repeat start custom props ("biome").
	if err := p.Finish(gameplay.ResultFailure, &gameplay.FinishOptions{
		Reason: "out_of_moves",
		Score:  gameplay.Float64(420),
		Props:  map[string]any{"moves_left": 0, "result": "spoofed"},
	}); err != nil {
		t.Fatalf("first Finish: %v", err)
	}
	if !p.Ended() {
		t.Fatal("expected Ended() == true after Finish")
	}

	// Second Finish without Reopen is refused with already_ended.
	if err := p.Finish(gameplay.ResultSuccess, nil); gameplay.ErrorCode(err) != "already_ended" {
		t.Fatalf("second Finish = %v (code %q), want already_ended", err, gameplay.ErrorCode(err))
	}

	// Time spent closed between Finish and Reopen must count nowhere.
	h.clock.Advance(10 * time.Minute)
	if got := p.ElapsedMS(); got != 30000 {
		t.Fatalf("ElapsedMS while closed = %d, want frozen at 30000", got)
	}

	// Reopen increments continues and restarts clock without counting the 10m pause.
	if err := p.Reopen(); err != nil {
		t.Fatalf("Reopen after Finish: %v", err)
	}
	if p.Ended() || p.Continues() != 1 {
		t.Fatalf("after Reopen: ended=%v continues=%d, want false and 1", p.Ended(), p.Continues())
	}

	h.clock.Advance(15 * time.Second)
	if got := p.ElapsedMS(); got != 45000 {
		t.Fatalf("ElapsedMS after Reopen + 15s = %d, want 45000", got)
	}

	if err := p.Finish(gameplay.ResultSuccess, &gameplay.FinishOptions{Score: gameplay.Float64(900)}); err != nil {
		t.Fatalf("second Finish after Reopen: %v", err)
	}

	events := h.flushAndDrain()
	if len(events) != 3 {
		t.Fatalf("emitted %d events, want 3 (start, first end, reopened end): %+v", len(events), events)
	}

	startEv, end1, end2 := events[0], events[1], events[2]
	if startEv.EventName != "progression_start" || startEv.SchemaVersion != 2 || startEv.UserID != "player_1" {
		t.Fatalf("unexpected start event: %+v", startEv)
	}
	if startEv.Props["kind"] != "level" || startEv.Props["biome"] != "snow" {
		t.Fatalf("start props must keep typed kind and own biome prop: %+v", startEv.Props)
	}

	if end1.EventName != "progression_end" || end1.SchemaVersion != 2 {
		t.Fatalf("unexpected first end event: %+v", end1)
	}
	if end1.Props["result"] != "failure" || end1.Props["duration_ms"] != float64(30000) || end1.Props["index"] != float64(1) || end1.Props["attempt"] != float64(2) || end1.Props["mode"] != "ranked" {
		t.Fatalf("first end missing expected typed fields: %+v", end1.Props)
	}
	if _, hasBiome := end1.Props["biome"]; hasBiome {
		t.Fatalf("start custom prop must NOT be repeated on progression_end: %+v", end1.Props)
	}
	if _, hasContinues := end1.Props["continues"]; hasContinues {
		t.Fatalf("first finish must omit continues: %+v", end1.Props)
	}

	if end2.EventName != "progression_end" || end2.SchemaVersion != 2 {
		t.Fatalf("unexpected second end event: %+v", end2)
	}
	if end2.Props["result"] != "success" || end2.Props["duration_ms"] != float64(45000) || end2.Props["continues"] != float64(1) {
		t.Fatalf("reopened end must carry result=success, duration_ms=45000, continues=1: %+v", end2.Props)
	}
}

func TestRestoreProgressionSendsNothingAndContinuesTiming(t *testing.T) {
	t.Parallel()
	h := newGameplayHarness(t)

	id := "4a7d9e2c-6b18-4f3a-9c52-8e1f0d3b7a11"
	p := h.gp.RestoreProgression("player_9", id, "quest", "escort_merchant", &gameplay.RestoreOptions{
		ElapsedMS: 20000,
		Index:     gameplay.Int64(3),
	})
	if !p.Valid() || p.ID() != id {
		t.Fatalf("RestoreProgression failed: valid=%v id=%q err=%v", p.Valid(), p.ID(), p.Err())
	}

	// Restore sends nothing.
	if evs := h.flushAndDrain(); len(evs) != 0 {
		t.Fatalf("RestoreProgression must send 0 events, got %+v", evs)
	}

	h.clock.Advance(12 * time.Second)
	if err := p.Finish(gameplay.ResultSuccess, nil); err != nil {
		t.Fatalf("Finish restored progression: %v", err)
	}

	evs := h.flushAndDrain()
	if len(evs) != 1 || evs[0].EventName != "progression_end" || evs[0].Props["duration_ms"] != float64(32000) || evs[0].Props["progression_id"] != id {
		t.Fatalf("unexpected restored progression_end: %+v", evs)
	}
}

func TestStartAndRestoreNeverReturnNilOnRefusal(t *testing.T) {
	t.Parallel()
	h := newGameplayHarness(t)

	cases := []struct {
		name     string
		build    func() *gameplay.Progression
		wantCode string
	}{
		{
			name:     "nil_client",
			build:    func() *gameplay.Progression { var c *gameplay.Client; return c.StartProgression("p", "level", "", nil) },
			wantCode: "client_not_initialized",
		},
		{
			name:     "kind_with_digits",
			build:    func() *gameplay.Progression { return h.gp.StartProgression("p", "level_12", "", nil) },
			wantCode: "invalid_kind",
		},
		{
			name:     "kind_uppercase",
			build:    func() *gameplay.Progression { return h.gp.StartProgression("p", "Level", "", nil) },
			wantCode: "invalid_kind",
		},
		{
			name: "non_uuid",
			build: func() *gameplay.Progression {
				return h.gp.StartProgression("p", "level", "", &gameplay.StartOptions{UUID: "not-a-uuid"})
			},
			wantCode: "invalid_uuid",
		},
		{
			name: "nil_uuid",
			build: func() *gameplay.Progression {
				return h.gp.StartProgression("p", "level", "", &gameplay.StartOptions{UUID: "00000000-0000-0000-0000-000000000000"})
			},
			wantCode: "invalid_uuid",
		},
		{
			name: "reserved_sp_prefix",
			build: func() *gameplay.Progression {
				return h.gp.StartProgression("p", "level", "", &gameplay.StartOptions{Props: map[string]any{"sp_internal": 1}})
			},
			wantCode: "reserved_prop_prefix",
		},
		{
			name: "negative_index",
			build: func() *gameplay.Progression {
				return h.gp.StartProgression("p", "level", "", &gameplay.StartOptions{Index: gameplay.Int64(-1)})
			},
			wantCode: "invalid_index",
		},
		{
			name: "zero_attempt",
			build: func() *gameplay.Progression {
				return h.gp.StartProgression("p", "level", "", &gameplay.StartOptions{Attempt: gameplay.Int64(0)})
			},
			wantCode: "invalid_attempt",
		},
		{
			name: "invalid_parent_handle",
			build: func() *gameplay.Progression {
				badParent := h.gp.StartProgression("p", "BAD", "", nil)
				return h.gp.StartProgression("p", "round", "", &gameplay.StartOptions{Parent: badParent})
			},
			wantCode: "invalid_parent_id",
		},
		{
			name: "restore_negative_elapsed",
			build: func() *gameplay.Progression {
				return h.gp.RestoreProgression("p", "8c1f6b1e-0a7e-4d53-9d0e-3b1f2a6c7d01", "quest", "", &gameplay.RestoreOptions{ElapsedMS: -1})
			},
			wantCode: "invalid_elapsed_ms",
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			p := tc.build()
			if p == nil {
				t.Fatal("StartProgression / RestoreProgression returned nil")
			}
			if p.Valid() {
				t.Fatalf("expected Valid() == false for %s", tc.name)
			}
			if got := gameplay.ErrorCode(p.Err()); got != tc.wantCode {
				t.Fatalf("Err() code = %q (err=%v), want %q", got, p.Err(), tc.wantCode)
			}
			if p.ID() != "" || p.ElapsedMS() != 0 {
				t.Fatalf("refused handle must have empty ID and 0 ElapsedMS: id=%q elapsed=%d", p.ID(), p.ElapsedMS())
			}
			if got := gameplay.ErrorCode(p.Finish(gameplay.ResultSuccess, nil)); got != tc.wantCode {
				t.Fatalf("Finish on refused handle code = %q, want %q", got, tc.wantCode)
			}
			if got := gameplay.ErrorCode(p.Reopen()); got != tc.wantCode {
				t.Fatalf("Reopen on refused handle code = %q, want %q", got, tc.wantCode)
			}
		})
	}

	if evs := h.flushAndDrain(); len(evs) != 0 {
		t.Fatalf("refused starts/restores must emit 0 events, got %+v", evs)
	}
}

func TestServerResourcesEconomyTxV2Contract(t *testing.T) {
	t.Parallel()
	h := newGameplayHarness(t)

	match := h.gp.StartProgression("player_1", "match", "arena_eight", &gameplay.StartOptions{
		UUID: "8c1f6b1e-0a7e-4d53-9d0e-3b1f2a6c7d01",
	})
	if !match.Valid() {
		t.Fatalf("start match: %v", match.Err())
	}
	_ = h.flushAndDrain()

	// 1. match_reward without progression -> invalid_progression.
	if err := h.gp.Earn("player_1", "gems", 5, "match_reward", nil); gameplay.ErrorCode(err) != "invalid_progression" {
		t.Fatalf("match_reward without progression = %v (code %q), want invalid_progression", err, gameplay.ErrorCode(err))
	}
	// 2. tower_upgrade without progression -> invalid_progression.
	if err := h.gp.Spend("player_1", "gold", 100, "tower_upgrade", nil); gameplay.ErrorCode(err) != "invalid_progression" {
		t.Fatalf("tower_upgrade without progression = %v (code %q), want invalid_progression", err, gameplay.ErrorCode(err))
	}
	// 3. Fractional, zero, negative, NaN, Inf amounts -> invalid_amount.
	for _, badAmount := range []float64{0, -5, 0.5, 1.5, math.NaN(), math.Inf(1)} {
		if err := h.gp.Spend("player_1", "gold", badAmount, "shop_purchase", nil); gameplay.ErrorCode(err) != "invalid_amount" {
			t.Fatalf("amount %v = %v (code %q), want invalid_amount", badAmount, err, gameplay.ErrorCode(err))
		}
	}
	// 4. sp_ custom prop prefix -> reserved_prop_prefix.
	if err := h.gp.Earn("player_1", "gold", 10, "daily_bonus", &gameplay.ResourceOptions{
		Props: map[string]any{"sp_secret": true},
	}); gameplay.ErrorCode(err) != "reserved_prop_prefix" {
		t.Fatalf("sp_ prefix = %v (code %q), want reserved_prop_prefix", err, gameplay.ErrorCode(err))
	}

	// 5. match_reward WITH progression -> sets both progression_id and match_id, no count.
	if err := h.gp.Earn("player_1", "gems", 5, "match_reward", &gameplay.ResourceOptions{
		BalanceAfter: gameplay.Float64(45),
		Progression:  match,
		Props:        map[string]any{"count": 99, "match_id": "spoofed"},
	}); err != nil {
		t.Fatalf("Earn match_reward: %v", err)
	}
	// 6. tower_upgrade WITH progression -> sets both progression_id and match_id.
	if err := h.gp.Spend("player_1", "gold", 250, "tower_upgrade", &gameplay.ResourceOptions{
		ItemType:    "tower",
		ItemID:      "archer_lvl2",
		Progression: match,
	}); err != nil {
		t.Fatalf("Spend tower_upgrade: %v", err)
	}
	// 7. shop_purchase even WITH progression -> NEVER carries match_id (only progression_id).
	if err := h.gp.Spend("player_1", "gems", 10, "shop_purchase", &gameplay.ResourceOptions{
		ItemType:    "skin",
		ItemID:      "knight_gold",
		Progression: match,
		Props:       map[string]any{"match_id": "must_be_stripped"},
	}); err != nil {
		t.Fatalf("Spend shop_purchase: %v", err)
	}
	// 8. Two identical earns emit TWO immediate events (never aggregated).
	if err := h.gp.Earn("player_1", "coins", 10, "quest_reward", nil); err != nil {
		t.Fatalf("Earn 1: %v", err)
	}
	if err := h.gp.Earn("player_1", "coins", 10, "quest_reward", nil); err != nil {
		t.Fatalf("Earn 2: %v", err)
	}

	evs := h.flushAndDrain()
	if len(evs) != 5 {
		t.Fatalf("expected 5 immediate economy_tx v2 events, got %d: %+v", len(evs), evs)
	}
	for i, ev := range evs {
		if ev.EventName != "economy_tx" || ev.SchemaVersion != 2 {
			t.Fatalf("event %d = %s v%d, want economy_tx v2", i, ev.EventName, ev.SchemaVersion)
		}
		if _, hasCount := ev.Props["count"]; hasCount {
			t.Fatalf("server economy_tx v2 event %d must never carry count: %+v", i, ev.Props)
		}
	}

	// Verify match_reward & tower_upgrade carry both progression_id and match_id.
	for _, idx := range []int{0, 1} {
		if evs[idx].Props["progression_id"] != match.ID() || evs[idx].Props["match_id"] != match.ID() {
			t.Fatalf("event %d must carry matching progression_id and match_id: %+v", idx, evs[idx].Props)
		}
	}
	// Verify shop_purchase carries progression_id and NEVER match_id.
	if evs[2].Props["progression_id"] != match.ID() {
		t.Fatalf("shop_purchase missing progression_id: %+v", evs[2].Props)
	}
	if _, hasMatch := evs[2].Props["match_id"]; hasMatch {
		t.Fatalf("shop_purchase must never carry match_id: %+v", evs[2].Props)
	}
	// Verify other reason without progression carries neither match_id nor progression_id.
	for _, idx := range []int{3, 4} {
		if _, hasMatch := evs[idx].Props["match_id"]; hasMatch {
			t.Fatalf("event %d must not carry match_id: %+v", idx, evs[idx].Props)
		}
		if _, hasProg := evs[idx].Props["progression_id"]; hasProg {
			t.Fatalf("event %d must not carry progression_id: %+v", idx, evs[idx].Props)
		}
	}
}

func TestFinishResultValidationAndNestedMatchRounds(t *testing.T) {
	t.Parallel()
	h := newGameplayHarness(t)

	match := h.gp.StartProgression("player_1", "match", "arena", nil)
	round := h.gp.StartProgression("player_1", "round", "round_one", &gameplay.StartOptions{
		Index:  gameplay.Int64(1),
		Parent: match,
	})
	if !round.Valid() || round.ParentID() != match.ID() {
		t.Fatalf("nested round invalid: valid=%v parent=%q want=%q err=%v", round.Valid(), round.ParentID(), match.ID(), round.Err())
	}

	// Empty or unknown result refused with invalid_result.
	if err := round.Finish("", nil); gameplay.ErrorCode(err) != "invalid_result" {
		t.Fatalf("empty result = %v (code %q), want invalid_result", err, gameplay.ErrorCode(err))
	}
	if err := round.Finish("completed", nil); gameplay.ErrorCode(err) != "invalid_result" {
		t.Fatalf("legacy 'completed' result = %v (code %q), want invalid_result", err, gameplay.ErrorCode(err))
	}
	// sp_ prefix on finish props refused without ending the handle.
	if err := round.Finish(gameplay.ResultDraw, &gameplay.FinishOptions{Props: map[string]any{"sp_bad": 1}}); gameplay.ErrorCode(err) != "reserved_prop_prefix" {
		t.Fatalf("sp_ prefix on Finish = %v (code %q), want reserved_prop_prefix", err, gameplay.ErrorCode(err))
	}
	if round.Ended() {
		t.Fatal("validation refusal on Finish must not end the progression")
	}

	if err := round.Finish(gameplay.ResultDraw, nil); err != nil {
		t.Fatalf("Finish draw: %v", err)
	}
	if err := match.Finish(gameplay.ResultAbandoned, &gameplay.FinishOptions{Reason: "disconnect"}); err != nil {
		t.Fatalf("Finish abandoned: %v", err)
	}
	endless := h.gp.StartProgression("player_1", "run", "endless_1", nil)
	if err := endless.Finish(gameplay.ResultEnded, nil); err != nil {
		t.Fatalf("Finish ended: %v", err)
	}

	evs := h.flushAndDrain()
	if len(evs) != 6 {
		t.Fatalf("expected 6 events, got %d", len(evs))
	}
	if evs[2].Props["parent_id"] != match.ID() || evs[2].Props["result"] != "draw" {
		t.Fatalf("round end must repeat parent_id and result=draw: %+v", evs[2].Props)
	}
}

func (h *gameplayHarness) openGate() {
	h.mu.Lock()
	g := h.gate
	h.gate = nil
	h.mu.Unlock()
	if g != nil {
		close(g)
	}
}

func (h *gameplayHarness) fillQueue(t *testing.T) {
	t.Helper()
	if h.reqHeld == nil {
		t.Fatal("fillQueue requires a gated harness")
	}
	// Enqueue one full batch so the background worker dispatches immediately
	// and parks inside the gated HTTP handler, then wait for its verified
	// request-held signal instead of sleeping.
	for i := 0; i < h.batchSize; i++ {
		if err := h.core.Enqueue(shardpilot.Event{
			Name:   "filler_event",
			UserID: "filler",
		}); err != nil {
			t.Fatalf("fillQueue trigger batch (%d/%d): %v", i+1, h.batchSize, err)
		}
	}
	select {
	case <-h.reqHeld:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for worker request to hold in gated HTTP handler")
	}
	for i := 0; i < 64; i++ {
		err := h.core.Enqueue(shardpilot.Event{
			Name:   "filler_event",
			UserID: "filler",
		})
		if errors.Is(err, shardpilot.ErrQueueFull) {
			return
		}
		if err != nil {
			t.Fatalf("fillQueue unexpected error: %v", err)
		}
	}
	t.Fatal("failed to fill bounded queue")
}

func TestQueueFullFinishLeavesProgressionOpenAndClockRunning(t *testing.T) {
	t.Parallel()
	h := newGameplayHarnessWithBuffer(t, 1, 2, true)

	p := h.gp.StartProgression("player_full", "match", "arena", nil)
	if !p.Valid() {
		t.Fatalf("StartProgression failed: %v", p.Err())
	}
	h.fillQueue(t)

	h.clock.Advance(2 * time.Second)
	err := p.Finish(gameplay.ResultSuccess, nil)
	if !errors.Is(err, shardpilot.ErrQueueFull) || gameplay.ErrorCode(err) != "queue_full" {
		t.Fatalf("Finish on full queue = %v (code %q), want ErrQueueFull / queue_full", err, gameplay.ErrorCode(err))
	}
	if p.Ended() {
		t.Fatal("Finish refused with queue_full must leave progression OPEN")
	}

	// Clock keeps running while open.
	h.clock.Advance(3 * time.Second)
	if got := p.ElapsedMS(); got != 5000 {
		t.Fatalf("ElapsedMS while still open after queue_full = %d, want 5000", got)
	}

	// Free room and retry Finish.
	h.openGate()
	_ = h.flushAndDrain()
	if err := p.Finish(gameplay.ResultSuccess, nil); err != nil {
		t.Fatalf("retry Finish after room opened: %v", err)
	}
	if !p.Ended() {
		t.Fatal("progression should now be ended")
	}
	evs := h.flushAndDrain()
	if len(evs) != 1 || evs[0].EventName != "progression_end" {
		t.Fatalf("expected 1 progression_end after retry, got %+v", evs)
	}
	if got, ok := evs[0].Props["duration_ms"].(float64); !ok || int64(got) != 5000 {
		t.Fatalf("duration_ms = %v, want 5000", evs[0].Props["duration_ms"])
	}
}

func TestQueueFullStartProgressionWorksAndDrainsStartBeforeEnd(t *testing.T) {
	t.Parallel()
	h := newGameplayHarnessWithBuffer(t, 1, 2, true)
	h.fillQueue(t)

	p := h.gp.StartProgression("player_q", "match", "arena_q", nil)
	if !p.Valid() || p.Err() != nil || p.ID() == "" {
		t.Fatalf("StartProgression on full queue must return a working handle: valid=%v err=%v id=%q", p.Valid(), p.Err(), p.ID())
	}

	h.clock.Advance(1500 * time.Millisecond)
	if got := p.ElapsedMS(); got != 1500 {
		t.Fatalf("ElapsedMS = %d, want 1500", got)
	}

	// While still full, Finish and Earn refuse with queue_full without ending p.
	if err := p.Finish(gameplay.ResultSuccess, nil); gameplay.ErrorCode(err) != "queue_full" {
		t.Fatalf("Finish while still full = %v (code %q), want queue_full", err, gameplay.ErrorCode(err))
	}
	if p.Ended() {
		t.Fatal("Finish refused with queue_full must leave progression open")
	}
	if err := h.gp.Earn("player_q", "gold", 50, "match_reward", &gameplay.ResourceOptions{Progression: p}); gameplay.ErrorCode(err) != "queue_full" {
		t.Fatalf("Earn while full = %v (code %q), want queue_full", err, gameplay.ErrorCode(err))
	}

	// Advance clock, release the gate and free queue room, then finish: start
	// must go out before end (whether drained automatically or on Finish).
	h.clock.Advance(1000 * time.Millisecond)
	h.openGate()
	firstBatch := h.flushAndDrain()
	if err := p.Finish(gameplay.ResultSuccess, nil); err != nil {
		t.Fatalf("Finish once room opened: %v", err)
	}
	secondBatch := h.flushAndDrain()
	var evs []capturedWireEvent
	for _, ev := range append(firstBatch, secondBatch...) {
		if ev.EventName == "filler_event" {
			continue
		}
		evs = append(evs, ev)
	}
	if len(evs) != 2 {
		t.Fatalf("expected [progression_start, progression_end], got %d events: %+v", len(evs), evs)
	}
	if evs[0].EventName != "progression_start" || evs[0].Props["progression_id"] != p.ID() {
		t.Fatalf("event 0 = %+v, want progression_start for %s", evs[0], p.ID())
	}
	if evs[1].EventName != "progression_end" || evs[1].Props["progression_id"] != p.ID() {
		t.Fatalf("event 1 = %+v, want progression_end for %s", evs[1], p.ID())
	}
	if got, ok := evs[1].Props["duration_ms"].(float64); !ok || int64(got) != 2500 {
		t.Fatalf("duration_ms = %v, want 2500", evs[1].Props["duration_ms"])
	}
}

func TestCloseDrainsPendingStartsAcrossArbitraryRounds(t *testing.T) {
	t.Parallel()
	// Hold the transport gate closed while starting 25 progressions on a tiny
	// BufferSize=2 queue so >20 starts genuinely enter pendingStarts and require
	// 12+ flush rounds on Close — proving Close drains as long as ctx allows.
	h := newGameplayHarnessWithBuffer(t, 2, 2, true)
	h.fillQueue(t)

	const total = 25
	ids := make(map[string]bool, total)
	for i := 0; i < total; i++ {
		p := h.gp.StartProgression("player_close", "round", "r", &gameplay.StartOptions{
			Index: gameplay.Int64(int64(i + 1)),
		})
		if !p.Valid() {
			t.Fatalf("start %d invalid: %v", i, p.Err())
		}
		ids[p.ID()] = true
	}

	h.openGate()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.gp.Close(ctx); err != nil {
		t.Fatalf("gameplay.Close: %v", err)
	}

	h.mu.Lock()
	delivered := append([]capturedWireEvent(nil), h.events...)
	h.mu.Unlock()
	starts := 0
	for _, ev := range delivered {
		if ev.EventName == "filler_event" {
			continue
		}
		pid, _ := ev.Props["progression_id"].(string)
		if ev.EventName != "progression_start" || !ids[pid] {
			t.Fatalf("unexpected delivered event: %+v", ev)
		}
		delete(ids, pid)
		starts++
	}
	if starts != total || len(ids) != 0 {
		t.Fatalf("delivered %d/%d progression_start events on Close (missing %d)", starts, total, len(ids))
	}
	// Repeat Close is idempotent and new calls after Close are refused with ErrClosed.
	if err := h.gp.Close(ctx); err != nil {
		t.Fatalf("repeat gameplay.Close: %v", err)
	}
	closedProg := h.gp.StartProgression("player_close", "match", "after_close", nil)
	if !errors.Is(closedProg.Err(), shardpilot.ErrClosed) {
		t.Fatalf("StartProgression after Close = %v, want ErrClosed", closedProg.Err())
	}
}

func TestGameplayRefusesNonBackendSource(t *testing.T) {
	t.Parallel()
	for _, src := range []shardpilot.Source{shardpilot.SourceClient, shardpilot.SourceServer} {
		src := src
		t.Run(string(src), func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				t.Errorf("non-backend gameplay call must not reach wire: %s", r.URL.Path)
				w.WriteHeader(http.StatusAccepted)
			}))
			t.Cleanup(server.Close)

			cfg := shardpilot.Config{
				IngestURL:                   server.URL,
				WorkspaceKey:                "ws-test",
				AppKey:                      "app-test",
				EnvironmentKey:              "develop",
				Source:                      src,
				FlushInterval:               time.Hour,
				AllowInsecurePrivateNetwork: true,
			}
			if src == shardpilot.SourceClient {
				cfg.PublishableKey = "sp_pub_test_key"
			} else {
				cfg.ServiceToken = "test-service-token"
			}
			core, err := shardpilot.NewClient(cfg)
			if err != nil {
				t.Fatalf("NewClient(%s): %v", src, err)
			}
			t.Cleanup(func() { _ = core.Close(context.Background()) })

			gp := gameplay.New(core)
			p := gp.StartProgression("p1", "match", "arena", nil)
			if p.Valid() || !errors.Is(p.Err(), shardpilot.ErrBackendSourceRequired) || gameplay.ErrorCode(p.Err()) != "backend_source_required" {
				t.Fatalf("StartProgression(%s): valid=%v err=%v code=%q, want ErrBackendSourceRequired", src, p.Valid(), p.Err(), gameplay.ErrorCode(p.Err()))
			}
			r := gp.RestoreProgression("p1", "8c1f6b1e-0a7e-4d53-9d0e-3b1f2a6c7d01", "match", "arena", nil)
			if r.Valid() || !errors.Is(r.Err(), shardpilot.ErrBackendSourceRequired) {
				t.Fatalf("RestoreProgression(%s): valid=%v err=%v, want ErrBackendSourceRequired", src, r.Valid(), r.Err())
			}
			if err := gp.Earn("p1", "gems", 5, "daily_bonus", nil); !errors.Is(err, shardpilot.ErrBackendSourceRequired) {
				t.Fatalf("Earn(%s) = %v, want ErrBackendSourceRequired", src, err)
			}
			if err := gp.Spend("p1", "gems", 5, "shop_purchase", nil); !errors.Is(err, shardpilot.ErrBackendSourceRequired) {
				t.Fatalf("Spend(%s) = %v, want ErrBackendSourceRequired", src, err)
			}
		})
	}
}

func TestConsentDeniedRefusesAndLatchesOpenProgression(t *testing.T) {
	t.Parallel()
	h := newGameplayHarness(t)

	// Start while allowed, then deny consent before Finish.
	open := h.gp.StartProgression("player_c", "match", "arena", nil)
	if !open.Valid() {
		t.Fatalf("StartProgression: %v", open.Err())
	}
	_ = h.flushAndDrain()

	h.core.SetConsent(false)

	// New StartProgression while denied returns a non-nil refused handle.
	deniedStart := h.gp.StartProgression("player_c", "match", "arena_2", nil)
	if deniedStart == nil || deniedStart.Valid() || gameplay.ErrorCode(deniedStart.Err()) != "consent_denied" {
		t.Fatalf("StartProgression while denied: valid=%v err=%v code=%q, want consent_denied", deniedStart.Valid(), deniedStart.Err(), gameplay.ErrorCode(deniedStart.Err()))
	}

	// Open handle finished after denial refuses with consent_denied and stays denied
	// permanently even if consent is granted later.
	if err := open.Finish(gameplay.ResultSuccess, nil); gameplay.ErrorCode(err) != "consent_denied" {
		t.Fatalf("Finish after denial = %v (code %q), want consent_denied", err, gameplay.ErrorCode(err))
	}
	h.core.SetConsent(true)
	if err := open.Finish(gameplay.ResultSuccess, nil); gameplay.ErrorCode(err) != "consent_denied" {
		t.Fatalf("Finish on latched handle after re-grant = %v (code %q), want consent_denied", err, gameplay.ErrorCode(err))
	}
	if err := open.Reopen(); gameplay.ErrorCode(err) != "consent_denied" {
		t.Fatalf("Reopen on latched handle after re-grant = %v (code %q), want consent_denied", err, gameplay.ErrorCode(err))
	}

	if evs := h.flushAndDrain(); len(evs) != 0 {
		t.Fatalf("denied calls must emit 0 events, got %+v", evs)
	}
}

func TestConsentFloorUnknownMapsToConsentPending(t *testing.T) {
	t.Parallel()
	if got := gameplay.ErrorCode(shardpilot.ErrConsentUnknown); got != "consent_pending" {
		t.Fatalf("ErrorCode(ErrConsentUnknown) = %q, want consent_pending", got)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(server.Close)

	core, err := shardpilot.NewClient(shardpilot.Config{
		IngestURL:                   server.URL,
		ServiceToken:                "test-service-token",
		WorkspaceKey:                "ws-test",
		AppKey:                      "app-test",
		EnvironmentKey:              "develop",
		Source:                      shardpilot.SourceBackend,
		UserID:                      "player_floor",
		ConsentFloor:                &shardpilot.ConsentFloorConfig{},
		FlushInterval:               time.Hour,
		AllowInsecurePrivateNetwork: true,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = core.Close(context.Background()) })

	gp := gameplay.New(core)
	if err := gp.Earn("player_floor", "gems", 5, "daily_bonus", nil); gameplay.ErrorCode(err) != "consent_pending" {
		t.Fatalf("Earn under undecided ConsentFloor = %v (code %q), want consent_pending", err, gameplay.ErrorCode(err))
	}
}

func TestDeferredStartInvalidatedByConsentWithdrawalBeforeRegrant(t *testing.T) {
	t.Parallel()
	h := newGameplayHarnessWithBuffer(t, 1, 2, true)
	h.fillQueue(t)

	p := h.gp.StartProgression("player_withdraw", "match", "arena_w", nil)
	if !p.Valid() || p.Err() != nil {
		t.Fatalf("StartProgression on full queue: valid=%v err=%v", p.Valid(), p.Err())
	}

	// Withdraw consent and re-grant before any other gameplay call.
	h.core.SetConsent(false)
	h.core.SetConsent(true)

	h.openGate()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := h.gp.Flush(ctx); err != nil {
		t.Fatalf("gp.Flush: %v", err)
	}
	for _, ev := range h.flushAndDrain() {
		if ev.EventName == "progression_start" && ev.Props["progression_id"] == p.ID() {
			t.Fatalf("pre-withdrawal deferred progression_start must not be delivered after re-grant: %+v", ev)
		}
	}

	// The pre-withdrawal handle itself stays permanently invalidated even after re-grant.
	if err := p.Finish(gameplay.ResultSuccess, nil); gameplay.ErrorCode(err) != "consent_denied" {
		t.Fatalf("Finish on pre-withdrawal handle after re-grant = %v (code %q), want consent_denied", err, gameplay.ErrorCode(err))
	}
	if err := p.Reopen(); gameplay.ErrorCode(err) != "consent_denied" {
		t.Fatalf("Reopen on pre-withdrawal handle after re-grant = %v (code %q), want consent_denied", err, gameplay.ErrorCode(err))
	}
}

func TestDeferredStartDrainsAutomaticallyWhenCoreRoomOpens(t *testing.T) {
	t.Parallel()
	h := newGameplayHarnessWithBuffer(t, 1, 2, true)
	h.fillQueue(t)

	p := h.gp.StartProgression("player_auto", "match", "arena_auto", nil)
	if !p.Valid() || p.Err() != nil {
		t.Fatalf("StartProgression on full queue: valid=%v err=%v", p.Valid(), p.Err())
	}

	// Free queue capacity through core alone — no subsequent gameplay call or gp.Flush.
	h.openGate()
	deadline := time.Now().Add(2 * time.Second)
	found := false
	for !found && time.Now().Before(deadline) {
		for _, ev := range h.flushAndDrain() {
			if ev.EventName == "progression_start" && ev.Props["progression_id"] == p.ID() {
				found = true
				break
			}
		}
		if !found {
			time.Sleep(15 * time.Millisecond)
		}
	}
	if !found {
		t.Fatalf("deferred progression_start for %s was not automatically drained after core room opened", p.ID())
	}
}

func TestStartBehindBacklogStillValidatesCoreEventID(t *testing.T) {
	t.Parallel()
	h := newGameplayHarnessWithBuffer(t, 1, 2, true)
	h.fillQueue(t)

	p1 := h.gp.StartProgression("player_b", "match", "arena_1", nil)
	if !p1.Valid() {
		t.Fatalf("first deferred start failed: %v", p1.Err())
	}

	// Second start behind an existing backlog must still undergo core validation.
	p2 := h.gp.StartProgression("player_b", "match", "arena_2", &gameplay.StartOptions{
		EventID: "not-a-uuid",
	})
	if p2.Valid() || !errors.Is(p2.Err(), shardpilot.ErrInvalidEventID) {
		t.Fatalf("StartProgression behind backlog with invalid EventID: valid=%v err=%v, want ErrInvalidEventID", p2.Valid(), p2.Err())
	}
	if err := p2.Finish(gameplay.ResultSuccess, nil); !errors.Is(err, shardpilot.ErrInvalidEventID) {
		t.Fatalf("Finish on refused handle = %v, want ErrInvalidEventID", err)
	}

	h.openGate()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := h.gp.Flush(ctx); err != nil {
		t.Fatalf("gp.Flush: %v", err)
	}
	var nonFiller []capturedWireEvent
	for _, ev := range h.flushAndDrain() {
		if ev.EventName != "filler_event" {
			nonFiller = append(nonFiller, ev)
		}
	}
	if len(nonFiller) != 1 || nonFiller[0].EventName != "progression_start" || nonFiller[0].Props["progression_id"] != p1.ID() {
		t.Fatalf("expected only p1 progression_start, got %+v", nonFiller)
	}
}

func TestRestoreUnderDenialStaysDenied(t *testing.T) {
	t.Parallel()
	const id = "8c1f6b1e-0a7e-4d53-9d0e-3b1f2a6c7d01"
	for _, tc := range []struct {
		name     string
		decision shardpilot.ConsentDecision
		grantErr error
	}{
		{"denied", shardpilot.ConsentDecisionDenied, nil},
		{"forced_minor", shardpilot.ConsentDecisionDeniedForcedMinor, shardpilot.ErrConsentForcedMinor},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newGameplayHarness(t)
			if _, err := h.core.SetConsentDecision(tc.decision); err != nil {
				t.Fatal(err)
			}
			p := h.gp.RestoreProgression("player", id, "quest", "escort", &gameplay.RestoreOptions{ElapsedMS: 1000})
			if p == nil || p.Valid() || gameplay.ErrorCode(p.Err()) != "consent_denied" {
				t.Fatalf("restore under a denial: valid=%v err=%v, want consent_denied", p.Valid(), p.Err())
			}
			if _, err := h.core.SetConsent(true); !errors.Is(err, tc.grantErr) {
				t.Fatalf("SetConsent(true) = %v, want %v", err, tc.grantErr)
			}
			for call, err := range map[string]error{
				"Finish": p.Finish(gameplay.ResultSuccess, nil),
				"Reopen": p.Reopen(),
				"Err":    p.Err(),
			} {
				if gameplay.ErrorCode(err) != "consent_denied" {
					t.Fatalf("%s after a later yes = %v, want consent_denied for good", call, err)
				}
			}
			if evs := h.flushAndDrain(); len(evs) != 0 {
				t.Fatalf("a progression restored under a denial sent %+v", evs)
			}
			if tc.grantErr == nil {
				if again := h.gp.RestoreProgression("player", id, "quest", "escort", nil); !again.Valid() {
					t.Fatalf("restore after the yes: %v", again.Err())
				}
			}
		})
	}
}

// A denial from an earlier run is in force from the start, without a withdrawal
// in this process.
func TestRestoreUnderAStoredDenialIsRefused(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(server.Close)
	dir := t.TempDir()
	open := func() *shardpilot.Client {
		core, err := shardpilot.NewClient(shardpilot.Config{
			IngestURL:                   server.URL,
			ServiceToken:                "test-service-token",
			WorkspaceKey:                "ws-test",
			AppKey:                      "app-test",
			EnvironmentKey:              "develop",
			Source:                      shardpilot.SourceBackend,
			UserID:                      "player",
			SpoolDir:                    dir,
			AllowInsecurePrivateNetwork: true,
		})
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		t.Cleanup(func() { _ = core.Close(context.Background()) })
		return core
	}
	first := open()
	if _, err := first.SetConsentDecision(shardpilot.ConsentDecisionDeniedForcedMinor); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	p := gameplay.New(open()).RestoreProgression("player", "8c1f6b1e-0a7e-4d53-9d0e-3b1f2a6c7d01", "quest", "", nil)
	if p.Valid() || gameplay.ErrorCode(p.Err()) != "consent_denied" {
		t.Fatalf("restore under a stored denial: valid=%v err=%v, want consent_denied", p.Valid(), p.Err())
	}
}

func TestProgressionEmptiedByDenialCannotBeNamedLater(t *testing.T) {
	t.Parallel()
	h := newGameplayHarness(t)
	finished := h.gp.StartProgression("player", "match", "arena", nil)
	if err := finished.Finish(gameplay.ResultSuccess, nil); err != nil {
		t.Fatal(err)
	}
	restored := h.gp.RestoreProgression("player", "8c1f6b1e-0a7e-4d53-9d0e-3b1f2a6c7d01", "quest", "", nil)
	_ = h.flushAndDrain()
	h.core.SetConsent(false)
	h.core.SetConsent(true)

	for name, p := range map[string]*gameplay.Progression{"finished": finished, "restored": restored} {
		for call, err := range map[string]error{
			"Finish": p.Finish(gameplay.ResultSuccess, nil),
			"Reopen": p.Reopen(),
			"Earn":   h.gp.Earn("player", "gems", 5, "match_reward", &gameplay.ResourceOptions{Progression: p}),
			"Spend":  h.gp.Spend("player", "gems", 5, "shop_purchase", &gameplay.ResourceOptions{Progression: p}),
			"Parent": h.gp.StartProgression("player", "round", "", &gameplay.StartOptions{Parent: p}).Err(),
		} {
			if gameplay.ErrorCode(err) != "consent_denied" {
				t.Fatalf("%s with a %s progression from before the denial = %v, want consent_denied", call, name, err)
			}
		}
	}
	if evs := h.flushAndDrain(); len(evs) != 0 {
		t.Fatalf("progressions emptied by a denial sent %+v", evs)
	}
}

// A round that ended before the denial is as empty as an open one: it must not
// come back, neither under the denial nor after a later yes.
func TestRoundFinishedBeforeADenialStaysClosed(t *testing.T) {
	t.Parallel()
	h := newGameplayHarness(t)
	round := h.gp.StartProgression("player", "round", "one", nil)
	if err := round.Finish(gameplay.ResultFailure, nil); err != nil {
		t.Fatal(err)
	}
	_ = h.flushAndDrain()
	for _, granted := range []bool{false, true} {
		if _, err := h.core.SetConsent(granted); err != nil {
			t.Fatal(err)
		}
		if err := round.Reopen(); gameplay.ErrorCode(err) != "consent_denied" {
			t.Fatalf("Reopen with consent %v = %v, want consent_denied", granted, err)
		}
		if err := round.Finish(gameplay.ResultSuccess, nil); gameplay.ErrorCode(err) != "consent_denied" {
			t.Fatalf("Finish with consent %v = %v, want consent_denied", granted, err)
		}
		if !round.Ended() || round.Continues() != 0 {
			t.Fatalf("consent %v: ended=%v continues=%d, want the round closed as it was", granted, round.Ended(), round.Continues())
		}
	}
	if evs := h.flushAndDrain(); len(evs) != 0 {
		t.Fatalf("the closed round sent %+v", evs)
	}
}

func TestPropsWithoutJSONFormAreRefused(t *testing.T) {
	t.Parallel()
	h := newGameplayHarness(t)
	p := h.gp.StartProgression("player", "match", "arena", nil)
	if !p.Valid() {
		t.Fatal(p.Err())
	}
	_ = h.flushAndDrain()

	cycle := map[string]any{}
	cycle["self"] = cycle
	for name, value := range map[string]any{
		"nan":        math.NaN(),
		"infinity":   math.Inf(1),
		"nested_nan": []any{map[string]any{"ratio": math.NaN()}},
		"channel":    make(chan int),
		"function":   func() {},
		"cycle":      cycle,
	} {
		props := map[string]any{"fine": 1, "value": value}
		for call, err := range map[string]error{
			"StartProgression": h.gp.StartProgression("player", "match", "", &gameplay.StartOptions{Props: props}).Err(),
			"Finish":           p.Finish(gameplay.ResultSuccess, &gameplay.FinishOptions{Props: props}),
			"Earn":             h.gp.Earn("player", "gems", 5, "daily_bonus", &gameplay.ResourceOptions{Props: props}),
		} {
			if !errors.Is(err, gameplay.ErrInvalidProps) || gameplay.ErrorCode(err) != "invalid_props" {
				t.Fatalf("%s with a %s = %v, want invalid_props", call, name, err)
			}
		}
	}
	if p.Ended() {
		t.Fatal("a refused Finish ended the progression")
	}
	if err := p.Finish(gameplay.ResultSuccess, &gameplay.FinishOptions{Props: map[string]any{
		"ratio": 0.5, "tags": []string{"a", "b"}, "at": time.Unix(0, 0).UTC(), "none": nil,
	}}); err != nil {
		t.Fatalf("Finish with ordinary props: %v", err)
	}
	if evs := h.flushAndDrain(); len(evs) != 1 || evs[0].EventName != "progression_end" {
		t.Fatalf("sent %+v, want the one accepted end", evs)
	}
}

func TestElapsedNeverFallsWhenTheClockIsSetBack(t *testing.T) {
	t.Parallel()
	h := newGameplayHarness(t)
	p := h.gp.StartProgression("player", "match", "arena", nil)
	_ = h.flushAndDrain()
	for _, step := range []struct {
		advance time.Duration
		want    int64
	}{{10 * time.Second, 10000}, {-5 * time.Second, 10000}, {2 * time.Second, 12000}} {
		h.clock.Advance(step.advance)
		if got := p.ElapsedMS(); got != step.want {
			t.Fatalf("ElapsedMS after the clock moved by %v = %d, want %d", step.advance, got, step.want)
		}
	}
	h.clock.Advance(-time.Hour)
	if err := p.Finish(gameplay.ResultSuccess, nil); err != nil {
		t.Fatal(err)
	}
	if evs := h.flushAndDrain(); len(evs) != 1 || evs[0].Props["duration_ms"] != float64(12000) {
		t.Fatalf("sent %+v, want one end with duration_ms 12000", evs)
	}
}
