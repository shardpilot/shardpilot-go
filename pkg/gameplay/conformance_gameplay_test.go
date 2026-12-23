package gameplay_test

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	shardpilot "github.com/shardpilot/shardpilot-go"
	"github.com/shardpilot/shardpilot-go/pkg/gameplay"
)

type gameplayConformanceFile struct {
	SpecVersion    string                     `json:"spec_version"`
	ContractName   string                     `json:"contract_name"`
	Scripts        []gameplayConformanceSuite `json:"scripts"`
	ContractChecks []gameplayConformanceSuite `json:"contract_checks"`
}

type gameplayConformanceSuite struct {
	ID       string                    `json:"id"`
	Surfaces []string                  `json:"surfaces"`
	Steps    []gameplayConformanceStep `json:"steps"`
}

type gameplayConformanceStep struct {
	Actor    string                  `json:"actor"`
	PlayerID string                  `json:"player_id"`
	Action   string                  `json:"action"`
	Call     string                  `json:"call"`
	Handle   string                  `json:"handle"`
	Target   string                  `json:"target"`
	MS       int64                   `json:"ms"`
	Args     map[string]any          `json:"args"`
	Expect   *gameplayStepExpectSpec `json:"expect"`
}

type gameplayStepExpectSpec struct {
	Accepted     *bool                   `json:"accepted"`
	HandleUsable *bool                   `json:"handle_usable"`
	Error        *string                 `json:"error"`
	Event        *gameplayEventExpectRow `json:"event"`
}

type gameplayEventExpectRow struct {
	EventName     string         `json:"event_name"`
	SchemaVersion int            `json:"schema_version"`
	Props         map[string]any `json:"props"`
	OmittedProps  []string       `json:"omitted_props"`
}

func loadGameplayConformance(t *testing.T) gameplayConformanceFile {
	t.Helper()
	path := filepath.Join("..", "..", "conformance", "gameplay-v1.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var spec gameplayConformanceFile
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	if spec.SpecVersion != "gameplay-v1" {
		t.Fatalf("unexpected spec_version %q", spec.SpecVersion)
	}
	return spec
}

func TestConformanceGameplayV1ServerScriptsAndChecks(t *testing.T) {
	t.Parallel()
	spec := loadGameplayConformance(t)

	all := append([]gameplayConformanceSuite(nil), spec.Scripts...)
	all = append(all, spec.ContractChecks...)

	ran := 0
	for _, suite := range all {
		if !containsString(suite.Surfaces, "server") {
			continue
		}
		suite := suite
		ran++
		t.Run(suite.ID, func(t *testing.T) {
			t.Parallel()
			runServerConformanceSuite(t, suite)
		})
	}
	if ran < 3 {
		t.Fatalf("expected at least 3 server conformance suites (autobattler + validation + server_resources_v2_rules), ran %d", ran)
	}
}

func runServerConformanceSuite(t *testing.T, suite gameplayConformanceSuite) {
	t.Helper()
	h := newGameplayHarness(t)
	handles := map[string]*gameplay.Progression{}

	for i, step := range suite.Steps {
		if step.Actor != "server" && step.Actor != "all" {
			continue
		}
		player := step.PlayerID
		if player == "" {
			player = "player_default"
		}

		switch step.Action {
		case "advance_clock_ms":
			h.clock.Advance(time.Duration(step.MS) * time.Millisecond)
			continue
		case "call":
		default:
			t.Fatalf("step %d: unsupported server action %q", i, step.Action)
		}

		var (
			callErr error
			handle  *gameplay.Progression
		)

		switch step.Call {
		case "progression.start":
			opts := &gameplay.StartOptions{
				Mode: stringArg(step.Args, "mode"),
				UUID: stringArg(step.Args, "uuid"),
			}
			if idx, ok := int64Arg(step.Args, "index"); ok {
				opts.Index = gameplay.Int64(idx)
			}
			if att, ok := int64Arg(step.Args, "attempt"); ok {
				opts.Attempt = gameplay.Int64(att)
			}
			if parentKey := stringArg(step.Args, "parent"); parentKey != "" {
				opts.Parent = handles[parentKey]
			}
			if props, ok := step.Args["props"].(map[string]any); ok {
				opts.Props = props
			}
			handle = h.gp.StartProgression(player, stringArg(step.Args, "kind"), stringArg(step.Args, "name"), opts)
			if handle == nil {
				t.Fatalf("step %d: StartProgression returned nil", i)
			}
			if step.Handle != "" {
				handles[step.Handle] = handle
			}
			callErr = handle.Err()

		case "progression.finish":
			target := handles[step.Target]
			opts := &gameplay.FinishOptions{
				Reason: stringArg(step.Args, "reason"),
			}
			if score, ok := floatArg(step.Args, "score"); ok {
				opts.Score = gameplay.Float64(score)
			}
			if dur, ok := int64Arg(step.Args, "duration_ms"); ok {
				opts.DurationMS = gameplay.Int64(dur)
			}
			if props, ok := step.Args["props"].(map[string]any); ok {
				opts.Props = props
			}
			callErr = target.Finish(gameplay.Result(stringArg(step.Args, "result")), opts)

		case "progression.reopen":
			target := handles[step.Target]
			callErr = target.Reopen()

		case "resources.earn", "resources.spend":
			opts := &gameplay.ResourceOptions{
				ItemType: stringArg(step.Args, "item_type"),
				ItemID:   stringArg(step.Args, "item_id"),
			}
			if bal, ok := floatArg(step.Args, "balance_after"); ok {
				opts.BalanceAfter = gameplay.Float64(bal)
			}
			if progKey := stringArg(step.Args, "progression"); progKey != "" {
				opts.Progression = handles[progKey]
			}
			if props, ok := step.Args["props"].(map[string]any); ok {
				opts.Props = props
			}
			amount, _ := floatArg(step.Args, "amount")
			if step.Call == "resources.earn" {
				callErr = h.gp.Earn(player, stringArg(step.Args, "resource"), amount, stringArg(step.Args, "reason"), opts)
			} else {
				callErr = h.gp.Spend(player, stringArg(step.Args, "resource"), amount, stringArg(step.Args, "reason"), opts)
			}

		default:
			t.Fatalf("step %d: unsupported server call %q", i, step.Call)
		}

		if step.Expect == nil {
			continue
		}
		if step.Expect.Accepted != nil {
			gotAccepted := callErr == nil
			if gotAccepted != *step.Expect.Accepted {
				t.Fatalf("step %d (%s): accepted=%v (err=%v), want %v", i, step.Call, gotAccepted, callErr, *step.Expect.Accepted)
			}
		}
		if step.Expect.HandleUsable != nil && handle != nil {
			if handle.Valid() != *step.Expect.HandleUsable {
				t.Fatalf("step %d (%s): handle.Valid()=%v, want %v", i, step.Call, handle.Valid(), *step.Expect.HandleUsable)
			}
		}
		if step.Expect.Error != nil {
			if got := gameplay.ErrorCode(callErr); got != *step.Expect.Error {
				t.Fatalf("step %d (%s): error code=%q (err=%v), want %q", i, step.Call, got, callErr, *step.Expect.Error)
			}
		}

		evs := h.flushAndDrain()
		if step.Expect.Event == nil {
			if len(evs) != 0 {
				t.Fatalf("step %d (%s): expected 0 events, got %+v", i, step.Call, evs)
			}
			continue
		}
		if len(evs) != 1 {
			t.Fatalf("step %d (%s): expected 1 event, got %d (%+v)", i, step.Call, len(evs), evs)
		}
		ev := evs[0]
		if ev.Source != string(shardpilot.SourceBackend) {
			t.Fatalf("step %d: source=%q, want %q", i, ev.Source, shardpilot.SourceBackend)
		}
		if ev.EventName != step.Expect.Event.EventName || ev.SchemaVersion != step.Expect.Event.SchemaVersion {
			t.Fatalf("step %d: got %s v%d, want %s v%d", i, ev.EventName, ev.SchemaVersion, step.Expect.Event.EventName, step.Expect.Event.SchemaVersion)
		}
		if step.PlayerID != "" && ev.UserID != step.PlayerID {
			t.Fatalf("step %d: user_id=%q, want %q", i, ev.UserID, step.PlayerID)
		}
		for k, wantVal := range step.Expect.Event.Props {
			gotVal, ok := ev.Props[k]
			if !ok {
				t.Fatalf("step %d: missing expected prop %q in %+v", i, k, ev.Props)
			}
			if !jsonValuesEqual(gotVal, wantVal) {
				t.Fatalf("step %d: prop %q = %#v, want %#v", i, k, gotVal, wantVal)
			}
		}
		for _, omitted := range step.Expect.Event.OmittedProps {
			if val, exists := ev.Props[omitted]; exists {
				t.Fatalf("step %d: prop %q must be omitted, got %#v", i, omitted, val)
			}
		}
	}
}

func containsString(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

func stringArg(m map[string]any, key string) string {
	v, _ := m[key].(string)
	return v
}

func floatArg(m map[string]any, key string) (float64, bool) {
	v, ok := m[key].(float64)
	return v, ok
}

func int64Arg(m map[string]any, key string) (int64, bool) {
	v, ok := m[key].(float64)
	if !ok {
		return 0, false
	}
	return int64(v), true
}

func jsonValuesEqual(a, b any) bool {
	af, aok := a.(float64)
	bf, bok := b.(float64)
	if aok && bok {
		if math.Trunc(bf) == bf {
			return af == bf
		}
		diff := math.Abs(af - bf)
		return diff <= 1e-9*math.Max(1, math.Abs(bf))
	}
	return a == b
}
