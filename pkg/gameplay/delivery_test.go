package gameplay_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	shardpilot "github.com/shardpilot/shardpilot-go"
	"github.com/shardpilot/shardpilot-go/pkg/gameplay"
)

// These tests run on virtual time (testing/synctest). A bubble fails the test
// when a goroutine is still blocked after the test function returned, so every
// one of them also proves that Close leaves no goroutine behind.

// fakeIngest answers the SDK's batch requests in process. Like the ingest
// service it refuses a whole request that carries one event_id twice.
type fakeIngest struct {
	// reply may answer the n-th batch request (from 1) itself. A nil response
	// with a nil error accepts the batch.
	reply func(n int, r *http.Request) (*http.Response, error)

	mu       sync.Mutex
	requests []time.Time
	accepted []capturedWireEvent
	held     map[int]*heldRequest
	checked  int
}

// heldRequest is a request that the ingest keeps until the test lets it go.
type heldRequest struct{ arrived, released chan struct{} }

// hold makes the ingest keep its n-th request until release is called or the
// request ends. The end of the test releases it too, also a failed one. Call it
// after newVirtualClient: cleanups run in reverse order, and the client can only
// close once the request is released.
func (f *fakeIngest) hold(t *testing.T, n int) (request *heldRequest, release func()) {
	t.Helper()
	request = &heldRequest{arrived: make(chan struct{}), released: make(chan struct{})}
	release = sync.OnceFunc(func() { close(request.released) })
	t.Cleanup(release)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.held == nil {
		f.held = map[int]*heldRequest{}
	}
	f.held[n] = request
	return request, release
}

// requireHeld checks that the worker is inside the held request.
func (f *fakeIngest) requireHeld(t *testing.T, request *heldRequest) {
	t.Helper()
	synctest.Wait()
	select {
	case <-request.arrived:
	default:
		t.Fatal("the worker never reached the held request")
	}
	f.checked++
	if os.Getenv(heldFixtureFailureEnv) == fmt.Sprintf("%s#%d", t.Name(), f.checked) {
		t.Fatal(heldFixtureFailure)
	}
}

func (f *fakeIngest) RoundTrip(r *http.Request) (*http.Response, error) {
	defer r.Body.Close()
	var batch struct {
		Events []capturedWireEvent `json:"events"`
	}
	if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
		return nil, fmt.Errorf("decode batch: %w", err)
	}
	f.mu.Lock()
	f.requests = append(f.requests, time.Now())
	n := len(f.requests)
	held := f.held[n]
	f.mu.Unlock()
	if held != nil {
		close(held.arrived)
		select {
		case <-held.released:
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
	}
	if f.reply != nil {
		if response, err := f.reply(n, r); response != nil || err != nil {
			return response, err
		}
	}
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	ids := map[string]bool{}
	for _, ev := range batch.Events {
		if ids[ev.EventID] {
			return answer(http.StatusBadRequest, `{"error":{"code":"validation_error"}}`, ""), nil
		}
		ids[ev.EventID] = true
	}
	f.mu.Lock()
	f.accepted = append(f.accepted, batch.Events...)
	f.mu.Unlock()
	return answer(http.StatusAccepted, fmt.Sprintf(`{"accepted":%d,"rejected":0,"events":[]}`, len(batch.Events)), ""), nil
}

func answer(status int, body, retryAfter string) *http.Response {
	response := &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(bytes.NewBufferString(body)),
	}
	if retryAfter != "" {
		response.Header.Set("Retry-After", retryAfter)
	}
	return response
}

// delivered lists the accepted gameplay events, oldest first.
func (f *fakeIngest) delivered() []capturedWireEvent {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []capturedWireEvent
	for _, ev := range f.accepted {
		if ev.EventName != "filler_event" {
			out = append(out, ev)
		}
	}
	return out
}

func (f *fakeIngest) requestTimes() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]time.Time(nil), f.requests...)
}

func newVirtualClient(t *testing.T, ingest *fakeIngest, batchSize, bufferSize int) *gameplay.Client {
	t.Helper()
	core, err := shardpilot.NewClient(shardpilot.Config{
		IngestURL:                 "https://ingest.example.test",
		ServiceToken:              "test-service-token",
		WorkspaceKey:              "ws-test",
		AppKey:                    "app-test",
		EnvironmentKey:            "develop",
		Source:                    shardpilot.SourceBackend,
		BatchSize:                 batchSize,
		BufferSize:                bufferSize,
		DisableRequestCompression: true,
		HTTPClient:                &http.Client{Transport: ingest},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		// Let a failed test report its own message, not its open client.
		ctx, cancel := deadline(time.Second)
		defer cancel()
		_ = core.Close(ctx)
		time.Sleep(10 * time.Second)
	})
	return gameplay.New(core)
}

// blockQueue holds the worker inside its first request and fills the queue
// behind it. The queue stays full until the returned function is called.
func blockQueue(t *testing.T, gp *gameplay.Client, ingest *fakeIngest) (release func()) {
	t.Helper()
	first, release := ingest.hold(t, 1)
	for filled := 0; ; filled++ {
		err := gp.Core().Enqueue(shardpilot.Event{Name: "filler_event", UserID: "filler"})
		synctest.Wait()
		if errors.Is(err, shardpilot.ErrQueueFull) {
			break
		}
		if err != nil || filled > 5000 {
			t.Fatalf("fill the queue: %v after %d events", err, filled)
		}
	}
	ingest.requireHeld(t, first)
	return release
}

const (
	heldFixtureFailureEnv = "SHARDPILOT_TEST_FAIL_HELD_FIXTURE"
	heldFixtureFailure    = "forced held-request assertion failure"
)

// A test that fails while a request is held must report its own failure and let
// the other tests run. A request that stays blocked would end the whole package
// instead, because the bubble panics.
func TestFailedAssertionReleasesHeldRequests(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, fixture := range []string{
		"TestAWaitingStartComesBeforeItsOwnEvents#1",
		"TestAWaitingStartComesBeforeItsOwnEvents#2",
		"TestResourcesStayWithThePlayerAndSessionOfTheirCall#1",
	} {
		t.Run(fixture, func(t *testing.T) {
			ctx, cancel := deadline(10 * time.Second)
			defer cancel()
			name, _, _ := strings.Cut(fixture, "#")
			cmd := exec.CommandContext(ctx, executable, "-test.run=^"+name+"$", "-test.timeout=15s", "-test.v")
			// A race in the child must not look like the forced failure.
			cmd.Env = []string{heldFixtureFailureEnv + "=" + fixture, "GOMAXPROCS=2", "GORACE=halt_on_error=1"}
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(string(output), heldFixtureFailure) || strings.Contains(string(output), "panic:") {
				t.Fatalf("want the forced failure alone, got %v\n%s", err, output)
			}
		})
	}
}

func startWaiting(t *testing.T, gp *gameplay.Client, count int) []*gameplay.Progression {
	t.Helper()
	started := make([]*gameplay.Progression, count)
	for i := range started {
		started[i] = gp.StartProgression(fmt.Sprintf("player_%d", i), "match", "arena", nil)
		if !started[i].Valid() || started[i].Err() != nil {
			t.Fatalf("start %d on a full queue: valid=%v err=%v, want a working progression", i, started[i].Valid(), started[i].Err())
		}
	}
	return started
}

// requireStarts checks that the delivered events are exactly the starts of the
// given progressions, in the order of the calls.
func requireStarts(t *testing.T, ingest *fakeIngest, started []*gameplay.Progression) {
	t.Helper()
	events := ingest.delivered()
	if len(events) != len(started) {
		t.Fatalf("delivered %d gameplay events, want the %d accepted starts", len(events), len(started))
	}
	for i, ev := range events {
		if ev.EventName != "progression_start" || ev.Props["progression_id"] != started[i].ID() {
			t.Fatalf("event %d = %s %v, want the start of %s", i, ev.EventName, ev.Props["progression_id"], started[i].ID())
		}
	}
}

func deadline(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}

func requireStatus(t *testing.T, err error, status int) {
	t.Helper()
	var statusErr *shardpilot.HTTPStatusError
	if !errors.As(err, &statusErr) || statusErr.StatusCode != status {
		t.Fatalf("Close = %v, want status %d", err, status)
	}
}

func TestCloseDeliversAcceptedStartsThroughFailures(t *testing.T) {
	for _, tc := range []struct {
		name string
		// fail answers the second and the third request.
		fail func() (*http.Response, error)
		// refused marks an answer that costs the server's batch for good, but
		// not the starts behind it.
		refused bool
	}{
		{"service_unavailable", func() (*http.Response, error) { return answer(503, "", ""), nil }, false},
		{"rate_limited", func() (*http.Response, error) { return answer(429, "", "3"), nil }, false},
		{"connection_refused", func() (*http.Response, error) { return nil, errors.New("connection refused") }, false},
		{"batch_refused", func() (*http.Response, error) { return answer(400, `{"error":{"code":"validation_error"}}`, ""), nil }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ingest := &fakeIngest{reply: func(n int, _ *http.Request) (*http.Response, error) {
					if n == 2 || n == 3 {
						return tc.fail()
					}
					return nil, nil
				}}
				gp := newVirtualClient(t, ingest, 1, 2)
				release := blockQueue(t, gp, ingest)
				started := startWaiting(t, gp, 5)

				ctx, cancel := deadline(time.Minute)
				defer cancel()
				closed := make(chan error, 1)
				go func() { closed <- gp.Close(ctx) }()
				synctest.Wait()
				release()
				if err := <-closed; tc.refused {
					requireStatus(t, err, 400)
				} else if err != nil {
					t.Fatalf("Close: %v", err)
				}
				requireStarts(t, ingest, started)
			})
		})
	}
}

// A batch that is lost for good stays lost when a later attempt succeeds, so
// Close must say so.
func TestCloseReportsALossThatLaterAttemptsHide(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ingest := &fakeIngest{reply: func(n int, _ *http.Request) (*http.Response, error) {
			switch n {
			case 2:
				return answer(400, `{"error":{"code":"validation_error"}}`, ""), nil
			case 3:
				return answer(503, "", "0"), nil
			}
			return nil, nil
		}}
		gp := newVirtualClient(t, ingest, 2, 2)
		release := blockQueue(t, gp, ingest)
		started := startWaiting(t, gp, 6)

		ctx, cancel := deadline(time.Minute)
		defer cancel()
		closed := make(chan error, 1)
		go func() { closed <- gp.Close(ctx) }()
		synctest.Wait()
		release()
		requireStatus(t, <-closed, 400)
		// The refused batch held the two events queued before the starts.
		requireStarts(t, ingest, started)
		requireStatus(t, gp.Close(ctx), 400)
	})
}

// An event that met a 503 is given up after 15 minutes, because the service may
// have taken it. When that happens during Close it is a loss like any other.
func TestCloseReportsAnEventWhoseTimeRanOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		begin := time.Now()
		ingest := &fakeIngest{reply: func(int, *http.Request) (*http.Response, error) {
			if time.Since(begin) < 16*time.Minute {
				return answer(503, "", ""), nil
			}
			return nil, nil
		}}
		gp := newVirtualClient(t, ingest, 10, 10)
		startWaiting(t, gp, 1)
		time.Sleep(14 * time.Minute)
		late := startWaiting(t, gp, 1)
		time.Sleep(time.Minute)

		ctx, cancel := deadline(5 * time.Minute)
		defer cancel()
		err := gp.Close(ctx)
		requireStarts(t, ingest, late)
		if err == nil {
			t.Fatal("Close reported success although the first start was given up")
		}
	})
}

func TestClosePacesItsAttempts(t *testing.T) {
	for _, tc := range []struct {
		name       string
		budget     time.Duration
		retryAfter string
		// want lists when the requests arrive, counted from the call of Close.
		// The last one is accepted.
		want []time.Duration
	}{
		{"backoff", time.Minute, "", []time.Duration{0, time.Second}},
		{"retry_after", time.Minute, "3", []time.Duration{0, 3 * time.Second}},
		{"retry_now", time.Minute, "0", []time.Duration{0, 100 * time.Millisecond}},
		{"deadline_is_near", 800 * time.Millisecond, "", []time.Duration{0, 400 * time.Millisecond, 600 * time.Millisecond}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ingest := &fakeIngest{reply: func(n int, _ *http.Request) (*http.Response, error) {
					if n < len(tc.want) {
						return answer(503, "", tc.retryAfter), nil
					}
					return nil, nil
				}}
				gp := newVirtualClient(t, ingest, 10, 10)
				p := gp.StartProgression("player", "match", "", nil)
				if !p.Valid() {
					t.Fatal(p.Err())
				}
				ctx, cancel := deadline(tc.budget)
				defer cancel()
				begin := time.Now()
				if err := gp.Close(ctx); err != nil {
					t.Fatalf("Close: %v", err)
				}
				requireStarts(t, ingest, []*gameplay.Progression{p})
				times := ingest.requestTimes()
				if len(times) != len(tc.want) {
					t.Fatalf("%d requests, want %d", len(times), len(tc.want))
				}
				for i, at := range times {
					if at.Sub(begin) != tc.want[i] {
						t.Fatalf("request %d came %v after the call, want %v", i+1, at.Sub(begin), tc.want[i])
					}
				}
			})
		})
	}
}

// hang never answers; the request ends with its own context.
func hang(_ int, r *http.Request) (*http.Response, error) {
	<-r.Context().Done()
	return nil, r.Context().Err()
}

func TestCloseEndsWithinItsDeadline(t *testing.T) {
	unavailable := func(int, *http.Request) (*http.Response, error) { return answer(503, "", ""), nil }
	for _, tc := range []struct {
		name   string
		budget time.Duration
		reply  func(int, *http.Request) (*http.Response, error)
		// requests is the least number of requests that fit into the budget.
		requests int
	}{
		// The request under way outlasts the budget, so the worker is still in it
		// when Close ends.
		{"request_outlasts_the_deadline", time.Second, hang, 1},
		{"endpoint_never_answers", 5 * time.Second, hang, 3},
		{"endpoint_stays_unavailable", 5 * time.Second, unavailable, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ingest := &fakeIngest{reply: tc.reply}
				gp := newVirtualClient(t, ingest, 1, 2)
				release := blockQueue(t, gp, ingest)
				open := startWaiting(t, gp, 5)[0]
				release()

				ctx, cancel := deadline(tc.budget)
				defer cancel()
				begin := time.Now()
				err := gp.Close(ctx)
				if took := time.Since(begin); err == nil || took > tc.budget {
					t.Fatalf("Close = %v after %v, want an error within %v", err, took, tc.budget)
				}
				if requests := len(ingest.requestTimes()); requests < tc.requests {
					t.Fatalf("Close gave up after %d requests, want at least %d", requests, tc.requests)
				}
				// A request under way when Close ended runs into its own timeout.
				// After that the bubble refuses any goroutine that is left.
				time.Sleep(10 * time.Second)

				if err := open.Finish(gameplay.ResultEnded, nil); !errors.Is(err, shardpilot.ErrClosed) || open.Ended() {
					t.Fatalf("Finish after Close = %v (ended=%v), want ErrClosed and an open progression", err, open.Ended())
				}
				if err := open.Reopen(); !errors.Is(err, shardpilot.ErrClosed) {
					t.Fatalf("Reopen after Close = %v, want ErrClosed", err)
				}
				if p := gp.StartProgression("player", "match", "", nil); !errors.Is(p.Err(), shardpilot.ErrClosed) {
					t.Fatalf("StartProgression after Close = %v, want ErrClosed", p.Err())
				}
				if p := gp.RestoreProgression("player", "8c1f6b1e-0a7e-4d53-9d0e-3b1f2a6c7d01", "match", "", nil); !errors.Is(p.Err(), shardpilot.ErrClosed) {
					t.Fatalf("RestoreProgression after Close = %v, want ErrClosed", p.Err())
				}
			})
		})
	}
}

func TestRepeatedCloseStillReportsTheLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ingest := &fakeIngest{reply: func(n int, r *http.Request) (*http.Response, error) {
			if n == 1 {
				return hang(n, r)
			}
			return nil, nil
		}}
		gp := newVirtualClient(t, ingest, 1, 2)
		release := blockQueue(t, gp, ingest)
		startWaiting(t, gp, 5)
		release()
		for call := 1; call <= 2; call++ {
			ctx, cancel := deadline(time.Second)
			err := gp.Close(ctx)
			cancel()
			if lost := 5 - len(ingest.delivered()); err == nil && lost != 0 {
				t.Fatalf("Close call %d reported success although %d accepted starts were lost", call, lost)
			}
			// The endpoint answers again before the second call.
			time.Sleep(10 * time.Second)
		}
	})
}

func TestCloseWithAnEndedContextMayBeRepeated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ingest := &fakeIngest{}
		gp := newVirtualClient(t, ingest, 1, 2)
		release := blockQueue(t, gp, ingest)
		started := startWaiting(t, gp, 5)

		ended, cancelEnded := context.WithCancel(context.Background())
		cancelEnded()
		if err := gp.Close(ended); !errors.Is(err, context.Canceled) {
			t.Fatalf("Close = %v, want context.Canceled", err)
		}
		if p := gp.StartProgression("player", "match", "", nil); !errors.Is(p.Err(), shardpilot.ErrClosed) {
			t.Fatalf("StartProgression after Close = %v, want ErrClosed", p.Err())
		}
		release()
		ctx, cancel := deadline(time.Minute)
		defer cancel()
		if err := gp.Close(ctx); err != nil {
			t.Fatalf("second Close: %v", err)
		}
		requireStarts(t, ingest, started)
	})
}

func TestCloseDoesNotRetryPastWhatItsContextAllows(t *testing.T) {
	bounded := func() (context.Context, context.CancelFunc) { return deadline(5 * time.Second) }
	for _, tc := range []struct {
		name       string
		retryAfter string
		context    func() (context.Context, context.CancelFunc)
		close      func(*gameplay.Client, context.Context) error
	}{
		{"no_deadline", "", func() (context.Context, context.CancelFunc) { return context.WithCancel(context.Background()) }, (*gameplay.Client).Close},
		{"server_asks_for_longer", "30", bounded, (*gameplay.Client).Close},
		// The core client's own Close keeps its one final attempt.
		{"core_close", "", bounded, func(gp *gameplay.Client, ctx context.Context) error { return gp.Core().Close(ctx) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ingest := &fakeIngest{reply: func(int, *http.Request) (*http.Response, error) {
					return answer(503, "", tc.retryAfter), nil
				}}
				gp := newVirtualClient(t, ingest, 10, 10)
				if p := gp.StartProgression("player", "match", "", nil); !p.Valid() {
					t.Fatal(p.Err())
				}
				ctx, cancel := tc.context()
				defer cancel()
				begin := time.Now()
				requireStatus(t, tc.close(gp, ctx), 503)
				if took, attempts := time.Since(begin), len(ingest.requestTimes()); took != 0 || attempts != 1 {
					t.Fatalf("Close took %v and %d requests, want one attempt and no wait", took, attempts)
				}
			})
		})
	}
}

func TestWaitingStartIsSentAsItWasCalled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ingest := &fakeIngest{}
		gp := newVirtualClient(t, ingest, 1, 2)
		release := blockQueue(t, gp, ingest)

		called := time.Now().UTC()
		dropped := gp.Core().Snapshot().Dropped
		team := map[string]any{"name": "red"}
		p := gp.StartProgression("player", "match", "arena", &gameplay.StartOptions{Props: map[string]any{"team": team}})
		if !p.Valid() {
			t.Fatal(p.Err())
		}
		team["name"] = "blue"
		time.Sleep(time.Second)
		if got := gp.Core().Snapshot().Dropped; got != dropped {
			t.Fatalf("Dropped went from %d to %d while the accepted start waited", dropped, got)
		}

		release()
		ctx, cancel := deadline(time.Minute)
		defer cancel()
		if err := gp.Close(ctx); err != nil {
			t.Fatalf("Close: %v", err)
		}
		requireStarts(t, ingest, []*gameplay.Progression{p})
		ev := ingest.delivered()[0]
		if sent, _ := ev.Props["team"].(map[string]any); sent["name"] != "red" {
			t.Fatalf("team = %v, want the value of the call", ev.Props["team"])
		}
		if sent, err := time.Parse(time.RFC3339Nano, ev.EventTS); err != nil || !sent.Equal(called) {
			t.Fatalf("event_ts = %q, want the time of the call %v", ev.EventTS, called)
		}
	})
}

// A progression whose start still waits takes nothing else, also when the queue
// has room; other calls may use that room.
func TestAWaitingStartComesBeforeItsOwnEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ingest := &fakeIngest{}
		gp := newVirtualClient(t, ingest, 1, 2)
		third, releaseThird := ingest.hold(t, 3)
		restored := gp.RestoreProgression("player_a", "8c1f6b1e-0a7e-4d53-9d0e-3b1f2a6c7d01", "match", "arena", nil)
		release := blockQueue(t, gp, ingest)
		started := startWaiting(t, gp, 2)
		for call, err := range map[string]error{
			"Finish of a waiting start":   started[1].Finish(gameplay.ResultSuccess, nil),
			"Finish of an earlier match":  restored.Finish(gameplay.ResultSuccess, nil),
			"Earn in an earlier match":    gp.Earn("player_a", "gems", 5, "match_reward", &gameplay.ResourceOptions{Progression: restored}),
			"an event of the application": gp.Core().Enqueue(shardpilot.Event{Name: "own_event", UserID: "player_a"}),
		} {
			if gameplay.ErrorCode(err) != "queue_full" {
				t.Fatalf("%s on a full queue = %v, want queue_full", call, err)
			}
		}

		// The worker takes the two queued events: the first place goes to the
		// first waiting start, the second one stays open. It stops in the request
		// of the second.
		release()
		ingest.requireHeld(t, third)
		own := &gameplay.ResourceOptions{Progression: started[1]}
		for call, err := range map[string]error{
			"Finish": started[1].Finish(gameplay.ResultSuccess, nil),
			"Earn":   gp.Earn("player_1", "gems", 5, "match_reward", own),
			"Spend":  gp.Spend("player_1", "gems", 5, "shop_purchase", own),
		} {
			if gameplay.ErrorCode(err) != "queue_full" {
				t.Fatalf("%s before its own start = %v, want queue_full", call, err)
			}
		}
		if started[1].Ended() {
			t.Fatal("a Finish refused with queue_full ended its progression")
		}
		if err := restored.Finish(gameplay.ResultSuccess, nil); err != nil {
			t.Fatalf("Finish of an earlier match while there is room: %v", err)
		}

		releaseThird()
		synctest.Wait()
		complete := map[string]bool{}
		for _, p := range started {
			if err := p.Finish(gameplay.ResultSuccess, nil); err != nil {
				t.Fatalf("Finish once the start had left: %v", err)
			}
			complete[p.ID()] = true
			synctest.Wait()
		}
		ctx, cancel := deadline(time.Minute)
		defer cancel()
		if err := gp.Close(ctx); err != nil {
			t.Fatalf("Close: %v", err)
		}
		var ofStarted []capturedWireEvent
		for _, ev := range ingest.delivered() {
			if ev.Props["progression_id"] != restored.ID() {
				ofStarted = append(ofStarted, ev)
			}
		}
		requireStartsBeforeEnds(t, ofStarted, complete)
	})
}

// requireStartsBeforeEnds checks that every progression has at most one start
// and one end on the wire and that no end came without its start before it.
// Those in complete must have both.
func requireStartsBeforeEnds(t *testing.T, events []capturedWireEvent, complete map[string]bool) {
	t.Helper()
	starts, ends := map[string]int{}, map[string]int{}
	for i, ev := range events {
		id, _ := ev.Props["progression_id"].(string)
		switch ev.EventName {
		case "progression_start":
			starts[id]++
		case "progression_end":
			ends[id]++
			if starts[id] != 1 {
				t.Fatalf("event %d ends %s, whose start was not delivered before it", i, id)
			}
		}
		if starts[id] > 1 || ends[id] > 1 {
			t.Fatalf("event %d repeats %s of %s", i, ev.EventName, id)
		}
	}
	for id := range complete {
		if starts[id] != 1 || ends[id] != 1 {
			t.Fatalf("%s: %d starts and %d ends were delivered, want one of each", id, starts[id], ends[id])
		}
	}
}

func TestWaitingStartsAreBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const limit = 1000
		ingest := &fakeIngest{}
		gp := newVirtualClient(t, ingest, 1, 2)
		release := blockQueue(t, gp, ingest)
		started := startWaiting(t, gp, limit)

		over := gp.StartProgression("player", "match", "arena", nil)
		if over.Valid() || gameplay.ErrorCode(over.Err()) != "queue_full" {
			t.Fatalf("start %d: valid=%v err=%v, want queue_full", limit+1, over.Valid(), over.Err())
		}
		if err := over.Finish(gameplay.ResultEnded, nil); gameplay.ErrorCode(err) != "queue_full" {
			t.Fatalf("Finish of the refused start = %v, want queue_full", err)
		}

		release()
		ctx, cancel := deadline(time.Minute)
		defer cancel()
		if err := gp.Close(ctx); err != nil {
			t.Fatalf("Close: %v", err)
		}
		requireStarts(t, ingest, started)
	})
}

// A host may close the client it gave to New itself; the waiting starts are part
// of that client's queue.
func TestCoreCloseDeliversWaitingStarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ingest := &fakeIngest{}
		gp := newVirtualClient(t, ingest, 1, 2)
		release := blockQueue(t, gp, ingest)
		started := startWaiting(t, gp, 5)
		release()
		ctx, cancel := deadline(time.Minute)
		defer cancel()
		if err := gp.Core().Close(ctx); err != nil {
			t.Fatalf("Close: %v", err)
		}
		requireStarts(t, ingest, started)
	})
}

func TestDenialEmptiesWaitingStarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ingest := &fakeIngest{}
		gp := newVirtualClient(t, ingest, 1, 2)
		release := blockQueue(t, gp, ingest)
		emptied := startWaiting(t, gp, 3)
		before := gp.Core().Snapshot().Dropped

		if _, err := gp.Core().SetConsent(false); err != nil {
			t.Fatal(err)
		}
		if _, err := gp.Core().SetConsent(true); err != nil {
			t.Fatal(err)
		}
		// The two queued fillers, the three waiting starts and the filler in the
		// request that the denial aborts.
		synctest.Wait()
		if got := gp.Core().Snapshot().Dropped - before; got != 6 {
			t.Fatalf("the denial dropped %d events, want 6", got)
		}
		after := startWaiting(t, gp, 2)
		release()
		ctx, cancel := deadline(time.Minute)
		defer cancel()
		if err := gp.Flush(ctx); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		requireStarts(t, ingest, after)
		for i, p := range emptied {
			if err := p.Finish(gameplay.ResultEnded, nil); gameplay.ErrorCode(err) != "consent_denied" {
				t.Fatalf("Finish of emptied progression %d = %v, want consent_denied", i, err)
			}
		}
		if err := gp.Close(ctx); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

// Eight rooms run matches against a slow ingest that fails now and then, through
// a queue of four. Whatever was answered with success must arrive once and in
// order.
func TestConcurrentMatchesLoseNothing(t *testing.T) {
	const rooms, matches = 8, 25
	for _, flipConsent := range []bool{false, true} {
		t.Run(fmt.Sprintf("consent_flips_%v", flipConsent), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ingest := &fakeIngest{reply: func(n int, r *http.Request) (*http.Response, error) {
					select {
					case <-time.After(3 * time.Millisecond):
					case <-r.Context().Done():
						return nil, r.Context().Err()
					}
					if n%7 == 0 {
						return answer(503, "", "0"), nil
					}
					return nil, nil
				}}
				gp := newVirtualClient(t, ingest, 3, 4)

				var mu sync.Mutex
				complete := map[string]bool{}
				var wg sync.WaitGroup
				for room := range rooms {
					wg.Add(1)
					go func() {
						defer wg.Done()
						player := fmt.Sprintf("player_%d", room)
						for range matches {
							p := gp.StartProgression(player, "match", "arena", nil)
							if !p.Valid() {
								if !flipConsent {
									t.Errorf("start refused: %v", p.Err())
								}
								time.Sleep(time.Millisecond)
								continue
							}
							time.Sleep(time.Duration(1+room) * time.Millisecond)
							for {
								err := p.Finish(gameplay.ResultSuccess, nil)
								if errors.Is(err, shardpilot.ErrQueueFull) {
									time.Sleep(time.Millisecond)
									continue
								}
								if err == nil {
									mu.Lock()
									complete[p.ID()] = true
									mu.Unlock()
								} else if !flipConsent || !errors.Is(err, shardpilot.ErrConsentDenied) {
									t.Errorf("Finish: %v", err)
								}
								break
							}
						}
					}()
				}
				if flipConsent {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for range 20 {
							time.Sleep(7 * time.Millisecond)
							_, denyErr := gp.Core().SetConsent(false)
							_, grantErr := gp.Core().SetConsent(true)
							if err := errors.Join(denyErr, grantErr); err != nil {
								t.Errorf("SetConsent: %v", err)
							}
						}
					}()
				}
				wg.Wait()

				ctx, cancel := deadline(time.Minute)
				defer cancel()
				if err := gp.Close(ctx); err != nil {
					t.Fatalf("Close: %v", err)
				}
				if flipConsent {
					// A denial drops what is queued, so nothing has to be complete.
					complete = nil
				} else if len(complete) != rooms*matches {
					t.Fatalf("%d matches ended, want %d", len(complete), rooms*matches)
				}
				requireStartsBeforeEnds(t, ingest.delivered(), complete)
			})
		})
	}
}

// Close comes while the rooms still play, faster than the ingest takes their
// events. Each call was either answered with success, and then its event arrives,
// or refused.
func TestCloseDuringPlayDeliversWhatWasAccepted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ingest := &fakeIngest{reply: func(n int, r *http.Request) (*http.Response, error) {
			time.Sleep(40 * time.Millisecond)
			if n%5 == 0 {
				return answer(503, "", "0"), nil
			}
			return nil, nil
		}}
		gp := newVirtualClient(t, ingest, 3, 4)
		var mu sync.Mutex
		wantStarts, wantEnds := map[string]bool{}, map[string]bool{}
		var wg sync.WaitGroup
		for room := range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					p := gp.StartProgression(fmt.Sprintf("player_%d", room), "match", "arena", nil)
					if errors.Is(p.Err(), shardpilot.ErrClosed) {
						return
					}
					if !p.Valid() {
						t.Errorf("start refused: %v", p.Err())
						return
					}
					mu.Lock()
					wantStarts[p.ID()] = true
					mu.Unlock()
					time.Sleep(time.Duration(200+20*room) * time.Millisecond)
					if err := p.Finish(gameplay.ResultSuccess, nil); err == nil {
						mu.Lock()
						wantEnds[p.ID()] = true
						mu.Unlock()
					} else if !errors.Is(err, shardpilot.ErrQueueFull) && !errors.Is(err, shardpilot.ErrClosed) {
						t.Errorf("Finish: %v", err)
					}
				}
			}()
		}
		time.Sleep(5 * time.Second)
		ctx, cancel := deadline(5 * time.Minute)
		defer cancel()
		if err := gp.Close(ctx); err != nil {
			t.Fatalf("Close: %v", err)
		}
		wg.Wait()

		events := ingest.delivered()
		t.Logf("%d matches began, %d of them ended before the close", len(wantStarts), len(wantEnds))
		requireStartsBeforeEnds(t, events, wantEnds)
		if len(wantEnds) == 0 || len(events) != len(wantStarts)+len(wantEnds) {
			t.Fatalf("delivered %d events, want %d starts and %d ends", len(events), len(wantStarts), len(wantEnds))
		}
	})
}

// liveMatch has a JSON form that reads its own progression.
type liveMatch struct{ progression *gameplay.Progression }

func (m liveMatch) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]int64{"elapsed_ms": m.progression.ElapsedMS()})
}

// room is the usual shape of a game's state: one lock around everything, held
// while the tick calls the progression and while the room is encoded.
type room struct {
	mu          sync.Mutex
	progression *gameplay.Progression
	encoding    chan struct{}
	ticking     chan struct{}
}

func (r *room) MarshalJSON() ([]byte, error) {
	// Let the tick take the lock first.
	r.encoding <- struct{}{}
	<-r.ticking
	r.mu.Lock()
	defer r.mu.Unlock()
	return []byte(`{"players":8}`), nil
}

func (r *room) tick() {
	for range r.encoding {
		r.mu.Lock()
		r.ticking <- struct{}{}
		r.progression.ElapsedMS()
		r.mu.Unlock()
	}
}

func TestFinishTakesPropsThatUseTheProgression(t *testing.T) {
	// On the real clock: a goroutine that waits for a mutex stops virtual time.
	for name, value := range map[string]func(*testing.T, *gameplay.Progression) any{
		"reads_its_progression": func(_ *testing.T, p *gameplay.Progression) any { return liveMatch{p} },
		"shares_a_lock_with_the_tick": func(t *testing.T, p *gameplay.Progression) any {
			r := &room{progression: p, encoding: make(chan struct{}), ticking: make(chan struct{})}
			go r.tick()
			t.Cleanup(func() { close(r.encoding) })
			return r
		},
	} {
		t.Run(name, func(t *testing.T) {
			gp := newVirtualClient(t, &fakeIngest{}, 10, 10)
			p := gp.StartProgression("player", "match", "", nil)
			if !p.Valid() {
				t.Fatal(p.Err())
			}
			props := map[string]any{"room": value(t, p)}
			finished := make(chan error, 1)
			go func() { finished <- p.Finish(gameplay.ResultSuccess, &gameplay.FinishOptions{Props: props}) }()
			select {
			case err := <-finished:
				if err != nil {
					t.Fatalf("Finish: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Finish never returned")
			}
			ctx, cancel := deadline(5 * time.Second)
			defer cancel()
			if err := gp.Close(ctx); err != nil {
				t.Fatalf("Close: %v", err)
			}
		})
	}
}

// changing counts how often it is encoded, and has a JSON form only once.
type changing struct{ encoded int }

func (c *changing) MarshalJSON() ([]byte, error) {
	if c.encoded++; c.encoded > 1 {
		return nil, errors.New("encoded again")
	}
	return []byte(`"once"`), nil
}

// A value is encoded in the call and never again: what was accepted is what is
// sent, and no code of the game runs later, on another goroutine or under a lock.
func TestEveryCallEncodesItsPropsOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ingest := &fakeIngest{}
		gp := newVirtualClient(t, ingest, 10, 10)
		p := gp.StartProgression("player", "match", "", nil)
		for call, do := range map[string]func(map[string]any) error{
			"StartProgression": func(props map[string]any) error {
				return gp.StartProgression("player", "round", "", &gameplay.StartOptions{Props: props}).Err()
			},
			"Finish": func(props map[string]any) error {
				return p.Finish(gameplay.ResultSuccess, &gameplay.FinishOptions{Props: props})
			},
			"Earn": func(props map[string]any) error {
				return gp.Earn("player", "gems", 5, "daily_bonus", &gameplay.ResourceOptions{Props: props})
			},
			"Spend": func(props map[string]any) error {
				return gp.Spend("player", "gems", 5, "shop_purchase", &gameplay.ResourceOptions{Props: props})
			},
		} {
			value := &changing{}
			if err := do(map[string]any{"call": call, "value": value}); err != nil {
				t.Fatalf("%s: %v", call, err)
			}
			if value.encoded != 1 {
				t.Fatalf("%s encoded its property %d times, want once", call, value.encoded)
			}
		}
		ctx, cancel := deadline(time.Minute)
		defer cancel()
		if err := gp.Close(ctx); err != nil {
			t.Fatalf("Close: %v", err)
		}
		sent := 0
		for _, ev := range ingest.delivered() {
			if ev.Props["call"] != nil && ev.Props["value"] == "once" {
				sent++
			}
		}
		if sent != 4 {
			t.Fatalf("%d of 4 calls arrived with their property", sent)
		}
	})
}

// A message that is delivered twice makes the game call Earn twice with one
// EventID. The player gets the reward once, and nobody else loses theirs.
func TestRepeatedEventIDCostsNoOtherPlayer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ingest := &fakeIngest{}
		gp := newVirtualClient(t, ingest, 25, 100)
		const repeated = "2dfb9dbf-b7fa-5dd1-a311-aa0616c0bd9f"
		for player := range 10 {
			if err := gp.Earn(fmt.Sprintf("player_%d", player), "gems", 5, "daily_bonus", nil); err != nil {
				t.Fatal(err)
			}
			if player == 3 || player == 7 {
				if err := gp.Earn("player_paid", "gems", 100, "purchase", &gameplay.ResourceOptions{EventID: repeated}); err != nil {
					t.Fatalf("Earn with a repeated EventID: %v", err)
				}
			}
		}
		// All of them are in one batch before it is sent.
		synctest.Wait()
		ctx, cancel := deadline(time.Minute)
		defer cancel()
		if err := gp.Close(ctx); err != nil {
			t.Fatalf("Close: %v", err)
		}
		paid, others := 0, 0
		for _, ev := range ingest.delivered() {
			if ev.EventID == repeated {
				paid++
			} else {
				others++
			}
		}
		if paid != 1 || others != 10 {
			t.Fatalf("the repeated reward arrived %d times and %d of 10 other rewards arrived", paid, others)
		}
	})
}

// A resource call belongs to the player and the session it was made with, also
// when the backend names another player for the same match before it is sent.
func TestResourcesStayWithThePlayerAndSessionOfTheirCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ingest := &fakeIngest{}
		gp := newVirtualClient(t, ingest, 1, 20)
		// The worker is held in its first request, so everything below is still
		// unsent when the next player is named.
		first, release := ingest.hold(t, 1)
		match := gp.StartProgression("player_1", "match", "arena", &gameplay.StartOptions{SessionID: "session_1"})
		ingest.requireHeld(t, first)
		// The same match under another player, by its own handle and by a second one.
		other := gp.RestoreProgression("player_3", match.ID(), "match", "arena", &gameplay.RestoreOptions{SessionID: "session_3"})
		calls := []struct {
			do              func(string, string, float64, string, *gameplay.ResourceOptions) error
			player, session string
			progression     *gameplay.Progression
		}{
			{gp.Earn, "player_1", "session_1", match},
			{gp.Earn, "player_2", "session_2", match},
			{gp.Spend, "player_3", "session_3", other},
			{gp.Spend, "player_1", "session_1b", match},
			{gp.Earn, "player_2", "", other},
		}
		for i, call := range calls {
			reason := "match_reward"
			if err := call.do(call.player, "gems", float64(i+1), reason, &gameplay.ResourceOptions{
				Progression: call.progression, SessionID: call.session,
			}); err != nil {
				t.Fatalf("call %d: %v", i, err)
			}
		}
		if err := match.Finish(gameplay.ResultSuccess, nil); err != nil {
			t.Fatal(err)
		}
		release()
		ctx, cancel := deadline(time.Minute)
		defer cancel()
		if err := gp.Close(ctx); err != nil {
			t.Fatalf("Close: %v", err)
		}

		resources := 0
		for _, ev := range ingest.delivered() {
			want := calls[0]
			if ev.EventName == "economy_tx" {
				amount, _ := ev.Props["amount"].(float64)
				want = calls[int(amount)-1]
				resources++
			}
			if ev.UserID != want.player || ev.SessionID != want.session || ev.Props["progression_id"] != match.ID() {
				t.Fatalf("%s %v went out for %s in %q, want %s in %q", ev.EventName, ev.Props["amount"], ev.UserID, ev.SessionID, want.player, want.session)
			}
		}
		if resources != len(calls) {
			t.Fatalf("%d resource events arrived, want %d", resources, len(calls))
		}
	})
}
