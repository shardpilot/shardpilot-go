package shardpilot

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// An admitted cycle always samples the client clock for revalidation.
// Run just the experiment worker so no other caller can contribute a sample.
type experimentProbeClock struct{ calls atomic.Int64 }

func (p *experimentProbeClock) Now() time.Time {
	p.calls.Add(1)
	return time.Now()
}

func TestExperimentWorkerIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := new(experimentProbeClock)
		ctx, cancel := context.WithCancel(context.Background())
		c := &Client{clock: clock, exp: newExperimentsState(Config{}), stop: make(chan struct{}), expLaneCtx: ctx, expLaneCancel: cancel, expLaneDone: make(chan struct{})}
		go c.runExperimentsLane()
		defer func() { close(c.stop); <-c.expLaneDone }()
		synctest.Wait()
		start := clock.calls.Load()
		time.Sleep(10*time.Second + time.Millisecond)
		synctest.Wait()
		n := clock.calls.Load() - start
		t.Logf("idle clock samples in ten seconds: %d", n)
		if n != 0 {
			t.Fatal("idle worker woke without work")
		}
	})
}

func TestExperimentWakeCoalesces(t *testing.T) {
	e := newExperimentsState(Config{})
	for range 1000 {
		e.signalWork()
	}
	if got := len(e.wake); got != 1 {
		t.Fatalf("queued notifications = %d, want one", got)
	}
}

func newScheduledExperimentClient(t *testing.T, script *expScript) *Client {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc(expAssignmentRoute, script.handler(t))
	mux.HandleFunc(expExposureApplyRoute, script.apply.handler(t))
	mux.HandleFunc("/", new(expWireCapture).handler(t))
	c := newExperimentClient(t, "https://example.test", func(cfg *Config) {
		cfg.HTTPClient = &http.Client{Transport: apiDecisionForwarder(func(req *http.Request) (*http.Response, error) {
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, req)
			return w.Result(), nil
		})}
	})
	c.exp.mu.Lock()
	c.exp.jitterFn = func() float64 { return .5 }
	c.exp.laneParkedForTests = false
	c.exp.mu.Unlock()
	synctest.Wait()
	time.Sleep(2 * time.Second)
	return c
}

func TestExperimentWorkerDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		script := new(expScript)
		body := expAssignedServedBody(expServedTrio)
		script.push(200, body)
		script.pushRetryAfter(503, "", "30")
		script.push(200, body)
		c := newScheduledExperimentClient(t, script)
		defer c.Close(context.Background())
		fetchAssignment(t, c, expTestScopeKey)
		check := func(gets, posts int) {
			t.Helper()
			synctest.Wait()
			if script.requestCount() != gets || len(script.apply.requestsSoFar()) != posts {
				t.Fatalf("fetch/apply = %d/%d, want %d/%d", script.requestCount(), len(script.apply.requestsSoFar()), gets, posts)
			}
		}
		check(1, 0)
		time.Sleep(300*time.Second - time.Millisecond)
		check(1, 0)
		time.Sleep(time.Millisecond)
		check(2, 0)
		c.ApplyExperimentVariant(expTestScopeKey)
		check(2, 0)
		time.Sleep(30*time.Second - time.Millisecond)
		check(2, 0)
		time.Sleep(time.Millisecond)
		check(3, 1)
		if c.owedExperimentExposureCount() != 0 {
			t.Fatal("application not sealed")
		}
	})
}

func TestExperimentWorkerWakesForApply(t *testing.T) {
	for _, subject := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			script := new(expScript)
			script.push(200, expAssignedServedBody(expServedTrio))
			c := newScheduledExperimentClient(t, script)
			defer c.Close(context.Background())
			if subject {
				s := newSubjectOrFail(t, c, expSubjectA, "player-a")
				subjectFetchOrFail(t, s)
				synctest.Wait()
				s.Apply(expTestScopeKey)
			} else {
				fetchAssignment(t, c, expTestScopeKey)
				synctest.Wait()
				c.ApplyExperimentVariant(expTestScopeKey)
			}
			synctest.Wait()
			if len(script.apply.requestsSoFar()) != 1 {
				t.Fatalf("subject=%t: expected one immediate apply", subject)
			}
		})
	}
}

func TestExperimentWorkerSkipsBlockedWork(t *testing.T) {
	e := newExperimentsState(Config{})
	c := &Client{exp: e, clock: realClock{}}
	head := &expOwedExposure{entry: &expEntry{AssignmentUnit: experimentAssignmentUnitClientID}}
	e.pendingExposure["sale"] = []*expOwedExposure{head}
	if _, armed := c.nextExperimentWait(false); armed {
		t.Fatal("age confirmation must wake the worker, not a periodic retry")
	}
	e.ageConfirmed = map[string]bool{"sale": true}
	e.applyBlocked = true
	if _, armed := c.nextExperimentWait(false); armed {
		t.Fatal("authorization must release a blocked application")
	}
	e.durableClearPending = true
	if delay, armed := c.nextExperimentWait(false); !armed || delay > 0 {
		t.Fatal("local persistence was held by the network gate")
	}
	e.durableClearPending = false
	head.sealed = &expSealedFact{}
	if delay, armed := c.nextExperimentWait(false); !armed || delay > 0 {
		t.Fatal("sealed fact was held by the network gate")
	}
}

func TestExperimentWorkerCancellationWhileIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		c := &Client{exp: newExperimentsState(Config{}), clock: realClock{}, expLaneCtx: ctx, expLaneCancel: cancel, expLaneDone: make(chan struct{}), stop: make(chan struct{})}
		go c.runExperimentsLane()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case <-c.expLaneDone:
		default:
			close(c.stop)
			t.Fatal("worker did not exit after cancellation")
		}
	})
}
