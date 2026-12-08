package shardpilot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFlushPublishesQueuedEvents(t *testing.T) {
	var received atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request batchRequest
		if err := json.NewDecoder(ingestRequestBody(t, r)).Decode(&request); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		received.Add(int64(len(request.Events)))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(fmt.Sprintf(`{"accepted":%d,"rejected":0,"duplicates":0}`, len(request.Events))))
	}))
	defer server.Close()

	client := newTestClient(t, server.URL)
	defer client.Close(context.Background())

	if err := client.Enqueue(Event{ID: "2b86aef7-b63e-5a03-b3dd-b7f78898568b", Name: "queued_one"}); err != nil {
		t.Fatalf("enqueue first: %v", err)
	}
	if err := client.Enqueue(Event{ID: "a2dd3b16-4a48-5886-bcb1-a2c9391711af", Name: "queued_two"}); err != nil {
		t.Fatalf("enqueue second: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := client.Flush(ctx); err != nil {
		t.Fatalf("Flush returned error: %v", err)
	}

	if received.Load() != 2 {
		t.Fatalf("expected 2 events, got %d", received.Load())
	}
	stats := client.Snapshot()
	if stats.Enqueued != 2 {
		t.Fatalf("expected enqueued 2, got %d", stats.Enqueued)
	}
	if stats.Accepted != 2 {
		t.Fatalf("expected accepted 2, got %d", stats.Accepted)
	}
}

func TestCloseRejectsNewEvents(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":0,"rejected":0,"duplicates":0}`))
	}))
	defer server.Close()

	client := newTestClient(t, server.URL)
	if err := client.Close(context.Background()); err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
	if err := client.Enqueue(Event{Name: "after_close"}); err != ErrClosed {
		t.Fatalf("expected ErrClosed after Close, got %v", err)
	}
	if stats := client.Snapshot(); stats.Enqueued != 0 {
		t.Fatalf("expected closed enqueue not to increment Enqueued, got %d", stats.Enqueued)
	}
	if err := client.Track(context.Background(), Event{Name: "track_after_close"}); err != ErrClosed {
		t.Fatalf("expected ErrClosed from Track after Close, got %v", err)
	}
}

func TestEnqueueRejectsInvalidEvent(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":0,"rejected":0,"duplicates":0}`))
	}))
	defer server.Close()

	client := newTestClient(t, server.URL)
	defer client.Close(context.Background())

	if err := client.Enqueue(Event{Name: "   "}); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("expected ErrInvalidEvent, got %v", err)
	}
	if stats := client.Snapshot(); stats.Enqueued != 0 {
		t.Fatalf("expected invalid enqueue not to increment Enqueued, got %d", stats.Enqueued)
	}
}

func TestCloseRacingWithEnqueueRejectsPostCloseEvent(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":0,"rejected":0,"duplicates":0}`))
	}))
	defer server.Close()

	client := newTestClient(t, server.URL)

	closeStarted := make(chan struct{})
	closeDone := make(chan error, 1)
	go func() {
		close(closeStarted)
		closeDone <- client.Close(context.Background())
	}()
	<-closeStarted
	waitForClientClosed(t, client)

	enqueueDone := make(chan error, 1)
	go func() {
		enqueueDone <- client.Enqueue(Event{Name: "racing_event"})
	}()

	if err := <-enqueueDone; err != ErrClosed {
		t.Fatalf("expected racing enqueue after close start to return ErrClosed, got %v", err)
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
	if stats := client.Snapshot(); stats.Enqueued != 0 {
		t.Fatalf("expected racing closed enqueue not to increment Enqueued, got %d", stats.Enqueued)
	}
}

func TestCloseRacingWithTrackRejectsPostCloseEvent(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":1,"rejected":0,"duplicates":0}`))
	}))
	defer server.Close()

	client := newTestClient(t, server.URL)

	closeStarted := make(chan struct{})
	closeDone := make(chan error, 1)
	go func() {
		close(closeStarted)
		closeDone <- client.Close(context.Background())
	}()
	<-closeStarted
	waitForClientClosed(t, client)

	trackDone := make(chan error, 1)
	go func() {
		trackDone <- client.Track(context.Background(), Event{Name: "racing_track"})
	}()

	if err := <-trackDone; err != ErrClosed {
		t.Fatalf("expected racing Track after close start to return ErrClosed, got %v", err)
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("expected no Track publish after close start, got %d requests", got)
	}
}

func TestEnqueueIsNotBlockedBySlowTrackPublish(t *testing.T) {
	requestStarted := make(chan string, 1)
	releaseRequest := make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseRequest) })
	var started atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if started.CompareAndSwap(false, true) {
			requestStarted <- blockedFixtureEventName(t, r)
			<-releaseRequest
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":1,"rejected":0,"duplicates":0}`))
	}))
	defer server.Close()

	client := newTestClient(t, server.URL)
	defer client.Close(context.Background())
	defer release()

	trackDone := make(chan error, 1)
	go func() {
		trackDone <- client.Track(context.Background(), Event{Name: "slow_track"})
	}()
	requireBlockedFixtureRequest(t, requestStarted, "slow_track")

	enqueueDone := make(chan error, 1)
	go func() {
		enqueueDone <- client.Enqueue(Event{Name: "queued_while_track_publishes"})
	}()

	select {
	case err := <-enqueueDone:
		if err != nil {
			t.Fatalf("Enqueue returned error: %v", err)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("Enqueue blocked behind slow Track network publish")
	}

	failBlockedFixtureAssertion(t)
	release()
	if err := <-trackDone; err != nil {
		t.Fatalf("Track returned error: %v", err)
	}
}

func TestCloseWaitsForInFlightTrack(t *testing.T) {
	requestStarted := make(chan string, 1)
	releaseRequest := make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseRequest) })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestStarted <- blockedFixtureEventName(t, r)
		<-releaseRequest
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":1,"rejected":0,"duplicates":0}`))
	}))
	defer server.Close()

	client := newTestClient(t, server.URL)
	defer client.Close(context.Background())
	defer release()

	trackDone := make(chan error, 1)
	go func() {
		trackDone <- client.Track(context.Background(), Event{Name: "in_flight_track"})
	}()
	requireBlockedFixtureRequest(t, requestStarted, "in_flight_track")

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- client.Close(context.Background())
	}()
	waitForClientClosed(t, client)

	select {
	case err := <-closeDone:
		t.Fatalf("Close completed before in-flight Track finished: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	failBlockedFixtureAssertion(t)
	release()

	if err := <-trackDone; err != nil {
		t.Fatalf("Track returned error: %v", err)
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("Close returned error: %v", err)
	}
}

func TestCloseWithCanceledContextReturnsWhileTrackInFlight(t *testing.T) {
	requestStarted := make(chan string, 1)
	releaseRequest := make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseRequest) })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestStarted <- blockedFixtureEventName(t, r)
		<-releaseRequest
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":1,"rejected":0,"duplicates":0}`))
	}))
	defer server.Close()

	client := newTestClient(t, server.URL)
	defer client.Close(context.Background())
	defer release()

	trackDone := make(chan error, 1)
	go func() {
		trackDone <- client.Track(context.Background(), Event{Name: "in_flight_track"})
	}()
	requireBlockedFixtureRequest(t, requestStarted, "in_flight_track")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := client.Close(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline error while Track is in-flight, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("Close waited too long for in-flight Track after context deadline: %s", elapsed)
	}
	if err := client.Enqueue(Event{Name: "after_close_start"}); err != ErrClosed {
		t.Fatalf("expected Enqueue after Close start to return ErrClosed, got %v", err)
	}

	failBlockedFixtureAssertion(t)
	release()
	if err := <-trackDone; err != nil {
		t.Fatalf("Track returned error: %v", err)
	}
	if err := client.Close(context.Background()); err != nil {
		t.Fatalf("second Close with valid context returned error: %v", err)
	}
}

func TestCloseWithCanceledContextDoesNotPublishAfterDeadline(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":1,"rejected":0,"duplicates":0}`))
	}))
	defer server.Close()

	client := newTestClient(t, server.URL)
	if err := client.Enqueue(Event{Name: "queued_before_expired_close"}); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := client.Close(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled Close error, got %v", err)
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("expected no publish after Close context cancellation, got %d requests", got)
	}
}

func TestRepeatedCloseReturnsFirstFlushFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`temporary failure body that must not leak`))
	}))
	defer server.Close()

	client := newTestClient(t, server.URL)
	if err := client.Enqueue(Event{Name: "queued_before_failed_close"}); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}

	firstErr := client.Close(context.Background())
	if firstErr == nil {
		t.Fatal("expected first Close to return flush failure")
	}
	secondErr := client.Close(context.Background())
	if secondErr == nil {
		t.Fatal("expected repeated Close to return first failure")
	}
	if secondErr.Error() != firstErr.Error() {
		t.Fatalf("expected repeated Close error %q, got %q", firstErr.Error(), secondErr.Error())
	}
}

// blockedConsentClient returns a client whose consent send is in flight and
// blocked in the handler until release is called. Cleanup releases it first.
func blockedConsentClient(t *testing.T) (*Client, func()) {
	t.Helper()
	consentStarted := make(chan struct{}, 1)
	releaseConsent := make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseConsent) })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/consent" {
			consentStarted <- struct{}{}
			<-releaseConsent
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":1,"rejected":0,"duplicates":0}`))
	}))
	t.Cleanup(server.Close)

	client, err := NewClient(Config{
		IngestURL:      server.URL,
		ServiceToken:   "test-token",
		WorkspaceKey:   "workspace-test",
		AppKey:         "app-test",
		EnvironmentKey: "develop",
		Source:         SourceBackend,
		AnonymousID:    "anon-actor",
		FlushInterval:  time.Hour,
		HTTPTimeout:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { client.Close(context.Background()) })
	t.Cleanup(release)
	if _, err := client.SetConsent(true); err != nil {
		t.Fatalf("SetConsent: %v", err)
	}
	select {
	case <-consentStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("consent send never reached the server")
	}
	return client, release
}

func TestRepeatedCloseAfterDeadlineReportsSettledTeardown(t *testing.T) {
	client, release := blockedConsentClient(t)

	// The first Close gives up while the consent sender is still sending.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := client.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first Close = %v, want context.DeadlineExceeded", err)
	}

	// A retry before the send lands waits again and still reports the deadline.
	retry, cancelRetry := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelRetry()
	if err := client.Close(retry); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close while the send is in flight = %v, want context.DeadlineExceeded", err)
	}

	// The send lands; the teardown finished cleanly.
	release()
	select {
	case <-client.consentSenderDone:
	case <-time.After(5 * time.Second):
		t.Fatal("consent sender did not finish")
	}
	if err := client.Close(context.Background()); err != nil {
		t.Fatalf("Close after the background work finished = %v, want nil", err)
	}
}

func TestCloseJoiningAnExpiredCloseReportsSettledTeardown(t *testing.T) {
	client, release := blockedConsentClient(t)

	first, cancelFirst := context.WithCancel(context.Background())
	defer cancelFirst()
	firstDone := make(chan error, 1)
	go func() { firstDone <- client.Close(first) }()
	waitFor(t, time.Second, "the first Close to be in flight", func() bool {
		client.closeMu.Lock()
		defer client.closeMu.Unlock()
		return client.closeInFlight
	})

	// A second caller with no deadline joins the in-flight Close, whose own
	// context then ends while the consent send is still blocked.
	joinedDone := make(chan error, 1)
	go func() { joinedDone <- client.Close(context.Background()) }()
	time.Sleep(50 * time.Millisecond)
	cancelFirst()
	if err := <-firstDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("first Close = %v, want context.Canceled", err)
	}

	release()
	select {
	case err := <-joinedDone:
		if err != nil {
			t.Fatalf("joined Close = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("joined Close did not return")
	}
}

func TestEnqueueSnapshotsMutableEventMaps(t *testing.T) {
	requests := make(chan batchRequest, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request batchRequest
		if err := json.NewDecoder(ingestRequestBody(t, r)).Decode(&request); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		requests <- request
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":1,"rejected":0,"duplicates":0}`))
	}))
	defer server.Close()

	client := newTestClient(t, server.URL)
	defer client.Close(context.Background())

	props := map[string]any{"level": "before", "score": 10}
	eventContext := map[string]any{"surface": "menu", "online": true}
	if err := client.Enqueue(Event{
		ID:      "93584cd8-b570-5fb5-81ff-383feced3e8f",
		Name:    "mutable_event",
		Props:   props,
		Context: eventContext,
	}); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}

	props["level"] = "after"
	props["score"] = 99
	props["new"] = "post-enqueue"
	eventContext["surface"] = "gameplay"
	eventContext["online"] = false
	eventContext["new"] = "post-enqueue"

	if err := client.Flush(context.Background()); err != nil {
		t.Fatalf("Flush returned error: %v", err)
	}

	var request batchRequest
	select {
	case request = <-requests:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for later valid event publish")
	}
	if len(request.Events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(request.Events))
	}
	event := request.Events[0]
	if event.Props["level"] != "before" || event.Props["score"] != float64(10) {
		t.Fatalf("props were not snapshotted before caller mutation: %+v", event.Props)
	}
	if _, exists := event.Props["new"]; exists {
		t.Fatalf("props include post-enqueue mutation: %+v", event.Props)
	}
	if event.Context["surface"] != "menu" || event.Context["online"] != true {
		t.Fatalf("context was not snapshotted before caller mutation: %+v", event.Context)
	}
	if _, exists := event.Context["new"]; exists {
		t.Fatalf("context includes post-enqueue mutation: %+v", event.Context)
	}
}

func TestInvalidQueuedBuildErrorDoesNotBlockLaterValidEvents(t *testing.T) {
	transport := &sequenceTransport{}
	client := &Client{
		cfg: Config{
			WorkspaceKey:   "workspace-test",
			AppKey:         "app-test",
			EnvironmentKey: "develop",
			Source:         SourceBackend,
			BatchSize:      1,
			HTTPTimeout:    time.Second,
		},
		clock:     realClock{},
		queue:     newBoundedQueue(2),
		transport: transport,
	}

	if !client.queue.enqueue(Event{ID: "9909a262-cc9a-5729-a0b2-7daf2e7a482d", Name: " "}) {
		t.Fatal("expected invalid internal enqueue to succeed")
	}
	if !client.queue.enqueue(Event{ID: "73a5f68d-34ee-565e-bfd2-04b04129c6ff", Name: "valid"}) {
		t.Fatal("expected valid internal enqueue to succeed")
	}

	var consentEpoch uint64
	backoffAttempt := 0
	batch, err := client.flushAvailable(context.Background(), nil, &consentEpoch, &backoffAttempt)
	if !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("expected ErrInvalidEvent, got %v", err)
	}
	if len(batch) != 0 {
		t.Fatalf("expected invalid batch to be discarded, got %+v", batch)
	}
	if transport.calls != 1 {
		t.Fatalf("expected later valid event to publish, got %d publish calls", transport.calls)
	}
	if got := transport.requestEventNames(); strings.Join(got, ",") != "valid" {
		t.Fatalf("unexpected published events %v", got)
	}
	if stats := client.Snapshot(); stats.FailedBatches != 1 || stats.Published != 1 || stats.Accepted != 1 {
		t.Fatalf("unexpected stats after invalid and valid flush: %+v", stats)
	}
}

func TestPermanentHTTPStatusDoesNotBlockLaterValidEvents(t *testing.T) {
	for _, statusCode := range []int{http.StatusBadRequest, http.StatusForbidden} {
		t.Run(fmt.Sprintf("status_%d", statusCode), func(t *testing.T) {
			transport := &sequenceTransport{firstErr: &HTTPStatusError{StatusCode: statusCode}}
			client := &Client{
				cfg: Config{
					WorkspaceKey:   "workspace-test",
					AppKey:         "app-test",
					EnvironmentKey: "develop",
					Source:         SourceBackend,
					BatchSize:      1,
					HTTPTimeout:    time.Second,
				},
				clock:     realClock{},
				queue:     newBoundedQueue(2),
				transport: transport,
			}

			if !client.queue.enqueue(Event{ID: "4a1db926-2d9e-5e93-9eed-af944028c155", Name: "permanent_status"}) {
				t.Fatal("expected permanent-status enqueue to succeed")
			}
			if !client.queue.enqueue(Event{ID: "73a5f68d-34ee-565e-bfd2-04b04129c6ff", Name: "valid_after_permanent_status"}) {
				t.Fatal("expected valid enqueue to succeed")
			}

			var consentEpoch uint64
			backoffAttempt := 0
			batch, err := client.flushAvailable(context.Background(), nil, &consentEpoch, &backoffAttempt)
			var statusErr *HTTPStatusError
			if !errors.As(err, &statusErr) || statusErr.StatusCode != statusCode {
				t.Fatalf("expected HTTPStatusError %d, got %v", statusCode, err)
			}
			if len(batch) != 0 {
				t.Fatalf("expected permanent status batch to be discarded, got %+v", batch)
			}
			if transport.calls != 2 {
				t.Fatalf("expected later valid event to publish after permanent status, got %d calls", transport.calls)
			}
			if got := transport.requestEventNames(); strings.Join(got, ",") != "permanent_status,valid_after_permanent_status" {
				t.Fatalf("unexpected published events %v", got)
			}
			if stats := client.Snapshot(); stats.FailedBatches != 1 || stats.Published != 1 || stats.Accepted != 1 || stats.Dropped != 1 {
				t.Fatalf("unexpected stats after permanent status and valid flush: %+v", stats)
			}
		})
	}
}

func TestPermanentEncodeErrorDoesNotBlockLaterValidEvents(t *testing.T) {
	requests := make(chan batchRequest, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request batchRequest
		if err := json.NewDecoder(ingestRequestBody(t, r)).Decode(&request); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		requests <- request
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(fmt.Sprintf(`{"accepted":%d,"rejected":0,"duplicates":0}`, len(request.Events))))
	}))
	defer server.Close()

	cfg := Config{
		IngestURL:      server.URL,
		ServiceToken:   "test-token",
		WorkspaceKey:   "workspace-test",
		AppKey:         "app-test",
		EnvironmentKey: "develop",
		Source:         SourceBackend,
		AppVersion:     "0.1.0",
		AppBuild:       "100",
		Platform:       "linux",
		BatchSize:      1,
		BufferSize:     4,
		FlushInterval:  time.Hour,
		HTTPTimeout:    time.Second,
	}
	client := &Client{
		cfg:       cfg,
		clock:     realClock{},
		queue:     newBoundedQueue(4),
		transport: newHTTPTransport(cfg),
	}

	if err := client.Enqueue(Event{
		ID:    "a886a4d2-1748-57e1-a6ff-fc03a4b1222e",
		Name:  "encode_failure",
		Props: map[string]any{"bad": func() {}},
	}); err != nil {
		t.Fatalf("Enqueue invalid JSON event returned error: %v", err)
	}
	if err := client.Enqueue(Event{ID: "73a5f68d-34ee-565e-bfd2-04b04129c6ff", Name: "valid_after_encode_failure"}); err != nil {
		t.Fatalf("Enqueue valid event returned error: %v", err)
	}

	var consentEpoch uint64
	backoffAttempt := 0
	batch, err := client.flushAvailable(context.Background(), nil, &consentEpoch, &backoffAttempt)
	var encodeErr *EncodeError
	if !errors.As(err, &encodeErr) {
		t.Fatalf("expected EncodeError, got %v", err)
	}
	if len(batch) != 0 {
		t.Fatalf("expected permanent encode failure not to retain a batch, got %+v", batch)
	}

	var request batchRequest
	select {
	case request = <-requests:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for later valid event publish")
	}
	if len(request.Events) != 1 || request.Events[0].EventName != "valid_after_encode_failure" {
		t.Fatalf("expected later valid event to publish, got %+v", request.Events)
	}
	if stats := client.Snapshot(); stats.FailedBatches != 1 || stats.Dropped != 1 || stats.Published != 1 || stats.Accepted != 1 {
		t.Fatalf("unexpected stats after encode failure and valid flush: %+v", stats)
	}
}

func TestFlushAvailableRetainsFailedBatchAndRetries(t *testing.T) {
	firstErr := errors.New("first batch failed")
	transport := &sequenceTransport{firstErr: firstErr}
	client := &Client{
		cfg: Config{
			WorkspaceKey:   "workspace-test",
			AppKey:         "app-test",
			EnvironmentKey: "develop",
			Source:         SourceBackend,
			BatchSize:      1,
			HTTPTimeout:    time.Second,
		},
		clock:     realClock{},
		queue:     newBoundedQueue(2),
		transport: transport,
	}

	if !client.queue.enqueue(Event{ID: "2b86aef7-b63e-5a03-b3dd-b7f78898568b", Name: "first"}) {
		t.Fatal("expected first enqueue to succeed")
	}
	if !client.queue.enqueue(Event{ID: "a2dd3b16-4a48-5886-bcb1-a2c9391711af", Name: "second"}) {
		t.Fatal("expected second enqueue to succeed")
	}

	var consentEpoch uint64
	backoffAttempt := 0
	batch, err := client.flushAvailable(context.Background(), nil, &consentEpoch, &backoffAttempt)
	if !errors.Is(err, firstErr) {
		t.Fatalf("expected first error, got %v", err)
	}
	if transport.calls != 1 {
		t.Fatalf("expected one publish attempt before retaining failed batch, got %d", transport.calls)
	}
	if len(batch) != 1 || batch[0].ID != "2b86aef7-b63e-5a03-b3dd-b7f78898568b" {
		t.Fatalf("expected failed batch to be retained, got %+v", batch)
	}
	if len(client.queue.ch) != 1 {
		t.Fatalf("expected later queued event to remain queued, got queue size %d", len(client.queue.ch))
	}
	if stats := client.Snapshot(); stats.FailedBatches != 1 || stats.Published != 0 || stats.Accepted != 0 {
		t.Fatalf("unexpected stats after failed flush: %+v", stats)
	}

	batch, err = client.flushAvailable(context.Background(), batch, &consentEpoch, &backoffAttempt)
	if err != nil {
		t.Fatalf("retry flush returned error: %v", err)
	}
	if len(batch) != 0 {
		t.Fatalf("expected retained batch to be cleared after retry, got %+v", batch)
	}
	if transport.calls != 3 {
		t.Fatalf("expected retained and queued batches to publish after retry, got %d calls", transport.calls)
	}
	if got := transport.requestEventNames(); strings.Join(got, ",") != "first,first,second" {
		t.Fatalf("unexpected publish order %v", got)
	}
	if stats := client.Snapshot(); stats.FailedBatches != 1 || stats.Published != 2 || stats.Accepted != 2 {
		t.Fatalf("unexpected stats after retry flush: %+v", stats)
	}
}

func TestRoutingHTTPStatusSettlesBatchByErrorEnvelope(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusMisdirectedRequest} {
		for _, tc := range []struct {
			name string
			body string
			code string
		}{
			{name: "empty"},
			{name: "html", body: "<html>Origin unavailable</html>"},
			{name: "other_json", body: `{"message":"Origin unavailable"}`},
			{name: "typed", body: `{"error":{"code":"app_not_found"}}`, code: "app_not_found"},
		} {
			t.Run(fmt.Sprintf("%d/%s", status, tc.name), func(t *testing.T) {
				var attempts atomic.Int64
				bodies := make(chan []byte, 2)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					body, err := io.ReadAll(r.Body)
					if err != nil {
						t.Errorf("read event batch: %v", err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					select {
					case bodies <- body:
					default:
						t.Error("unexpected event batch attempt")
					}
					if attempts.Add(1) == 1 {
						w.WriteHeader(status)
						fmt.Fprint(w, tc.body)
						return
					}
					w.WriteHeader(http.StatusAccepted)
					fmt.Fprint(w, `{"accepted":1,"rejected":0,"duplicates":0}`)
				}))
				defer server.Close()
				cfg := Config{
					IngestURL: server.URL, WorkspaceKey: "workspace-test", AppKey: "app-test",
					EnvironmentKey: "develop", Source: SourceBackend, BatchSize: 1,
					HTTPTimeout: time.Second, DisableRequestCompression: true,
				}
				client := &Client{cfg: cfg, clock: realClock{}, queue: newBoundedQueue(1), transport: newHTTPTransport(cfg)}
				const eventID = "e233aa9a-3f05-5e63-8f69-0e75fcbb3aed"
				if !client.queue.enqueue(Event{ID: eventID, Name: "origin_retry"}) {
					t.Fatal("enqueue failed")
				}
				var consentEpoch uint64
				backoffAttempt := 0
				batch, err := client.flushAvailable(context.Background(), nil, &consentEpoch, &backoffAttempt)
				var statusErr *HTTPStatusError
				if !errors.As(err, &statusErr) || statusErr.StatusCode != status || statusErr.ErrorCode != tc.code {
					t.Fatalf("want status %d and error code %q, got %v", status, tc.code, err)
				}
				if got := attempts.Load(); got != 1 {
					t.Fatalf("want one initial attempt, got %d", got)
				}
				if tc.code != "" {
					if len(batch) != 0 || client.Snapshot().Dropped != 1 || consentDeliveryRetryable(err) {
						t.Fatalf("typed refusal was not dropped: batch=%+v stats=%+v", batch, client.Snapshot())
					}
					return
				}
				if len(batch) != 1 || batch[0].ID != eventID || !consentDeliveryRetryable(err) {
					t.Fatalf("routing failure was not retained for retry: batch=%+v stats=%+v", batch, client.Snapshot())
				}
				batch, err = client.flushAvailable(context.Background(), batch, &consentEpoch, &backoffAttempt)
				if err != nil || len(batch) != 0 || attempts.Load() != 2 || client.Snapshot().Accepted != 1 {
					t.Fatalf("retry did not deliver: err=%v batch=%+v attempts=%d stats=%+v", err, batch, attempts.Load(), client.Snapshot())
				}
				first, second := <-bodies, <-bodies
				var request struct {
					Events []struct {
						ID string `json:"event_id"`
					} `json:"events"`
				}
				if string(first) != string(second) || json.Unmarshal(second, &request) != nil || len(request.Events) != 1 || request.Events[0].ID != eventID {
					t.Fatalf("retry changed the event payload: first=%s retry=%s", first, second)
				}
			})
		}
	}
}

func TestRetryableHTTPStatusRetainsFailedBatch(t *testing.T) {
	for _, statusCode := range []int{http.StatusInternalServerError, http.StatusTooManyRequests} {
		t.Run(fmt.Sprintf("status_%d", statusCode), func(t *testing.T) {
			transport := &sequenceTransport{firstErr: &HTTPStatusError{StatusCode: statusCode}}
			client := &Client{
				cfg: Config{
					WorkspaceKey:   "workspace-test",
					AppKey:         "app-test",
					EnvironmentKey: "develop",
					Source:         SourceBackend,
					BatchSize:      1,
					HTTPTimeout:    time.Second,
				},
				clock:     realClock{},
				queue:     newBoundedQueue(1),
				transport: transport,
			}

			if !client.queue.enqueue(Event{ID: "e233aa9a-3f05-5e63-8f69-0e75fcbb3aed", Name: "retryable_status"}) {
				t.Fatal("expected retryable-status enqueue to succeed")
			}
			var consentEpoch uint64
			backoffAttempt := 0
			batch, err := client.flushAvailable(context.Background(), nil, &consentEpoch, &backoffAttempt)
			var statusErr *HTTPStatusError
			if !errors.As(err, &statusErr) || statusErr.StatusCode != statusCode {
				t.Fatalf("expected HTTPStatusError %d, got %v", statusCode, err)
			}
			if len(batch) != 1 || batch[0].ID != "e233aa9a-3f05-5e63-8f69-0e75fcbb3aed" {
				t.Fatalf("expected retryable status batch retained, got %+v", batch)
			}

			batch, err = client.flushAvailable(context.Background(), batch, &consentEpoch, &backoffAttempt)
			if err != nil {
				t.Fatalf("retry flush returned error: %v", err)
			}
			if len(batch) != 0 {
				t.Fatalf("expected retryable status batch to clear after success, got %+v", batch)
			}
			if stats := client.Snapshot(); stats.FailedBatches != 1 || stats.Published != 1 || stats.Accepted != 1 {
				t.Fatalf("unexpected stats after retryable status retry: %+v", stats)
			}
		})
	}
}

func TestPublishWorkerBatchDropsPermanentEncodeFailure(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":1,"rejected":0,"duplicates":0}`))
	}))
	defer server.Close()

	cfg := Config{
		IngestURL:      server.URL,
		ServiceToken:   "test-token",
		WorkspaceKey:   "workspace-test",
		AppKey:         "app-test",
		EnvironmentKey: "develop",
		Source:         SourceBackend,
		BatchSize:      2,
		HTTPTimeout:    time.Second,
	}
	client := &Client{
		cfg:       cfg,
		clock:     realClock{},
		queue:     newBoundedQueue(1),
		transport: newHTTPTransport(cfg),
	}

	var consentEpoch uint64
	var deferUntil time.Time
	backoffAttempt := 0
	retained := client.publishWorkerBatch([]Event{{
		ID:      "a886a4d2-1748-57e1-a6ff-fc03a4b1222e",
		Name:    "encode_failure",
		Context: map[string]any{"bad": func() {}},
	}}, &consentEpoch, &deferUntil, &backoffAttempt)
	if len(retained) != 0 {
		t.Fatalf("expected worker to drop permanent encode failure, got %+v", retained)
	}
	if stats := client.Snapshot(); stats.FailedBatches != 1 || stats.Dropped != 1 {
		t.Fatalf("unexpected stats after worker encode failure: %+v", stats)
	}
	if got := requests.Load(); got != 0 {
		t.Fatalf("expected no HTTP request for encode failure, got %d", got)
	}
}

func TestPublishWorkerBatchRetainsFailedBatch(t *testing.T) {
	firstErr := errors.New("first batch failed")
	transport := &sequenceTransport{firstErr: firstErr}
	client := &Client{
		cfg: Config{
			WorkspaceKey:   "workspace-test",
			AppKey:         "app-test",
			EnvironmentKey: "develop",
			Source:         SourceBackend,
			BatchSize:      2,
			HTTPTimeout:    time.Second,
		},
		clock:     realClock{},
		queue:     newBoundedQueue(2),
		transport: transport,
	}

	batch := []Event{{ID: "2b86aef7-b63e-5a03-b3dd-b7f78898568b", Name: "first"}}
	var consentEpoch uint64
	var deferUntil time.Time
	backoffAttempt := 0
	retained := client.publishWorkerBatch(batch, &consentEpoch, &deferUntil, &backoffAttempt)
	if len(retained) != 1 || retained[0].ID != "2b86aef7-b63e-5a03-b3dd-b7f78898568b" {
		t.Fatalf("expected worker to retain failed batch, got %+v", retained)
	}
	if backoffAttempt != 1 {
		t.Fatalf("expected the retained failure to advance the backoff attempt, got %d", backoffAttempt)
	}

	retained = client.publishWorkerBatch(retained, &consentEpoch, &deferUntil, &backoffAttempt)
	if len(retained) != 0 {
		t.Fatalf("expected successful retry to clear batch, got %+v", retained)
	}
	if backoffAttempt != 0 {
		t.Fatalf("expected the successful retry to reset the backoff attempt, got %d", backoffAttempt)
	}
}

// TestSourceCompatibilityBaselineAndCIMatrix asserts the invariant, not the
// numbers: whatever go.mod declares as the source-compatibility baseline must
// actually be exercised by CI, alongside at least one newer toolchain.
//
// It used to pin the literals ("go 1.24", "'1.24.x'", "'1.26.5'"), which meant
// every baseline bump broke this test in a way that looked like a failure
// rather than a decision, and tempted whoever hit it to edit the constant
// without checking the matrix. Deriving the expectation from go.mod keeps the
// guard — a baseline nothing builds against is not a baseline — while letting
// the version move in one place.
func TestSourceCompatibilityBaselineAndCIMatrix(t *testing.T) {
	goMod, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatalf("read go.mod: %v", err)
	}
	baseline := goDirectiveVersion(t, string(goMod))
	majorMinor := baselineMajorMinor(t, baseline)

	workflow, err := os.ReadFile(".github/workflows/ci.yml")
	if err != nil {
		t.Fatalf("read CI workflow: %v", err)
	}
	legs := ciMatrixGoVersions(string(workflow))
	if len(legs) < 2 {
		t.Fatalf("CI matrix must exercise the baseline AND a newer toolchain, got %v", legs)
	}

	baselineCovered := false
	newerCovered := false
	for _, leg := range legs {
		switch {
		case strings.HasPrefix(leg, majorMinor+"."):
			baselineCovered = true
		case leg > majorMinor:
			newerCovered = true
		}
	}
	if !baselineCovered {
		t.Errorf("go.mod declares baseline go %s but no CI matrix leg builds %s.x; legs = %v",
			baseline, majorMinor, legs)
	}
	if !newerCovered {
		t.Errorf("CI matrix has no leg newer than the %s baseline, so nothing checks the SDK against a current toolchain; legs = %v",
			majorMinor, legs)
	}
}

// Exercise the actual workflow script with a local git double. This is a scene
// for this step, not a YAML linter or a claim about all workflow expressions.
func TestCIComparisonBaseTreatsContextAsData(t *testing.T) {
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("workflow scene requires bash")
	}
	git, err := exec.LookPath("git")
	if err != nil {
		t.Skip("workflow scene requires git for branch-name validation")
	}
	workflow, err := os.ReadFile(".github/workflows/ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	_, step, ok := strings.Cut(string(workflow), "      - name: Fetch the comparison base for the lane B ratchet\n")
	if !ok {
		t.Fatal("comparison-base step was not found")
	}
	step, _, _ = strings.Cut(step, "\n      - name:")
	header, body, ok := strings.Cut(step, "        run: |\n")
	if !ok {
		t.Fatal("scene expects this step's literal run block")
	}
	var script strings.Builder
	for _, line := range strings.Split(body, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		line, ok = strings.CutPrefix(line, "          ")
		if !ok {
			t.Fatal("unexpected run-block indentation")
		}
		script.WriteString(line + "\n")
	}
	eventSHA := strings.Repeat("c", 40)
	publishedSHA := strings.Repeat("e", 40)
	type scene struct {
		name, branch, base, before, shallow, wantSelected string
		wantFetch                                         []string
	}
	cases := []scene{}
	for i, branch := range []string{"main", "x$(printf${IFS}SCENE_EXECUTED)", "x`printf${IFS}SCENE_EXECUTED`", `a"b`, "a'b", "y;z", "p(q)"} {
		cases = append(cases, scene{name: fmt.Sprint("new-ref-", i), branch: branch,
			before: strings.Repeat("0", 40), shallow: "true", wantSelected: publishedSHA,
			wantFetch: []string{"fetch", "--no-tags", "--unshallow", "origin", eventSHA, publishedSHA}})
	}
	cases = append(cases,
		scene{name: "pull-request", branch: "main", base: strings.Repeat("a", 40),
			before: strings.Repeat("0", 40), wantSelected: strings.Repeat("a", 40),
			wantFetch: []string{"fetch", "--depth=1", "origin", strings.Repeat("a", 40)}},
		scene{name: "existing-push", branch: "main", before: strings.Repeat("b", 40),
			wantSelected: strings.Repeat("b", 40),
			wantFetch:    []string{"fetch", "--depth=1", "origin", strings.Repeat("b", 40)}},
		scene{name: "new-ref-complete-history", branch: "main", before: strings.Repeat("0", 40),
			shallow: "false", wantSelected: publishedSHA,
			wantFetch: []string{"fetch", "--no-tags", "origin", eventSHA, publishedSHA}})
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if out, err := exec.Command(git, "check-ref-format", "--branch", tc.branch).CombinedOutput(); err != nil {
				t.Fatalf("fixture is not an accepted Git branch: %v: %s", err, out)
			}
			// Model only expression substitution, then let the real shell parse
			// and execute the workflow's script. No network or credentials.
			render := strings.NewReplacer(
				"${{ github.event.pull_request.base.sha }}", tc.base,
				"${{ github.event.before }}", tc.before,
				"${{ github.ref }}", "refs/heads/"+tc.branch,
				"${{ github.sha }}", eventSHA)
			dir := t.TempDir()
			argsFile, envFile := filepath.Join(dir, "args"), filepath.Join(dir, "env")
			// Record every call rather than overwriting fetch arguments with the
			// selector's later object reads. Real ancestry is covered separately.
			gitDouble := `#!/bin/sh
printf '%s\0' "$@" >> "$WORKFLOW_ARGS"
printf '\0' >> "$WORKFLOW_ARGS"
case "$1" in
  fetch) : > "$WORKFLOW_FETCHED" ;;
  check-ref-format) exit 0 ;;
  ls-remote)
    printf '%s\trefs/heads/published\n%s\t%s\n' "$WORKFLOW_PUBLISHED" "$WORKFLOW_EVENT" "$WORKFLOW_REF" ;;
  rev-parse)
    if [ "$2" = --is-shallow-repository ]; then
      if [ -f "$WORKFLOW_FETCHED" ]; then printf 'false\n'; else printf '%s\n' "$WORKFLOW_SHALLOW"; fi
    elif [ "$3" = 'FETCH_HEAD^{commit}' ]; then printf '%s\n' "$WORKFLOW_SELECTED"
    elif [ "$3" = "$WORKFLOW_EVENT^{commit}" ]; then printf '%s\n' "$WORKFLOW_EVENT"
    else printf '%s\n' "$WORKFLOW_PUBLISHED"; fi ;;
  cat-file)
    case "$2" in
      commit)
        printf 'tree %s\n' "$WORKFLOW_EVENT"
        printf 'parent %s\n' "$WORKFLOW_PUBLISHED" ;;
      -e) exit 0 ;;
      *) exit 23 ;;
    esac ;;
  merge-base) printf '%s\n' "$WORKFLOW_PUBLISHED" ;;
  *) exit 23 ;;
esac
`
			if err := os.WriteFile(filepath.Join(dir, "git"), []byte(gitDouble), 0700); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command(bash, "-e", "-c", render.Replace(script.String()))
			cmd.Env = []string{"PATH=" + dir + ":/usr/bin:/bin", "GITHUB_ENV=" + envFile, "WORKFLOW_ARGS=" + argsFile,
				"WORKFLOW_EVENT=" + eventSHA, "WORKFLOW_PUBLISHED=" + publishedSHA, "WORKFLOW_SELECTED=" + tc.wantSelected,
				"WORKFLOW_REF=refs/heads/" + tc.branch, "WORKFLOW_SHALLOW=" + tc.shallow, "WORKFLOW_FETCHED=" + filepath.Join(dir, "fetched")}

			for _, line := range strings.Split(header, "\n") {
				if strings.TrimSpace(line) == "" || strings.TrimSpace(line) == "env:" {
					continue
				}
				name, value, ok := strings.Cut(strings.TrimSpace(line), ":")
				if !ok {
					t.Fatal("scene expects simple env entries before the run block")
				}
				cmd.Env = append(cmd.Env, name+"="+render.Replace(strings.TrimSpace(value)))
			}
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("workflow script failed for valid branch %q: %v: %s", tc.branch, err, out)
			}
			if strings.Contains(string(out), "SCENE_EXECUTED") {
				t.Fatalf("context became shell code: %s", out)
			}
			args, err := os.ReadFile(argsFile)
			if err != nil {
				t.Fatal(err)
			}
			var fetches, refChecks []string
			for _, call := range strings.Split(strings.TrimSuffix(string(args), "\x00\x00"), "\x00\x00") {
				if strings.HasPrefix(call, "fetch\x00") {
					fetches = append(fetches, strings.ReplaceAll(call, "\x00", "\n")+"\n")
				} else if strings.HasPrefix(call, "check-ref-format\x00") {
					refChecks = append(refChecks, strings.ReplaceAll(call, "\x00", "\n")+"\n")
				}
			}
			if want := strings.Join(tc.wantFetch, "\n") + "\n"; len(fetches) != 1 || fetches[0] != want {
				t.Fatalf("context changed fetch arguments: got %q, want one call %q", fetches, want)
			}
			if tc.base == "" && tc.before == strings.Repeat("0", 40) {
				if want := "check-ref-format\nrefs/heads/" + tc.branch + "\n"; len(refChecks) != 1 || refChecks[0] != want {
					t.Fatalf("context changed ref arguments: got %q, want one call %q", refChecks, want)
				}
			} else if len(refChecks) != 0 {
				t.Fatalf("an existing base unexpectedly checked a ref: %q", refChecks)
			}
			output, err := os.ReadFile(envFile)
			if err != nil || string(output) != "SP_LANE_B_BASE="+tc.wantSelected+"\n" {
				t.Fatalf("immutable comparison ref was not exported: %q, %v", output, err)
			}

		})
	}
}

// goDirectiveVersion returns the version on go.mod's `go` line.
func goDirectiveVersion(t *testing.T, goMod string) string {
	t.Helper()
	for _, line := range strings.Split(goMod, "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), "go "); ok {
			return strings.TrimSpace(rest)
		}
	}
	t.Fatalf("go.mod has no go directive:\n%s", goMod)
	return ""
}

// baselineMajorMinor reduces "1.25.0" (or "1.25") to "1.25", which is the form
// a setup-go matrix leg is written in.
func baselineMajorMinor(t *testing.T, version string) string {
	t.Helper()
	parts := strings.Split(version, ".")
	if len(parts) < 2 {
		t.Fatalf("go directive %q is not major.minor[.patch]", version)
	}
	return parts[0] + "." + parts[1]
}

// ciMatrixGoVersions pulls the quoted versions out of the workflow's
// go-version matrix list.
func ciMatrixGoVersions(workflow string) []string {
	var versions []string
	inMatrix := false
	for _, line := range strings.Split(workflow, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "go-version:" {
			inMatrix = true
			continue
		}
		if !inMatrix {
			continue
		}
		if !strings.HasPrefix(trimmed, "- ") {
			inMatrix = false
			continue
		}
		versions = append(versions, strings.Trim(strings.TrimPrefix(trimmed, "- "), "'\""))
	}
	return versions
}

func waitForClientClosed(t *testing.T, client *Client) {
	t.Helper()
	deadline := time.After(time.Second)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()

	for {
		if client.closed.Load() {
			return
		}
		select {
		case <-deadline:
			t.Fatal("timed out waiting for client Close to start")
		case <-ticker.C:
		}
	}
}

type sequenceTransport struct {
	unusedRemoteConfigTransport
	firstErr error
	calls    int
	requests []batchRequest
}

func (t *sequenceTransport) Publish(ctx context.Context, request batchRequest) (batchResult, error) {
	t.calls++
	t.requests = append(t.requests, request)
	if t.calls == 1 && t.firstErr != nil {
		return batchResult{}, t.firstErr
	}
	return batchResult{Accepted: len(request.Events)}, nil
}

func (t *sequenceTransport) PublishConsent(ctx context.Context, request consentRequest) (consentResult, error) {
	return consentResult{Recorded: true}, nil
}

func (t *sequenceTransport) requestEventNames() []string {
	names := make([]string, 0)
	for _, request := range t.requests {
		for _, event := range request.Events {
			names = append(names, event.EventName)
		}
	}
	return names
}
