package shardpilot

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

const repeatedID = "2dfb9dbf-b7fa-5dd1-a311-aa0616c0bd9f"

// strictIngest answers batch requests like the ingest service: it refuses a
// whole request that carries one event_id twice.
type strictIngest struct {
	mu       sync.Mutex
	down     bool
	accepted []json.RawMessage
}

func (s *strictIngest) setDown(down bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.down = down
}

func (s *strictIngest) RoundTrip(r *http.Request) (*http.Response, error) {
	defer r.Body.Close()
	var batch struct {
		Events []json.RawMessage `json:"events"`
	}
	if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	w := httptest.NewRecorder()
	if s.down {
		w.WriteHeader(http.StatusServiceUnavailable)
		return w.Result(), nil
	}
	ids := map[string]bool{}
	for _, raw := range batch.Events {
		id := eventIDOf(raw)
		if ids[id] {
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `{"error":{"code":"validation_error","message":"duplicate event_id"}}`)
			return w.Result(), nil
		}
		ids[id] = true
	}
	s.accepted = append(s.accepted, batch.Events...)
	w.WriteHeader(http.StatusAccepted)
	fmt.Fprintf(w, `{"accepted":%d,"rejected":0,"duplicates":0}`, len(batch.Events))
	return w.Result(), nil
}

func eventIDOf(raw json.RawMessage) string {
	var envelope struct {
		EventID string `json:"event_id"`
	}
	_ = json.Unmarshal(raw, &envelope)
	return envelope.EventID
}

// arrived lists what was accepted: the events with the repeated ID and the rest.
func (s *strictIngest) arrived() (repeated []json.RawMessage, others int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, raw := range s.accepted {
		if eventIDOf(raw) == repeatedID {
			repeated = append(repeated, raw)
		} else {
			others++
		}
	}
	return repeated, others
}

func newStrictIngestClient(t *testing.T, ingest *strictIngest) *Client {
	t.Helper()
	client, err := NewClient(Config{
		IngestURL:                 "https://ingest.example.test",
		ServiceToken:              "test-token",
		WorkspaceKey:              "workspace-test",
		AppKey:                    "app-test",
		EnvironmentKey:            "develop",
		Source:                    SourceBackend,
		BatchSize:                 10,
		DisableRequestCompression: true,
		HTTPClient:                &http.Client{Transport: ingest},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			// Report the failure, not the client that is still open.
			_ = client.Close(context.Background())
		}
	})
	return client
}

func purchaseOf(player, eventID string) Purchase {
	return Purchase{UserID: player, EventID: eventID, Product: "starter_pack", Amount: 9.99, Currency: "USD"}
}

// A receipt handler that runs twice for one purchase hands over the same
// EventID twice. The purchase counts once and costs nobody else theirs.
func TestRepeatedPurchaseIsSentOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ingest := &strictIngest{}
		client := newStrictIngestClient(t, ingest)
		for i, purchase := range []Purchase{
			purchaseOf("player_1", ""),
			purchaseOf("player_2", repeatedID),
			purchaseOf("player_3", ""),
			purchaseOf("player_2", repeatedID),
			// The same ID in the spelling that intake normalizes.
			purchaseOf("player_2", " 2DFB9DBF-B7FA-5DD1-A311-AA0616C0BD9F "),
		} {
			if err := client.EnqueuePurchase(purchase); err != nil {
				t.Fatalf("purchase %d: %v", i, err)
			}
		}
		// All of them are in one batch before it is sent.
		synctest.Wait()
		if err := client.Flush(context.Background()); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if repeated, others := ingest.arrived(); len(repeated) != 1 || others != 2 {
			t.Fatalf("the repeated purchase arrived %d times and %d of 2 others arrived", len(repeated), others)
		}
		if stats := client.Snapshot(); stats.Duplicates != 2 || stats.Dropped != 0 {
			t.Fatalf("Duplicates=%d Dropped=%d, want both repeats counted and nothing dropped", stats.Duplicates, stats.Dropped)
		}
		// Once the first copy has left, the ID is the service's to judge.
		if err := client.EnqueuePurchase(purchaseOf("player_2", repeatedID)); err != nil {
			t.Fatal(err)
		}
		if err := client.Close(context.Background()); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if repeated, _ := ingest.arrived(); len(repeated) != 2 {
			t.Fatalf("a repeat after delivery was sent %d times, want it in a request of its own", len(repeated)-1)
		}
	})
}

// An event that met a 503 is given up after 15 minutes. A repeat was answered as
// accepted, so it must be worth as much as a call of its own.
func TestRepeatRenewsTheDeliveryWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ingest := &strictIngest{down: true}
		client := newStrictIngestClient(t, ingest)
		first := purchaseOf("player_2", repeatedID)
		first.Props = map[string]any{"call": "first"}
		for _, purchase := range []Purchase{first, purchaseOf("player_1", "")} {
			if err := client.EnqueuePurchase(purchase); err != nil {
				t.Fatal(err)
			}
		}
		// The second repeat comes after the window of the first call is over.
		for _, wait := range []time.Duration{14 * time.Minute, 10 * time.Minute} {
			time.Sleep(wait)
			if err := client.EnqueuePurchase(purchaseOf("player_2", repeatedID)); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(10 * time.Minute)
		ingest.setDown(false)
		time.Sleep(2 * time.Minute)

		repeated, others := ingest.arrived()
		if len(repeated) != 1 || others != 0 {
			t.Fatalf("the repeated purchase arrived %d times, the other one %d times; want 1 and, past its window, 0", len(repeated), others)
		}
		// An earlier attempt may have been taken: the bytes under one ID stay.
		var sent struct {
			Props map[string]any `json:"props"`
		}
		if err := json.Unmarshal(repeated[0], &sent); err != nil || sent.Props["call"] != "first" {
			t.Fatalf("sent %s, want the bytes of the first call", repeated[0])
		}
		if stats := client.Snapshot(); stats.Duplicates != 2 || stats.Dropped != 1 {
			t.Fatalf("Duplicates=%d Dropped=%d, want both repeats and the one purchase whose time ran out", stats.Duplicates, stats.Dropped)
		}
		if err := client.Close(context.Background()); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

// A held copy that cannot be sent must not take the repeat with it.
func TestRepeatReplacesACopyThatCannotBeSent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ingest := &strictIngest{}
		client := newStrictIngestClient(t, ingest)
		broken := purchaseOf("player_2", repeatedID)
		broken.Props = map[string]any{"discount": math.NaN()}
		for _, purchase := range []Purchase{broken, purchaseOf("player_2", repeatedID)} {
			if err := client.EnqueuePurchase(purchase); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		_ = client.Close(context.Background())
		if repeated, _ := ingest.arrived(); len(repeated) != 1 {
			t.Fatalf("the purchase arrived %d times, want the copy that has a JSON form", len(repeated))
		}
	})
}

// Both ways into a batch keep one copy, and the window of the last repeat holds
// for the event as well as for the bytes that an earlier attempt left.
func TestEveryWayIntoABatchKeepsOneCopyOfAnID(t *testing.T) {
	client := &Client{clock: realClock{}}
	stage := func(id string) Event {
		event, err := client.stageEvent(Event{ID: id, Name: "e"})
		if err != nil {
			t.Fatal(err)
		}
		return event
	}
	batch := []Event{stage(repeatedID), stage("")}
	client.retainedRequest, _, _ = client.buildBatchIsolating(batch, batchRequest{})
	var epoch uint64
	backoff := 0
	for way, join := range map[string]func(Event) []Event{
		"received": func(event Event) []Event { return client.admitReceivedEvent(batch, event, &epoch, &backoff) },
		"returned": func(event Event) []Event { return client.rejoinAgeHeld(batch, []Event{event}) },
	} {
		repeat := stage(repeatedID)
		if batch = join(repeat); len(batch) != 2 {
			t.Fatalf("%s: the batch holds %d events, want 2", way, len(batch))
		}
		if batch[0].delivery != repeat.delivery || client.retainedRequest.Events[0].delivery != repeat.delivery {
			t.Fatalf("%s: the held copy kept its old delivery window", way)
		}
		if batch = join(stage("")); len(batch) != 3 {
			t.Fatalf("%s: an event with an ID of its own did not join", way)
		}
		batch = batch[:2]
	}
}
