package shardpilot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/shardpilot/shardpilot-go/internal/corehook"
)

func TestBoundedQueueDropsWhenFull(t *testing.T) {
	queue := newBoundedQueue(1)
	if !queue.enqueue(Event{Name: "first"}) {
		t.Fatal("expected first enqueue to succeed")
	}
	if queue.enqueue(Event{Name: "second"}) {
		t.Fatal("expected second enqueue to fail when queue is full")
	}
}

func TestWaitingEventsEnterInOrder(t *testing.T) {
	queue := newBoundedQueue(1)
	for want, name := range []string{"queued", "waiting_1", "waiting_2", "waiting_3"} {
		if ticket, ok := queue.enqueueOrWait(Event{Name: name}); !ok || ticket != uint64(want) {
			t.Fatalf("%s: ticket %d (%v), want %d", name, ticket, ok, want)
		}
	}
	for left, want := range []string{"queued", "waiting_1", "waiting_2", "waiting_3"} {
		if event, ok := queue.receive(); !ok || event.Name != want {
			t.Fatalf("received %q (%v), want %s", event.Name, ok, want)
		}
		// Each receive empties this queue, so the next event enters at once.
		for ticket := range uint64(4) {
			if still := ticket > uint64(left)+1; queue.stillWaits(ticket) != still {
				t.Fatalf("after %s: ticket %d still waits = %v, want %v", want, ticket, !still, still)
			}
		}
	}
	if _, ok := queue.receive(); ok {
		t.Fatal("the emptied queue still holds an event")
	}
	if ticket, ok := queue.enqueueOrWait(Event{}); !ok || ticket != 0 {
		t.Fatalf("an event that found room got ticket %d (%v), want none", ticket, ok)
	}
}

// While events wait, new ones must still get in, and the other way round.
func TestWaitingAndNewEventsShareTheRoom(t *testing.T) {
	queue := newBoundedQueue(10)
	for range 110 {
		if _, ok := queue.enqueueOrWait(Event{Name: "waited"}); !ok {
			t.Fatal("an event was refused")
		}
	}
	entered := 0
	for range 100 {
		if _, ok := queue.receive(); !ok {
			t.Fatal("the queue ran empty")
		}
		if queue.enqueue(Event{Name: "new"}) {
			entered++
		}
	}
	if waiting := len(queue.waiting); entered != 50 || waiting != 50 {
		t.Fatalf("of 100 places %d went to new events and %d events still wait, want 50 and 50", entered, waiting)
	}
	// Without new events the rest enters by itself.
	rest := 0
	for _, ok := queue.receive(); ok; _, ok = queue.receive() {
		rest++
	}
	if rest != 60 || len(queue.waiting) != 0 {
		t.Fatalf("received %d more events with %d left waiting, want 60 and none", rest, len(queue.waiting))
	}
}

func TestWaitingEventsAreBounded(t *testing.T) {
	for size, limit := range map[int]int{1: 1000, 5000: 5000} {
		if got := newBoundedQueue(size).waitingLimit; got != limit {
			t.Fatalf("a queue of %d lets %d events wait, want %d", size, got, limit)
		}
	}
	queue := newBoundedQueue(1)
	queue.waitingLimit = 2
	for i := range 4 {
		if _, admitted := queue.enqueueOrWait(Event{}); admitted != (i < 3) {
			t.Fatalf("event %d: admitted=%v, want %v", i+1, admitted, i < 3)
		}
	}
	visited := 0
	if n := queue.drainAllVisit(func(Event) { visited++ }); n != 3 || visited != 3 {
		t.Fatalf("drained %d events and visited %d, want the queued one and both waiting ones", n, visited)
	}
	if queue.stillWaits(2) {
		t.Fatal("a drained event still counts as waiting")
	}
	if _, ok := queue.receive(); ok {
		t.Fatal("the drained queue still holds an event")
	}
}

// The producer may find the queue full just before the consumer empties it. The
// event must not stay behind then: in the bubble a stranded event is a deadlock.
func TestWaitingEventIsNeverLeftBehind(t *testing.T) {
	for _, size := range []int{1, 3} {
		t.Run(fmt.Sprintf("size_%d", size), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const total = 50000
				queue := newBoundedQueue(size)
				queue.waitingLimit = total
				go func() {
					for i := range total {
						if _, ok := queue.enqueueOrWait(Event{SessionSequence: int64(i)}); !ok {
							t.Errorf("event %d was refused", i)
						}
					}
				}()
				for want := range total {
					event := <-queue.ch
					queue.admitWaiting()
					if event.SessionSequence != int64(want) {
						t.Fatalf("received event %d, want %d", event.SessionSequence, want)
					}
				}
			})
		})
	}
}

func TestAdmissionAfterAnEarlierEvent(t *testing.T) {
	client := &Client{queue: newBoundedQueue(2), clock: realClock{}}
	admit := func(admission corehook.Admission) (*corehook.Receipt, error) {
		receipt, err := client.admit(Event{Name: "e"}, admission)
		return &receipt, err
	}
	var begun []*corehook.Receipt
	for range 4 {
		receipt, err := admit(corehook.Admission{Wait: true})
		if err != nil {
			t.Fatal(err)
		}
		begun = append(begun, receipt)
	}
	// Two receives let the third event in and leave one place open, while the
	// fourth still waits.
	client.queue.receive()
	client.queue.receive()
	if _, err := admit(corehook.Admission{After: begun[3]}); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("an event after one that still waits = %v, want ErrQueueFull", err)
	}
	if _, err := admit(corehook.Admission{After: begun[2]}); err != nil {
		t.Fatalf("an event after one that has entered: %v", err)
	}
	client.queue.drainAll()

	// A withdrawal of consent is final for what was begun before it.
	client.consentEpoch.Add(1)
	if _, err := admit(corehook.Admission{After: begun[0]}); !errors.Is(err, ErrConsentDenied) {
		t.Fatalf("after a withdrawal and a new grant = %v, want ErrConsentDenied", err)
	}
	if receipt, err := admit(corehook.Admission{Wait: true}); err != nil || receipt.Epoch != begun[0].Epoch+1 {
		t.Fatalf("a new object: %+v, %v", receipt, err)
	}
}

// The worker drains the queue without the intake lock, so an event may come to
// wait while a drain is under way. It must not stay behind the emptied queue.
func TestEventThatWaitsDuringADrainIsNotStranded(t *testing.T) {
	queue := newBoundedQueue(1)
	for range 2 {
		queue.enqueueOrWait(Event{Name: "drained"})
	}
	joined := false
	drained := queue.drainAllVisit(func(Event) {
		if !joined {
			joined = true
			if ticket, ok := queue.enqueueOrWait(Event{Name: "new"}); !ok || ticket == 0 {
				t.Fatalf("the new event got ticket %d (%v), want it to wait", ticket, ok)
			}
		}
	})
	if event, ok := queue.receive(); drained != 2 || !ok || event.Name != "new" {
		t.Fatalf("drained %d events, then received %q (%v), want 2 and the new event", drained, event.Name, ok)
	}
}

// A client that closes against an endpoint that is down keeps or reports its
// waiting events like the queued ones.
func TestWaitingEventsJoinTheCloseRemnant(t *testing.T) {
	ids := []string{
		"9909a262-cc9a-5729-a0b2-7daf2e7a482d",
		"73a5f68d-34ee-565e-bfd2-04b04129c6ff",
		"2b86aef7-b63e-5a03-b3dd-b7f78898568b",
		"a2dd3b16-4a48-5886-bcb1-a2c9391711af",
	}
	for _, spooled := range []bool{true, false} {
		t.Run(fmt.Sprintf("spooled_%v", spooled), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				state, handler := newSpoolTestHandler(t)
				dir := ""
				if spooled {
					dir = t.TempDir()
				}
				client := newSpoolTestClient(t, "https://ingest.example.test", dir, nil, func(cfg *Config) {
					cfg.BatchSize, cfg.BufferSize = 1, 1
					if !spooled {
						// Only the consent floor reports a discarded remnant.
						cfg.ConsentFloor = &ConsentFloorConfig{}
					}
					cfg.HTTPClient = &http.Client{Transport: apiDecisionForwarder(func(r *http.Request) (*http.Response, error) {
						defer r.Body.Close()
						response := httptest.NewRecorder()
						handler.ServeHTTP(response, r)
						return response.Result(), nil
					})}
				})
				if _, err := client.SetConsent(true); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				state.setOutcome(http.StatusServiceUnavailable, "", "")
				for i, id := range ids {
					// The first is held by the worker, the second fills the queue.
					if _, err := client.admit(Event{ID: id, Name: "e"}, corehook.Admission{Wait: i > 1}); err != nil {
						t.Fatalf("event %d: %v", i, err)
					}
					synctest.Wait()
				}
				if err := client.Enqueue(Event{Name: "e"}); !errors.Is(err, ErrQueueFull) {
					t.Fatalf("Enqueue while events wait = %v, want ErrQueueFull", err)
				}

				err := client.Close(context.Background())
				var statusErr *HTTPStatusError
				if !errors.As(err, &statusErr) {
					t.Fatalf("Close = %v, want the 503", err)
				}
				if !spooled {
					if !errors.Is(err, ErrEventsDiscarded) || !strings.Contains(err.Error(), "4 event(s)") {
						t.Fatalf("Close = %v, want all four events reported as discarded", err)
					}
					return
				}
				var kept []string
				for _, entry := range readSpoolRecordFile(t, dir).Events {
					var envelope struct {
						EventID string `json:"event_id"`
					}
					if err := json.Unmarshal(entry.Raw, &envelope); err != nil {
						t.Fatal(err)
					}
					kept = append(kept, envelope.EventID)
				}
				if !slices.Equal(kept, ids) {
					t.Fatalf("spooled %v, want %v", kept, ids)
				}
			})
		})
	}
}
