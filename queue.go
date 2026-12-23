package shardpilot

import (
	"sync"
	"sync/atomic"
)

// boundedQueue is an in-memory, bounded event buffer. It is memory-only by
// default: events still buffered when the process exits are lost — unless
// the opt-in bounded disk spool (Config.SpoolDir; see spool.go) is
// configured, which adds at-least-once delivery across restarts with a
// retry-age cap and a dead-letter callback for events that cannot be
// delivered before they age out.
type boundedQueue struct {
	ch chan Event
	// Highest experiment sequence discarded without passing the worker.
	// Competing destructive drains may observe their removals out of order.
	drainedFactSeq atomic.Uint64

	// waiting holds accepted events that found ch full (enqueueOrWait), oldest
	// first, up to waitingLimit. The consumer lets them into ch as it makes room
	// (admitWaiting). waitingLeft counts those that have left, so an event's
	// ticket, its place among all that ever waited, tells whether it still does.
	waitingMu    sync.Mutex
	waiting      []Event
	waitingLimit int
	waitingLeft  uint64
	waitingTurn  bool
}

// minWaitingLimit is how many events may wait behind a queue configured smaller
// than this; a larger queue lets as many wait as it holds.
const minWaitingLimit = 1000

func newBoundedQueue(size int) *boundedQueue {
	return &boundedQueue{ch: make(chan Event, size), waitingLimit: max(size, minWaitingLimit)}
}

func (q *boundedQueue) enqueue(event Event) bool {
	select {
	case q.ch <- event:
		return true
	default:
		return false
	}
}

// enqueueOrWait is enqueue for an event that must not be refused because the
// queue is full right now: it waits for room, behind the events that already
// wait, and gets a ticket. Zero is the ticket of an event that did not have to
// wait. Only a full waiting room refuses it.
func (q *boundedQueue) enqueueOrWait(event Event) (ticket uint64, admitted bool) {
	q.waitingMu.Lock()
	defer q.waitingMu.Unlock()
	if len(q.waiting) == 0 && q.enqueue(event) {
		return 0, true
	}
	if len(q.waiting) >= q.waitingLimit {
		return 0, false
	}
	q.waiting = append(q.waiting, event)
	return q.waitingLeft + uint64(len(q.waiting)), true
}

// stillWaits reports whether the event with this ticket has not entered ch yet.
func (q *boundedQueue) stillWaits(ticket uint64) bool {
	if ticket == 0 {
		return false
	}
	q.waitingMu.Lock()
	defer q.waitingMu.Unlock()
	return ticket > q.waitingLeft
}

// admitWaiting shares out the room of one received event; every consumer calls it
// after a receive. Every second time the oldest waiting event gets the room, and
// otherwise it stays open: waiting events that took all of it would keep every
// new one out for as long as others come to wait. An emptied ch always takes the
// oldest, so nothing waits behind an empty queue.
//
// The lock is taken even when nothing seems to wait: a producer that found ch
// full may be about to join.
func (q *boundedQueue) admitWaiting() {
	q.waitingMu.Lock()
	defer q.waitingMu.Unlock()
	if len(q.waiting) == 0 {
		return
	}
	q.waitingTurn = !q.waitingTurn
	if (!q.waitingTurn && len(q.ch) > 0) || !q.enqueue(q.waiting[0]) {
		return
	}
	q.waiting[0] = Event{}
	q.waiting = q.waiting[1:]
	q.waitingLeft++
	if len(q.waiting) == 0 {
		q.waiting = nil
	}
}

// receive takes the oldest event without blocking.
func (q *boundedQueue) receive() (Event, bool) {
	select {
	case event := <-q.ch:
		q.admitWaiting()
		return event, true
	default:
		return Event{}, false
	}
}

func (q *boundedQueue) drainAll() int {
	return q.drainAllVisit(nil)
}

func (q *boundedQueue) drainAllVisit(visit func(Event)) int {
	// The waiting events first: a receive running meanwhile finds none to let in.
	q.waitingMu.Lock()
	waiting := q.waiting
	q.waiting = nil
	q.waitingLeft += uint64(len(waiting))
	q.waitingMu.Unlock()
	if visit != nil {
		for _, event := range waiting {
			visit(event)
		}
	}
	count := len(waiting)
	for {
		select {
		case event := <-q.ch:
			for seen := q.drainedFactSeq.Load(); event.expFactSeq > seen; seen = q.drainedFactSeq.Load() {
				if q.drainedFactSeq.CompareAndSwap(seen, event.expFactSeq) {
					break
				}
			}
			if visit != nil {
				visit(event)
			}
			count++
		default:
			// An event may have come to wait meanwhile, when the caller does not
			// hold the intake lock.
			q.admitWaiting()
			return count
		}
	}
}

// NOTE: there is deliberately no drain-and-re-enqueue filter on this queue.
// A filter draining keepers while the worker keeps receiving from q.ch can
// reorder unrelated events (a later queued event received mid-drain
// overtakes an earlier keeper still awaiting re-enqueue) — the intake lock
// only fences PRODUCERS, never the consumer. Selective removal (the
// sentinel purge) therefore happens per event on the consumer side, where
// the worker owns the receive: see admitReceivedEvent and the close
// remnant's per-member check.

func (q *boundedQueue) drainInto(events []Event, limit int) []Event {
	for len(events) < limit {
		event, ok := q.receive()
		if !ok {
			return events
		}
		events = append(events, event)
	}
	return events
}
