// Package corehook connects the optional packages of this module to parts of
// the core client that are not public API. The core fills the functions in when
// it is initialized; a package that takes a core client imports the core, so
// they are always set there. The client and the event travel as any, because this
// package cannot import the core.
package corehook

import "context"

// Receipt says how an event was admitted.
type Receipt struct {
	// Epoch is the client's denial generation at that moment.
	Epoch uint64
	// Ticket is the event's place among those that had to wait for room, from 1.
	// Zero means that it did not wait.
	Ticket uint64
}

// Admission is what an event asks for beyond the core's Enqueue, which is the
// zero value.
type Admission struct {
	// After is the receipt of the event that began the object this one belongs
	// to. The event is refused as denied once consent was withdrawn since, also
	// after a later grant, and as not fitting into the queue while that first
	// event itself still waits.
	After *Receipt
	// Wait lets an event that finds the queue full wait for room instead of
	// refusing it. Flush, close and a consent denial treat it as queued. Only a
	// full waiting room refuses it.
	Wait bool
}

var (
	// State reports the client's denial generation, and why the client takes no
	// event at all now: it is closed, or consent is denied. Nil otherwise.
	State func(client any) (epoch uint64, refusal error)

	// Enqueue admits one event.
	Enqueue func(client, event any, admission Admission) (Receipt, error)

	// Close is the core's Close with two differences: a final flush that fails
	// for a reason another attempt can cure is repeated while ctx's deadline
	// allows, and a ctx that has already ended only stops new events, so that a
	// later call can still send the accepted ones.
	Close func(ctx context.Context, client any) error
)
