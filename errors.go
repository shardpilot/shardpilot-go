package shardpilot

import (
	"errors"
	"fmt"
)

var (
	ErrClosed        = errors.New("shardpilot client is closed")
	ErrInvalidConfig = errors.New("invalid shardpilot config")
	ErrInvalidEvent  = errors.New("invalid shardpilot event")
	// ErrSchemaVersionInvalid refuses a present schema version outside 1..65535.
	// It also matches ErrInvalidEvent through errors.Is.
	ErrSchemaVersionInvalid = fmt.Errorf("%w: schema_version_invalid", ErrInvalidEvent)
	ErrQueueFull            = errors.New("shardpilot queue is full")
	ErrConsentDenied        = errors.New("shardpilot analytics consent is denied")

	// ErrNotInitialized refuses setters on a nil or zero-value client.
	ErrNotInitialized = errors.New("not_initialized: shardpilot client is not initialized")
	// ErrConsentShutdown refuses a decision after Close has begun.
	// It also matches ErrClosed through errors.Is.
	ErrConsentShutdown = fmt.Errorf("shutdown: %w", ErrClosed)
	// ErrConsentForcedMinor refuses an ordinary grant of restricted consent.
	ErrConsentForcedMinor = errors.New("consent_forced_minor: ordinary grants cannot reverse forced-minor denial")
	// ErrSpoolPurgeFailed refuses a grant until earlier purge debt is settled.
	ErrSpoolPurgeFailed = errors.New("spool_purge_failed: retained analytics still owe a purge")

	// ErrReservedEventName refuses an SDK-owned or runtime-only name at
	// Track/Enqueue intake. It also matches ErrInvalidEvent through errors.Is.
	ErrReservedEventName = fmt.Errorf("%w: reserved_event_name", ErrInvalidEvent)

	// ErrEventTooLarge refuses an event at intake whose wire JSON, with
	// surrounding whitespace trimmed, is longer than 2048 bytes: the ingest
	// per-event cap, which rejects the same event as event_too_large. An
	// event of exactly 2048 bytes is admitted. Nothing is queued or sent.
	ErrEventTooLarge = errors.New("event_too_large: shardpilot event exceeds the 2048-byte ingest limit")

	// ErrInvalidEventID refuses a caller ID outside the canonical UUID shape.
	// It also matches ErrInvalidEvent through errors.Is.
	ErrInvalidEventID = fmt.Errorf("%w: invalid_event_id", ErrInvalidEvent)

	// ErrEventNameRequired refuses an empty or ASCII-whitespace-only name.
	// It also matches ErrInvalidEvent through errors.Is.
	ErrEventNameRequired = fmt.Errorf("%w: event_name_required", ErrInvalidEvent)

	// ErrConsentUnknown is returned by Track/Enqueue under the opt-in
	// consent floor (Config.ConsentFloor) while no explicit consent decision
	// has been recorded: the floor's consent-first posture transmits nothing
	// for an undecided actor. Never returned when the floor is off — the
	// default posture keeps the pipeline open under unknown consent.
	ErrConsentUnknown = errors.New("shardpilot analytics consent is not decided")

	// ErrConsentReceiptPending is returned by Track (and explicit Flush)
	// under the consent floor while an analytics-grant consent receipt is
	// retained undispatched: events sent meanwhile would overtake the grant
	// on the wire, and on a strict-consent workspace be terminally
	// suppressed. Transient — the receipt dispatches on the worker cadence
	// (or the next Track/Flush attempt) and the pipeline reopens.
	ErrConsentReceiptPending = errors.New("shardpilot consent receipt awaits dispatch")

	// ErrConsentPending is returned by Close under the consent floor when
	// undelivered consent receipts could not be made durable: with no
	// Config.SpoolDir there is no durable outbox, and with one a failed
	// outbox write is still owed. The receipts would be lost if the process
	// exited, so Close declines to complete; deliver or persist them by
	// calling Close again (it retries both), or accept the loss by exiting
	// anyway.
	ErrConsentPending = errors.New("shardpilot consent receipts are pending durable delivery")

	// ErrConsentOutboxFull refuses a grant under the consent floor when the
	// receipt outbox is at capacity with retained denials and holds no pure
	// grant to evict. Live consent state is unchanged until a denial drains.
	ErrConsentOutboxFull = errors.New("consent_outbox_full: shardpilot consent outbox is full of retained denials")

	// ErrInvalidConsentDecision is returned by SetConsentDecision for a
	// decision value that is not ConsentDecisionGranted,
	// ConsentDecisionDenied, or ConsentDecisionDeniedForcedMinor.
	ErrInvalidConsentDecision = errors.New("invalid_consent: invalid shardpilot consent decision")

	// ErrInvalidConsentNotice refuses a grant with malformed notice metadata.
	// Denials apply with consent_notice_invalid as a warning and omit the tuple.
	ErrInvalidConsentNotice = errors.New("consent_notice_invalid: invalid shardpilot consent notice")

	// ErrInvalidConsentIdentity refuses a grant when the configured identity
	// has no admissible consent actor: an identifier exceeds the 512-byte
	// receipt bound, or a client source has a UserID and no AnonymousID (its
	// self-asserted UserID is never a consent key). Denial still applies
	// locally with a consent_actor_invalid warning and no receipt. Neither
	// mode truncates, rewrites, or substitutes the actor.
	ErrInvalidConsentIdentity = errors.New("consent_actor_invalid: shardpilot consent identity has no admissible consent actor")

	// ErrConsentActorMismatch is returned by Track/Enqueue under the opt-in
	// consent floor for an event whose per-event UserID/AnonymousID override
	// resolves to a DIFFERENT effective actor than the configured identity
	// the floor's decision covers. The floor holds one client-side decision
	// for one actor: transmitting an override actor would publish events no
	// local decision (and no dispatched receipt) covers. Overrides that
	// resolve to the SAME effective actor pass through; per-actor decisions
	// beyond the configured identity belong to the server-side consent path
	// (the default posture). Never returned when the floor is off.
	ErrConsentActorMismatch = errors.New("shardpilot event actor differs from the consent-floor actor")

	// ErrEventsDiscarded reports — folded into Close's returned error under
	// the opt-in consent floor — that undelivered events were DISCARDED at
	// teardown: neither delivered nor durably retained. Without
	// Config.SpoolDir there is nothing to retain the close remnant in; with
	// one, the remnant's spool write can itself fail closed (an unpersisted
	// grant record refusing the write gate, or a persist failure — e.g.
	// disk full — the final retry could not recover). Typically these are
	// events the grant-receipt dispatch gate held through the final flush.
	// The discard is permanent history: every Close call keeps reporting
	// it, so silent event loss can never read as a clean teardown (the
	// discarded events are also counted in Stats.Dropped). Never returned
	// when the floor is off.
	ErrEventsDiscarded = errors.New("shardpilot events were discarded at close (no durable spool)")

	// ErrInvalidPurchase is returned by TrackPurchase and EnqueuePurchase
	// for a Purchase missing a required field (product, currency) or
	// carrying a non-finite amount. Nothing reaches the queue or the wire.
	ErrInvalidPurchase = errors.New("invalid shardpilot purchase")

	// ErrInvalidEconomyTx is returned by TrackEconomyTx and EnqueueEconomyTx
	// for an EconomyTx whose direction is not source or sink, whose
	// currency_type or reason is empty, or whose amount is not a positive
	// integer. Nothing reaches the queue or the wire.
	ErrInvalidEconomyTx = errors.New("invalid shardpilot economy transaction")

	// ErrBackendSourceRequired is returned by the typed backend-lane verbs
	// (TrackPurchase, EnqueuePurchase, TrackEconomyTx, EnqueueEconomyTx)
	// when Config.Source is not SourceBackend. The canonical purchase and
	// economy_tx schemas pin source to "backend"; the verbs refuse rather
	// than rewriting the event's source, so a client-tier credential can
	// never assert revenue or the economy.
	ErrBackendSourceRequired = errors.New("shardpilot event requires Source backend")

	// ErrExperimentsNotConfigured is returned by the experiment surface
	// when the consumer is not opted in (Config.ExperimentsEnabled false —
	// the default): no assignment plane is configured, nothing is fetched,
	// served, or emitted.
	ErrExperimentsNotConfigured = errors.New("shardpilot experiments are not configured")

	// ErrInvalidExperimentAgeBand refuses an unsupported or conflicting age
	// declaration before an experiment assignment request is sent.
	ErrInvalidExperimentAgeBand = errors.New("invalid shardpilot experiment age band")

	// ErrExperimentNoAssignment is returned by the experiment fact
	// producers when no assignment is currently served for the experiment
	// (nothing fetched, a not-assigned verdict, a kill, or the plane's
	// fail-closed latch): facts describe an assignment the app ACTED on.
	ErrExperimentNoAssignment = errors.New("shardpilot experiment has no served assignment")

	// ErrExperimentFactUnavailable is returned by the experiment fact
	// producers when the served assignment cannot produce an in-contract
	// analytics fact: it carries no server-minted subject-fact key (the
	// SDK-minted subject id never rides analytics facts), or the client
	// has no configured AnonymousID (experiment facts must carry the SDK
	// client identity for erasure reachability).
	ErrExperimentFactUnavailable = errors.New("shardpilot experiment assignment cannot produce an analytics fact")

	// ErrInvalidExperimentFact is returned by the experiment fact
	// producers for out-of-contract inputs: an empty experiment key; an
	// outcome key outside the platform's grammar or naming an IP address; an
	// outcome value that is not an integer of magnitude at most 2^53; an
	// outcome earlier than the application it follows. The fact is refused
	// whole; nothing is queued.
	ErrInvalidExperimentFact = errors.New("invalid shardpilot experiment fact")

	// ErrExperimentNotApplied is returned by TrackExperimentOutcome when the
	// assignment is served but this session has not applied it: an outcome
	// follows an application, so call ApplyExperimentVariant first.
	ErrExperimentNotApplied = errors.New("shardpilot experiment has not been applied in this session")

	// ErrInvalidExperimentSubject is returned by ExperimentSubject for a
	// SubjectKey outside the spcid_ grammar, an AnonymousID over 512 bytes or
	// an unknown consent value, and by its Fetch when the platform refuses
	// the subject. The handle never retries with another subject.
	ErrInvalidExperimentSubject = errors.New("invalid shardpilot experiment subject")
)
