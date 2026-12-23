package shardpilot

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shardpilot/shardpilot-go/internal/corehook"
)

type Client struct {
	cfg        Config
	clock      Clock
	queue      *boundedQueue
	transport  transport
	stats      statsCollector
	rejections rejectionHistory

	// startupResendWakeAt is the absolute deadline for the next look at
	// spool work that carries no deadline of its own (see nextPacingWake).
	// Absolute, not a duration recomputed per iteration: unrelated wakes must
	// only be able to SHORTEN the wait, never restart it. Read and written on
	// the worker goroutine alone.
	startupResendWakeAt time.Time

	// consentWakeHook holds a func() invoked immediately before a consent
	// wake is emitted. Test-only; see wakeConsentDispatch. An atomic because
	// the worker is already running when a test installs it. Never set in
	// production.
	consentWakeHook atomic.Value

	// warnedPlatforms remembers which unmapped platform values have already
	// been reported, so a misconfigured host is told ONCE per distinct value
	// rather than once per event. A warning that repeats per event is a
	// warning that gets filtered out, and a filtered warning is the silence
	// it was added to end.
	// Distinct host-supplied platform values already reported, so each is
	// named once rather than on every event. BOUNDED: the key is untrusted
	// host input (`Event.Platform` is per-event), so an unbounded set here
	// grows with the caller's cardinality, not with ours.
	warnedMu            sync.Mutex
	warnedPlatforms     map[string]bool
	warnedPlatformsFull bool

	// jitter is the uniform [0, 1) source for the publish backoff's full
	// jitter; tests pin it for deterministic schedules. Only the flush
	// worker goroutine reads it. Nil falls back to the shared math/rand
	// source (bare Clients constructed in tests).
	jitter func() float64

	// publishSuccesses counts every successful batch publish on ANY path —
	// including synchronous Track publishes on caller goroutines. The worker
	// samples it (against workerSeenSuccesses) to learn that the endpoint
	// recovered while it was waiting out a retry deadline: a success that
	// happened after the deadline was armed clears the deferral and resets
	// the backoff, exactly like a success on the worker's own path.
	publishSuccesses atomic.Uint64

	// workerSeenSuccesses is the worker's last-consumed publishSuccesses
	// value. Owned by the flush worker goroutine exclusively (resynced by
	// applyRetryPacing when a publish outcome settles, so a success
	// concurrent with a failing publish is never mistaken for a later
	// recovery).
	workerSeenSuccesses uint64

	// workerPacingFromRestore distinguishes the startup spool deadline from
	// pacing armed by this worker's own publish outcomes. A never-attempted
	// batch does not own the startup deadline. Worker goroutine only.
	workerPacingFromRestore bool

	// pacingWake nudges a parked worker when publishSuccesses moves, so a
	// recovery proven by a synchronous Track retries the held batch NOW
	// instead of at the next flush tick (which can be minutes away).
	// Capacity 1 with non-blocking sends: one pending nudge is enough.
	pacingWake chan struct{}

	flushRequests chan flushRequest
	stop          chan struct{}
	workerDone    chan struct{}
	lifecycleMu   sync.Mutex

	// The consent ticket line serializes the SLOW half of SetConsent — disk
	// persistence and the sender handoff — in the exact order the fast
	// halves were admitted, WITHOUT making intake or a later decision's
	// in-memory flip wait behind an earlier decision's fsync. Tickets are
	// assigned under lifecycleMu together with each immediate denial (so the
	// ticket order IS the decision order), and each decision waits for its
	// ticket before touching disk: the persisted record and the transmitted
	// sequence always agree with the in-memory order — the last decision's
	// write lands last — while a denial issued during an earlier decision's
	// stalled write still rejects Track/Enqueue from the moment it was
	// issued. consentTicketNext is guarded by lifecycleMu;
	// consentTicketServing by consentTurnMu.
	consentTurnMu        sync.Mutex
	consentTurnCond      *sync.Cond
	consentTicketNext    uint64
	consentTicketServing uint64

	// consentDecisionsWG counts consent calls admitted BEFORE Close
	// stored the closed flag (both happen under lifecycleMu, so the set is
	// exact). Close waits for them — bounded by its context — before
	// stopping and draining the consent sender: a pre-Close decision's
	// record write, spool purge, and transmission handoff must not be
	// abandoned by teardown (a stranded enqueue would silently never
	// transmit; an interrupted denial could leave a stale granted record on
	// disk). Decisions arriving after Close are refused before taking a ticket.
	consentDecisionsWG sync.WaitGroup

	trackWG       sync.WaitGroup
	closeMu       sync.Mutex
	closeInFlight bool
	closeComplete bool
	closeDone     chan struct{}
	stopOnce      sync.Once
	closeErr      error
	closed        atomic.Bool
	consent       atomic.Int32

	// closeExpired marks a cached verdict whose event-plane part is only the
	// closing context's expiry while background work drained: a later Close
	// waits again instead of returning it.
	closeExpired bool

	// consentEpoch is the denial generation counter: SetConsent(false)
	// increments it so the worker discards events it has already pulled
	// into its local batch. The worker tracks the last epoch it observed
	// and drops its held batch whenever the epoch moved, which guarantees
	// events enqueued before a denial never survive into a later granted
	// period.
	consentEpoch atomic.Uint64

	// expFactPurgeEpoch is the real-subjects sentinel purge counter: the
	// sentinel withdraws experiment facts already accepted into the
	// pipeline, and the worker — which may hold some in its local batch —
	// filters that batch when it next observes a moved epoch (see
	// dropWithdrawnExperimentFacts). workerSeenExpFactPurge is the
	// worker-goroutine-owned seen mark (the retainedRequest discipline: no
	// lock, single goroutine).
	expFactPurgeEpoch      atomic.Uint64
	workerSeenExpFactPurge uint64

	// expKeyWithdrawEpoch counts per-experiment fact withdrawals (an
	// age_ineligible refusal withdraws ONE experiment's facts for the
	// refused subject; see withdrawExperimentKeyFactsUnderLock), and
	// expKeyWithdrawals records them: experiment key → subject fact key →
	// the epoch of the latest withdrawal. A fact is withdrawn when its
	// build stamp (Event.expKeyWithdrawEpoch) predates a matching
	// withdrawal. expKeyWithdrawMu guards the map and orders the epoch's
	// publication after it; it is a leaf lock. workerSeenKeyWithdraw is the
	// worker-goroutine-owned seen mark, like workerSeenExpFactPurge.
	// The fact-key prune (pruneExperimentFactKeys) removes an entry once no
	// live fact of its experiment carries its key: a withdrawal applies only
	// to facts built before it, so once those are gone nothing reads it.
	expKeyWithdrawMu      sync.Mutex
	expKeyWithdrawals     map[string]map[string]uint64
	expKeyWithdrawEpoch   atomic.Uint64
	workerSeenKeyWithdraw uint64

	// expSubjects is the open ExperimentSubject handles, guarded by
	// expSubjectsMu (taken after lifecycleMu, before a handle's own lock).
	expSubjectsMu sync.Mutex
	expSubjects   map[*ExperimentSubject]struct{}

	// expFactSeq numbers the experiment facts handed to the analytics queue
	// (Event.expFactSeq), under lifecycleMu with the send, so the queue holds
	// them in sequence order. expPipelineLow is the worker's low-water mark:
	// every experiment fact with a lower sequence has left the queue and the
	// worker's batches (delivered, dropped, or spooled and no longer held).
	// The worker publishes it (publishExpPipelineLow) from
	// workerLastFactSeq, the highest sequence it has received, the queue's
	// highest discarded sequence, and the lowest one its batch still holds;
	// a stale mark only keeps a key live longer. expChunkHeld is set while
	// the worker holds pulled spool resend chunks: their members are out
	// of the mirror's reach for a moment, so
	// the prune waits.
	expFactSeq        atomic.Uint64
	expPipelineLow    atomic.Uint64
	workerLastFactSeq uint64
	expChunkHeld      atomic.Bool

	// spoolLeftUnloaded reports that the spool record was left on disk
	// unread at start (its directory could not be made private): a later
	// run may still load its facts, so this process never prunes the
	// fact-key history. Written once during construction.
	spoolLeftUnloaded bool

	// deferredSpoolLetters holds dead-letters produced by spool work done
	// under a state lock (the drop-time owed-exposure capture runs under
	// e.mu); they dispatch at the next off-lock drain point — the
	// integrator callback must never run with a lock held.
	deferredLettersMu    sync.Mutex
	deferredSpoolLetters []SpoolDeadLetter

	// consentGate carries a context cancelled on consent denial so event
	// publishes already in flight abort instead of completing against a
	// freshly denied actor. SetConsent stores the denied state before
	// swapping in a fresh gate, and publishers load the gate before
	// re-checking denial, so every denial either cancels the gate an
	// in-flight publisher holds or is visible to that publisher's
	// re-check.
	consentGate atomic.Pointer[consentGateState]

	// consentSends feeds the single consent sender goroutine (started
	// lazily by consentSenderOnce) so consent decisions are transmitted
	// in SetConsent call order. consentSenderDone is closed when the
	// sender exits; Close waits on it (bounded by the Close context, like
	// workerDone) so decisions recorded before Close are transmitted
	// before Close returns.
	consentSends      chan consentRequest
	consentSenderOnce sync.Once
	consentSenderDone chan struct{}

	// rc is the remote-config machinery; nil when RemoteConfigEnabled is
	// false (fetches fail remote_config_not_configured, getters serve
	// defaults).
	rc *remoteConfigState

	// exp is the experiment-assignment consumer; nil when
	// Config.ExperimentsEnabled is false — the default, with no experiment
	// code paths at all (the public experiment surface refuses
	// ErrExperimentsNotConfigured).
	exp *experimentsState

	// expLaneDone is closed when the experiments background lane goroutine
	// exits; nil when the consumer is not enabled. Close waits on it
	// (bounded by its context) like workerDone.
	expLaneDone chan struct{}
	// expLaneCtx bounds the lane's network work; expLaneCancel ends it. Close
	// cancels it before its own experiment sweeps, which take the emission
	// lock an in-flight apply request holds, so Close never waits out the
	// lane's request.
	expLaneCtx    context.Context
	expLaneCancel context.CancelFunc

	// spool is the opt-in bounded disk spool; nil when Config.SpoolDir is
	// unset (today's memory-only behavior, unchanged).
	spool *diskSpool

	// consentOutbox is the consent floor's receipt outbox; nil unless
	// Config.ConsentFloor is set (see consent_outbox.go). Durable when
	// SpoolDir is also set, in-memory otherwise.
	consentOutbox *consentOutbox

	// consentWake nudges the worker to run a consent dispatch pass promptly
	// after a decision under the consent floor, instead of waiting for the
	// flush tick. Capacity 1 with non-blocking sends; nil when the floor is
	// off (a nil channel never fires in the worker's select).
	consentWake chan struct{}

	// consentGrantArming counts floor GRANT decisions whose receipt is not
	// yet appended to the outbox: once prior purge work is settled, the slow
	// half flips live state before appending the receipt, and
	// in that window a concurrent Track/worker flush would see granted with
	// an empty outbox — an unarmed gate — and ship a batch BEFORE the grant
	// receipt exists. The counter arms the dispatch gate across the window
	// (incremented at admission under lifecycleMu, decremented once
	// the slow half has appended the receipt — or established that none
	// will exist), so the event path reopens only once the receipt is the
	// gate's own source of truth: receipt-armed-before-observable-grant,
	// adapted to the fast/slow lock split.
	consentGrantArming atomic.Int64

	// closeDiscardedEvents counts undelivered events a MEMORY-ONLY floor
	// client discarded when the worker stopped (no spool to retain them —
	// typically a gated final flush's remnant). Written by the worker's
	// stop path before workerDone closes; folded into Close's verdict as
	// ErrEventsDiscarded on every Close call, so the loss can never read
	// as a clean teardown.
	closeDiscardedEvents atomic.Uint64

	// closeLoss is the first failure that cost accepted events for good since a
	// repeating close began (closeRepeats; see shutdown). The attempts that
	// follow it say nothing about those events, so closeDiscardVerdict folds it
	// into every Close verdict.
	closeRepeats atomic.Bool
	closeLoss    atomic.Pointer[error]

	// consentRecordApplyMu serializes every consent-record disk write under
	// the floor: a decision's own disk section (already serial through the
	// ticket turn) BLOCK-locks it, while an owed-record retry at a dispatch
	// point TRY-locks — an opportunistic retry must never make Track or the
	// worker wait out a stalled decision write. Because the owed slot below
	// is only mutated under this lock together with the write it describes,
	// a retry that wins the lock always re-applies the CURRENT owed decision
	// (never a superseded one over a newer record).
	consentRecordApplyMu sync.Mutex

	// consentOwedMu guards consentRecordOwed for cheap reads (the deny-proof
	// dispatch hold); mutations happen under consentRecordApplyMu too.
	consentOwedMu sync.Mutex

	// consentStampMu guards lastConsentStamp: the per-client MONOTONIC
	// decision-stamp seam (consentDecisionStamp). Same-tick decisions must
	// mint strictly increasing decided_at values or the reload's
	// strictly-newer override would miss the newest decision after a crash.
	consentStampMu   sync.Mutex
	lastConsentStamp string

	// consentRecordOwed is the floor decision whose durable record write is
	// still OWED (failed, deliberately withheld while the grant's receipt
	// trail write is itself owed — receipt-first — or a failed reload
	// heal). Carries the decision's decided-at stamp so the retried record
	// keeps the ordering instant of the decision it describes. Retried at
	// every dispatch point (retryOwedConsentRecord); while a DENIAL is
	// owed, the trail's in-scope proof receipt is held from dispatch so the
	// only durable evidence of the denial cannot prune away before the
	// record heals. Nil when nothing is owed; each new decision's slow half
	// overwrites it — which is why the outbox ALSO marks incomplete pairs
	// per receipt (consentOutbox.recordOwedKeys): the slot alone would
	// forget an older receipt's owed record when a newer decision's write
	// fails too.
	consentRecordOwed *consentOwedRecord

	// consentMintOwed is the floor decision whose RECEIPT could not be
	// minted (idempotency-key generation failed): the decision applied
	// locally, its receipt is owed — retried at every dispatch point
	// (retryOwedConsentMint), pending Close until it lands. Guarded by
	// consentOwedMu; mutations happen under consentRecordApplyMu too. Nil
	// when nothing is owed; the newest decision owns the slot (a successful
	// newer mint supersedes an owed older one — see consentOwedMint).
	consentMintOwed *consentOwedMint

	// consentMintIDFn is the receipt idempotency-key mint seam, injectable
	// so tests can exercise mint failure deterministically (nil = uuidv7).
	// Guarded by consentOwedMu.
	consentMintIDFn func() (string, error)

	// consentSlowHalfGate, when non-nil, is invoked between a decision's
	// FAST half (the live-state flip published under lifecycleMu) and its
	// slow half (ticket turn, disk persistence, receipt append) — the exact
	// window the grant handoff's fast-half check covers. Test seam so the
	// window can be held open deterministically; nil in production, and set
	// only before the decision under test starts (no concurrent mutation).
	consentSlowHalfGate func()

	// drainReceiveSeam, when non-nil, is invoked for each event the bulk
	// flush drain receives BEFORE its admission — the mid-drain window
	// where a consent flip can land between the drain's boundary settle
	// and an event's append. Test seam (the consentSlowHalfGate
	// discipline); nil in production.
	drainReceiveSeam func(Event)

	// spoolResendHandoffSeam, when non-nil, is invoked with the pulled
	// spool chunk after pullResendChunk and BEFORE the transport-handoff
	// withdrawal re-check — the window where a real-subjects sentinel can
	// land against an already-pulled chunk. Test seam; nil in production.
	spoolResendHandoffSeam func(chunk []spoolEntry)

	// builtBatchHandoffSeam, when non-nil, is invoked with the worker's
	// batch after buildBatchIsolating and BEFORE the built-batch withdrawal
	// re-check (dropWithdrawnBuiltBatch) — the window where a real-subjects
	// sentinel can land between the dispatch-point purge check and the
	// transport/spool handoff of the built bytes, on the dispatch and flush
	// paths alike. Test seam; nil in production.
	builtBatchHandoffSeam func(batch []Event)

	// respoolAppendSeam, when non-nil, is invoked with a failed batch's
	// spool-eligible entries after the respool's age-refusal filter and
	// BEFORE the spool append — the window where an age refusal can land
	// between the two. Test seam; nil in production.
	respoolAppendSeam func(eligible []spoolEntry)

	// keyWithdrawPublishedSeam, when non-nil, is invoked right after an age
	// refusal publishes its withdrawal generation, before its spool sweep
	// removes anything (withdrawExperimentKeyFactsUnderLock). Test seam;
	// nil in production.
	keyWithdrawPublishedSeam func()

	// initialDeferUntil seeds the flush worker's retry-pacing deadline from
	// the spool's persisted retry_after_until_ms, so server backpressure
	// captured before a restart still holds automatic publishes for the
	// remaining window. Set before the worker starts; zero when none.
	initialDeferUntil time.Time

	// retainedRequest is the built wire request a retriably failed worker
	// publish retained alongside its in-memory batch. Owned by the flush
	// worker goroutine exclusively (every path that reads or writes it —
	// publishWorkerBatch, flushAvailable, the close remnant — runs there).
	// In-process retries rebuild THROUGH it (buildBatchIsolating) so the
	// bytes a retry puts on the wire are the bytes the failure spooled, even
	// when the caller mutates nested Props/Context values after Enqueue; it
	// is cleared whenever the batch it described is delivered, dropped, or
	// discarded.
	retainedRequest batchRequest
}

type flushRequest struct {
	ctx   context.Context
	reply chan error
}

func NewClient(cfg Config) (*Client, error) {
	normalized, err := normalizeConfig(cfg)
	if err != nil {
		return nil, err
	}

	client := &Client{
		cfg:               normalized,
		clock:             realClock{},
		jitter:            rand.Float64,
		queue:             newBoundedQueue(normalized.BufferSize),
		transport:         newHTTPTransport(normalized),
		pacingWake:        make(chan struct{}, 1),
		flushRequests:     make(chan flushRequest),
		stop:              make(chan struct{}),
		workerDone:        make(chan struct{}),
		consentSends:      make(chan consentRequest, consentSendBuffer),
		consentSenderDone: make(chan struct{}),
	}
	client.consentTurnCond = sync.NewCond(&client.consentTurnMu)
	client.consentGate.Store(newConsentGateState())

	// A stored forced-minor restriction survives either mode. This read
	// can only close analytics; it never grants permission or changes dir
	// permissions. Other floor-off consent states remain memory-only.
	if normalized.ConsentFloor == nil && normalized.SpoolDir != "" {
		if state, ok := loadConsentRecord(normalized.SpoolDir, consentActorDigest(normalized)); ok && state == ConsentDeniedForcedMinor {
			client.consent.Store(consentStateDeniedForcedMinor)
		}
	}

	// Consent-floor init runs FIRST when the floor is opted in: it resolves
	// the LIVE consent truth — the outbox reload, the identity contract, the
	// receipt trail's tail overriding (and healing) a stale decision record
	// — before ANY spool data is loaded, so initSpool below trusts the
	// RESOLVED state. The worker re-publishes loaded chunks, so seeding
	// resend work under a stale grant whose operative decision was a durable
	// denial would transmit pre-denial events (see initSpool's grant-only
	// rule under the floor).
	if normalized.ConsentFloor != nil {
		client.consentWake = make(chan struct{}, 1)
		client.initConsentFloor(os.Rename, os.Chmod)
	}
	// Spool init runs before the worker starts: it seeds initialDeferUntil
	// and the resend queue the worker consumes. Dead-letters it produced are
	// emitted only after the client is fully wired.
	var initDeadLetters []SpoolDeadLetter
	var initRetention spoolLoadOutcome
	if normalized.SpoolDir != "" {
		client.spool = newDiskSpool(normalized)
		client.spool.countForeign = func(n int) {
			client.stats.spoolForeignMerged.Add(uint64(n))
		}
		initDeadLetters, initRetention = client.initSpool()
	}
	if normalized.RemoteConfigEnabled {
		client.rc = newRemoteConfigState(normalized)
		client.rc.preload(client.ConsentState() == ConsentGranted)
	}
	if normalized.ExperimentsEnabled {
		// The experiment-assignment consumer (dark unless opted in — while
		// off there is no subject-id mint, no fetch, no lane goroutine, no
		// fact emission, and no new persistence keys). Preload retains
		// private cached state; client-id assignments and facts wait for
		// this process's fresh host decision.
		client.exp = newExperimentsState(normalized)
		// The cadence jitter rides the client's seeded jitter seam — the
		// FIRST revalidation arm included, so fresh installs spread across
		// the ±10% window instead of herding at exactly 300s.
		client.exp.jitterFn = client.jitterValue
		client.exp.captureOwedDropFn = client.captureOwedExposuresForDrop
		client.exp.persistApplicationFn = client.persistExperimentApplication
		client.exp.retireApplicationFn = client.retireExperimentApplication
		client.exp.withdrawApplicationsFn = client.withdrawExperimentApplications
		client.exp.dropFn = client.stats.recordExperimentExposureDrop
		client.exp.outcomeDropFn = client.stats.recordExperimentOutcomeDrop
		client.exp.captureRetryFn = client.appendCaptureEntries
		// The sentinel bumps the pipeline-fact purge epoch UNDER e.mu,
		// atomically with its decisive state change, so no post-sentinel
		// fact can carry a pre-sentinel stamp (the purge filters are
		// stamp-aware).
		client.exp.factPurgeEpochBumpFn = func() { client.expFactPurgeEpoch.Add(1) }
		// The disk-spool leg of the sentinel joins the sentinel's DURABLE
		// commit under e.mu (see sentinelSpoolPurgeUnderLock): a crash
		// between the durable withdrawal and the off-lock pipeline purge
		// must not let the next launch resend withdrawn facts.
		client.exp.sentinelSpoolPurgeFn = client.sentinelSpoolPurgeUnderLock
		// An age refusal withdraws one experiment's facts from the pipeline
		// under e.mu, as part of its durable commit (see
		// withdrawExperimentKeyFactsUnderLock).
		client.exp.ageWithdrawFactsFn = client.withdrawExperimentKeyFactsUnderLock
		if client.exp.preload() {
			client.stats.setLastError("experiment_dir_private_failed")
			client.logf("shardpilot experiments: the state directory could not be made private (0700); persisted experiment state is not loaded and nothing serves from it")
		}
		client.recordLoadedApplicationRetention(initRetention)
		// The spool is loaded (initSpool ran above), so the restored fact-key
		// history can be pruned to the keys the restored facts still carry.
		client.restoreExperimentApplications()
		client.pruneExperimentFactKeys()
		client.expLaneDone = make(chan struct{})
		client.expLaneCtx, client.expLaneCancel = context.WithCancel(context.Background())
	}

	go client.run()
	if client.exp != nil {
		go client.runExperimentsLane()
	}
	client.emitSpoolDeadLetters(initDeadLetters)
	return client, nil
}

func (c *Client) Track(ctx context.Context, event Event) error {
	c.lifecycleMu.Lock()
	if c.closed.Load() {
		c.lifecycleMu.Unlock()
		return ErrClosed
	}
	if c.consentDenied() {
		c.lifecycleMu.Unlock()
		c.stats.dropped.Add(1)
		return ErrConsentDenied
	}
	if c.consentFloorEnabled() && c.consentUndecided() {
		// The consent floor's consent-first posture: an undecided actor
		// transmits nothing (distinct refusal from a denial, so the host can
		// tell "ask the user" from "the user said no").
		c.lifecycleMu.Unlock()
		c.stats.dropped.Add(1)
		return ErrConsentUnknown
	}
	if c.consentFloorEnabled() && c.consentFloorActorMismatch(event) {
		// The floor's decision covers the CONFIGURED identity only: an event
		// overriding UserID/AnonymousID to a different effective actor would
		// transmit an actor with no local decision and no receipt. Distinct
		// refusal; per-actor decisions beyond the configured one use the
		// server-side consent path.
		c.lifecycleMu.Unlock()
		c.stats.dropped.Add(1)
		return ErrConsentActorMismatch
	}
	if err := c.validateHostEventName(event.Name); err != nil {
		c.lifecycleMu.Unlock()
		return err
	}
	id, err := c.validateHostEventID(event.ID)
	if err != nil {
		c.lifecycleMu.Unlock()
		return err
	}
	if err := c.validateHostSchemaVersion(event.SchemaVersion); err != nil {
		c.lifecycleMu.Unlock()
		return err
	}
	event.ID = id
	event, err = c.prepareEvent(event)
	if err != nil {
		c.stats.recordFailure(err)
		c.lifecycleMu.Unlock()
		return err
	}
	c.trackWG.Add(1)
	c.lifecycleMu.Unlock()
	defer c.trackWG.Done()

	// The size precheck measures the wire bytes, encoded outside the lock.
	if err := c.encodeAtIntake(&event); err != nil {
		return c.refuseOversizeEvent()
	}

	if c.consentFloorEnabled() {
		// Track is a consent dispatch point: retained receipts go to the
		// transport BEFORE the event leg — and while an analytics-grant
		// receipt remains undispatched (parked in a backoff/Retry-After
		// window, or claimed by a concurrent pass), the event leg refuses
		// rather than overtake the grant on the wire. Transient: the
		// receipt dispatches on the worker cadence and the pipeline
		// reopens.
		handed, _ := c.dispatchConsentReceipts(ctx, false)
		if c.grantReceiptGateArmed(handed) {
			return ErrConsentReceiptPending
		}
	}

	err = c.publish(ctx, []Event{event})
	if errors.Is(err, ErrConsentDenied) {
		// A denial landed between Track's consent check above and the
		// publish; count the event as dropped, matching the check-time
		// denial path.
		c.stats.dropped.Add(1)
	}
	return err
}

func (c *Client) Enqueue(event Event) error {
	_, err := c.admit(event, corehook.Admission{})
	return err
}

// admit is Enqueue plus what an optional package may ask for beyond it (see
// corehook.Admission).
func (c *Client) admit(event Event, admission corehook.Admission) (corehook.Receipt, error) {
	var receipt corehook.Receipt
	// Prepare and encode before taking lifecycleMu, the lock a denial takes:
	// the size precheck marshals the caller's payload, which can be large.
	// The result is reported below, after the usual refusals in their order.
	staged, stageErr := c.stageEvent(event)
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()

	if c.closed.Load() {
		return receipt, ErrClosed
	}
	epoch, after := c.consentEpoch.Load(), admission.After
	if c.consentDenied() || (after != nil && after.Epoch != epoch) {
		c.stats.dropped.Add(1)
		return receipt, ErrConsentDenied
	}
	if c.consentFloorEnabled() && c.consentUndecided() {
		// Consent-first floor: nothing is even queued for an undecided
		// actor. The dispatch gate, by contrast, never blocks intake — a
		// parked grant receipt holds the worker's BATCH leg, not Enqueue.
		c.stats.dropped.Add(1)
		return receipt, ErrConsentUnknown
	}
	if c.consentFloorEnabled() && c.consentFloorActorMismatch(event) {
		// Same actor contract as Track: the floor's decision covers the
		// configured identity only, so an override to a different effective
		// actor is refused at intake rather than queued for transmission.
		c.stats.dropped.Add(1)
		return receipt, ErrConsentActorMismatch
	}
	if err := c.validateHostEventName(event.Name); err != nil {
		return receipt, err
	}
	if _, err := c.validateHostEventID(event.ID); err != nil {
		return receipt, err
	}
	if err := c.validateHostSchemaVersion(staged.SchemaVersion); err != nil {
		return receipt, err
	}
	if errors.Is(stageErr, ErrEventTooLarge) {
		return receipt, c.refuseOversizeEvent()
	}
	if stageErr != nil {
		return receipt, stageErr
	}
	event = staged
	// The intake stamp: the denial generation this admission happened
	// under. Enqueue holds lifecycleMu — the same lock a denial's fast
	// half takes to bump the epoch and drain the queue — so the stamp is
	// exact: an event admitted here is fully enqueued before any later
	// denial starts, and its stamp provably predates that denial's bump.
	event.intakeConsentEpoch = epoch
	receipt.Epoch = epoch
	admitted := false
	switch {
	case admission.Wait:
		receipt.Ticket, admitted = c.queue.enqueueOrWait(event)
	case after == nil || !c.queue.stillWaits(after.Ticket):
		admitted = c.queue.enqueue(event)
	}
	if !admitted {
		c.stats.dropped.Add(1)
		return receipt, ErrQueueFull
	}
	c.stats.enqueued.Add(1)
	return receipt, nil
}

// Flush drains queued work. Parsed 202 responses return nil even when individual
// events were rejected; inspect Rejections and Snapshot for those outcomes.
func (c *Client) Flush(ctx context.Context) error {
	reply := make(chan error, 1)
	request := flushRequest{ctx: ctx, reply: reply}

	select {
	case c.flushRequests <- request:
	case <-c.workerDone:
		return ErrClosed
	case <-contextDone(ctx):
		return contextCause(ctx)
	}

	select {
	case err := <-reply:
		return err
	case <-c.workerDone:
		return ErrClosed
	case <-contextDone(ctx):
		return contextCause(ctx)
	}
}

func (c *Client) Close(ctx context.Context) error {
	return c.shutdown(ctx, false)
}

// shutdown is Close. With retry, which is corehook.Close, the final flush is
// repeated (see finalFlush), and a context that has already ended stops nothing:
// the caller keeps what was accepted for a call that has time to send it.
func (c *Client) shutdown(ctx context.Context, retry bool) error {
	c.lifecycleMu.Lock()
	if retry {
		c.closeRepeats.Store(true)
	}
	c.closed.Store(true)
	c.lifecycleMu.Unlock()

	if retry && ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if err := c.waitForTracks(ctx); err != nil {
		return err
	}
	if err := c.waitForConsentDecisions(ctx); err != nil {
		return err
	}
	return c.finishClose(ctx, retry)
}

func (c *Client) waitForTracks(ctx context.Context) error {
	waitDone := make(chan struct{})
	go func() {
		c.trackWG.Wait()
		close(waitDone)
	}()

	select {
	case <-waitDone:
		return nil
	case <-contextDone(ctx):
		return contextCause(ctx)
	}
}

// waitForConsentDecisions waits — bounded by the Close context — for every
// SetConsent call admitted before Close stored the closed flag to finish its
// disk work and hand its transmission to the consent sender. Without this
// fence, Close could stop and drain the sender inside a decision's window
// between the in-memory flip and the handoff: the decision would enqueue
// into a channel nobody reads again (silently never transmitted), and a
// denial's spool purge or record write could be abandoned mid-flight,
// leaving a stale granted record for the next start to trust.
func (c *Client) waitForConsentDecisions(ctx context.Context) error {
	waitDone := make(chan struct{})
	go func() {
		c.consentDecisionsWG.Wait()
		close(waitDone)
	}()

	select {
	case <-waitDone:
		return nil
	case <-contextDone(ctx):
		return contextCause(ctx)
	}
}

// noteTerminalLoss remembers the first failure that cost accepted events for
// good while a repeating close runs, whichever attempt met it: one of its own
// flushes or one of the worker's in between.
func (c *Client) noteTerminalLoss(err error) {
	if c.closeRepeats.Load() {
		c.closeLoss.CompareAndSwap(nil, &err)
	}
}

// finalFlush is the flush a close ends with. With retry, a failure that another
// attempt can cure is followed by that attempt, paced like the worker's own: at
// the server's Retry-After, else on the backoff schedule, sooner when the
// deadline is near. A wait the deadline has no room for ends it, and so does the
// first failure when ctx has no deadline: an endpoint that stays down must not
// hold the caller forever.
func (c *Client) finalFlush(ctx context.Context, retry bool) error {
	for attempt := 1; ; attempt++ {
		err := c.Flush(ctx)
		if err == nil || !retry || isPermanentPublishError(err) ||
			errors.Is(err, ErrClosed) || errors.Is(err, errExperimentAgePending) {
			return err
		}
		wait, ok := c.finalFlushWait(ctx, err, attempt)
		if !ok {
			return err
		}
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return err
		}
	}
}

// finalFlushWait is how long finalFlush waits before it tries again after err,
// and whether ctx leaves room for that.
func (c *Client) finalFlushWait(ctx context.Context, err error, attempt int) (time.Duration, bool) {
	if ctx == nil || ctx.Err() != nil {
		return 0, false
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return 0, false
	}
	remaining := time.Until(deadline)
	var statusErr *HTTPStatusError
	var wait time.Duration
	if errors.As(err, &statusErr) && statusErr.retryAfterPresent {
		wait = statusErr.RetryAfter
	} else {
		wait = min(c.backoffDelay(attempt), remaining/2)
	}
	wait = max(wait, minRetryNowSpacing)
	return wait, wait < remaining
}

func (c *Client) finishClose(ctx context.Context, retry bool) error {
	c.closeMu.Lock()
	if c.closeInFlight {
		done := c.closeDone
		c.closeMu.Unlock()
		select {
		case <-done:
			c.closeMu.Lock()
			err, expired := c.closeErr, c.closeExpired
			c.closeMu.Unlock()
			if expired {
				// That deadline was the other caller's: wait for the
				// teardown within this caller's own context instead.
				return c.finishClose(ctx, retry)
			}
			// Re-fold LATE discards (idempotent): the close that cached this
			// verdict may have abandoned the worker on its own context
			// expiry, and the stop path can count discarded remnant events
			// AFTER the verdict was cached.
			return c.closeDiscardVerdict(err)
		case <-contextDone(ctx):
			return contextCause(ctx)
		}
	}
	if c.closeComplete {
		if !errors.Is(c.closeErr, ErrConsentPending) && !c.closeExpired {
			err := c.closeErr
			c.closeMu.Unlock()
			// Same late-discard re-fold as the waiter path above: a cached
			// verdict must never hide a loss counted after it was stored.
			return c.closeDiscardVerdict(err)
		}
		// A previous Close whose context expired while background work drained
		// is retried the same way: its verdict was the caller's deadline, not
		// the teardown's outcome.
		//
		// The previous Close left consent receipts pending (undeliverable
		// AND not durably on disk): completion was declined so the process
		// would not silently lose them, and Close stays RETRYABLE — this
		// call re-runs the consent drain (dispatching directly on this
		// goroutine) and the verdict replaces the stored one. A discarded
		// gated-flush remnant stays folded into the fresh verdict too: a
		// successful receipt drain must not retroactively report a clean
		// teardown over events that were already lost.
		c.closeInFlight = true
		done := make(chan struct{})
		c.closeDone = done
		c.closeMu.Unlock()
		err := c.finalizeConsentOutbox(ctx)
		// The worker, the experiments lane and the consent sender may still be
		// running after an earlier Close timed out. Wait for them within this
		// caller's context so the stop path can persist or account for its
		// remnant. Fold a timeout into the result; cached returns also fold
		// any later discard count.
		expired := false
		for _, laneDone := range []chan struct{}{c.workerDone, c.expLaneDone, c.consentSenderDone} {
			if laneDone == nil {
				continue
			}
			select {
			case <-laneDone:
				continue
			case <-contextDone(ctx):
				err, expired = errors.Join(err, contextCause(ctx)), true
			}
			break
		}
		err = c.closeDiscardVerdict(err)
		c.closeMu.Lock()
		c.closeErr = err
		c.closeExpired = expired
		c.closeInFlight = false
		close(done)
		c.closeMu.Unlock()
		return err
	}
	c.closeInFlight = true
	done := make(chan struct{})
	c.closeDone = done
	c.closeMu.Unlock()

	// Experiments last-chance housekeeping runs BEFORE the final flush so
	// owed durable syncs land and owed exposure facts enter the queue in
	// time to ride it (a treatment applied under a FULL queue gets its
	// fact the room the flush frees — see the second sweep below).
	if c.expLaneCancel != nil {
		c.expLaneCancel()
	}
	c.closeExperimentPreFlush(ctx)
	err := c.finalFlush(ctx, retry)
	expired := false
	// The flush freed queue room: owed exposure facts drain in a
	// sweep-then-flush LOOP until nothing is owed or a pass makes no
	// progress (see closeExperimentPostFlush) — a bounded queue can admit
	// as little as one fact per pass, and a single pass would silently
	// lose the rest. Best-effort by design and never silent: whatever
	// enters the queue is delivered or counted by the close path's
	// accounting. The durable record restores live assignments at the next
	// launch, where the host's next application records again.
	c.closeExperimentPostFlush(ctx)
	c.stopOnce.Do(func() {
		close(c.stop)
	})
	select {
	case <-c.workerDone:
	case <-contextDone(ctx):
		if err == nil {
			err, expired = contextCause(ctx), true
		}
	}
	// The experiments background lane exits on the same stop signal; wait
	// for it like workerDone so no lane-scheduled fetch or cache write
	// outlives Close. (Its in-flight fetches are additionally fenced by
	// trackWG, already waited out before finishClose, and the consumer is
	// torn down above — a straggling response discards itself.)
	if c.expLaneDone != nil {
		select {
		case <-c.expLaneDone:
		case <-contextDone(ctx):
			if err == nil {
				err, expired = contextCause(ctx), true
			}
		}
	}
	// The consent sender drains decisions still pending when c.stop closes.
	// Start it if it never ran — against a closed stop it drains and exits
	// immediately, so consentSenderDone closes either way — then wait for it
	// exactly like workerDone, so a decision recorded before Close is
	// transmitted before Close returns.
	c.startConsentSender()
	select {
	case <-c.consentSenderDone:
	case <-contextDone(ctx):
		if err == nil {
			err, expired = contextCause(ctx), true
		}
	}
	// Consent-floor drain (no-op with the floor off): ALWAYS runs, whatever
	// the event-plane outcome — deliver retained receipts, retry an owed
	// outbox write, and decline completion with ErrConsentPending when
	// undelivered receipts could not be made durable. Teardown must not
	// silently lose a consent decision's receipt, and an event-plane
	// failure (a terminal batch outcome, a context expiry, a gated flush)
	// must never mask the RETRYABLE pending state: the event outcome is
	// already settled — dropped, spooled as the close remnant, or reported —
	// while pending receipts still have a path to safety through repeated
	// Close, so the drain's verdict must stay observable. The verdicts are
	// FOLDED with errors.Join: callers see both, and errors.Is(err,
	// ErrConsentPending) keeps driving the retry branch above. The one
	// substitution: a GATED final flush's ErrConsentReceiptPending is
	// dropped in favor of the drain's verdict alone — the gate error is
	// transient bookkeeping about the same receipts the drain just settled,
	// not an event-plane outcome worth freezing.
	consentErr := c.finalizeConsentOutbox(ctx)
	if errors.Is(err, ErrConsentReceiptPending) || errors.Is(err, errExperimentAgePending) {
		err = consentErr
	} else {
		err = errors.Join(err, consentErr)
	}
	// A floor client whose close remnant was neither delivered nor made
	// durable — discarded outright (memory-only), refused by the spool's
	// write gate, or left in a mirror whose persist still failed — reports
	// the loss on every Close: see closeDiscardVerdict. In particular a
	// successful consent drain above must not turn a lost gated remnant
	// into a nil verdict.
	err = c.closeDiscardVerdict(err)

	c.closeMu.Lock()
	c.closeErr = err
	c.closeExpired = expired
	c.closeComplete = true
	c.closeInFlight = false
	close(done)
	c.closeMu.Unlock()

	return err
}

func (c *Client) Snapshot() Stats {
	return c.stats.snapshot()
}

// Source returns the configured event source (SourceClient, SourceServer, or
// SourceBackend), or "" on a nil client.
func (c *Client) Source() Source {
	if c == nil {
		return ""
	}
	return c.cfg.Source
}

func (c *Client) run() {
	defer close(c.workerDone)

	ticker := time.NewTicker(c.cfg.FlushInterval)
	defer ticker.Stop()

	batch := make([]Event, 0, c.cfg.BatchSize)
	seenConsentEpoch := c.consentEpoch.Load()
	// deferUntil is the retry-pacing deadline: after a retryable failure,
	// automatic publishes (batch-full and flush-interval ticks) hold off
	// until it passes. It is armed from the server's Retry-After hint when
	// the failure carried one, else from the client-side exponential-backoff
	// schedule (backoffDelay). Events keep accumulating in the batch and the
	// queue meanwhile — the bounded queue is the backpressure surface.
	// Explicit Flush (and therefore Close) attempts are NOT gated: they
	// carry caller intent, and a renewed failure simply re-arms the deadline.
	// It starts from the deadline the spool re-seeded from a persisted
	// retry_after_until_ms, when one was live (zero otherwise).
	deferUntil := c.initialDeferUntil
	c.workerPacingFromRestore = !deferUntil.IsZero()
	// backoffAttempt counts consecutive retryable publish failures so the
	// hint-less fallback schedule (backoffDelay) grows per failure; a
	// successful publish resets it.
	backoffAttempt := 0
	var seenSpoolWithdrawal uint64
	reconcileSpoolWithdrawal := func() {
		if c.spool == nil {
			return
		}
		epoch := c.spool.withdrawalEpoch.Load()
		if epoch == seenSpoolWithdrawal {
			return
		}
		seenSpoolWithdrawal = epoch
		// A terminal withdrawal can empty restored resend work while the
		// worker is idle. Retain pacing only while some retry work owns it;
		// otherwise fresh events must not inherit the withdrawn deadline.
		if (len(batch) == 0 || c.workerPacingFromRestore) && !c.spoolHasResendWork() {
			deferUntil = time.Time{}
			backoffAttempt = 0
			c.workerPacingFromRestore = false
		}
	}
	// deferTimer wakes the worker AT the backpressure deadline, so the held
	// batch retries when the server said it may — not at the next flush tick,
	// which can be much later when FlushInterval exceeds the Retry-After. It
	// is re-armed at the top of every iteration to match the current deadline.
	var deferTimer *time.Timer
	defer func() {
		if deferTimer != nil {
			deferTimer.Stop()
		}
	}()
	for {
		reconcileSpoolWithdrawal()
		c.publishExpPipelineLow(batch)
		hadBatch := len(batch) > 0
		batch = c.dropBatchOnConsentEpoch(batch, &seenConsentEpoch, &backoffAttempt)
		if hadBatch && len(batch) == 0 {
			// A consent denial discarded the batch the deferral was
			// protecting: clear the deadline too (the drop itself reset the
			// backoff progression), or a deny→re-grant round trip would hold
			// FRESH post-grant events behind a stale Retry-After (up to the
			// 24h clamp) with nothing left to retry.
			deferUntil = time.Time{}
		}
		if successes := c.publishSuccesses.Load(); successes != c.workerSeenSuccesses {
			// A publish succeeded since the worker's pacing state last
			// settled — typically a synchronous Track on a caller goroutine
			// while the worker waited out a deadline. The endpoint is
			// healthy again: stop waiting and restart the schedule. The
			// immediate retry below fires ONLY when the success cleared an
			// actual recovery state (an armed deadline or a failure streak
			// holding a retained batch) — during normal operation a Track
			// success must not flush healthy partial batches early and
			// defeat BatchSize/FlushInterval batching. Every retained-for-
			// retry batch has such state: a hint-less failure advances the
			// streak and a hinted one arms the deadline.
			c.workerSeenSuccesses = successes
			recovered := !deferUntil.IsZero() || backoffAttempt > 0
			deferUntil = time.Time{}
			backoffAttempt = 0
			if recovered && (len(batch) > 0 || c.spoolHasResendWork()) {
				// Retry the held batch NOW rather than at the next flush
				// tick, which can be minutes away on a long FlushInterval.
				// Requeued spooled chunks are pending retryable work too:
				// when they are ALL the recovery left behind (the held batch
				// is empty), the wake must still kick publishWorkerBatch —
				// its resend-first path — or spool-only work would idle until
				// the next tick or an explicit Flush.
				batch = c.publishWorkerBatch(batch, &seenConsentEpoch, &deferUntil, &backoffAttempt)
				continue
			}
		}
		queueEvents := c.queue.ch
		if len(batch) >= c.cfg.BatchSize {
			queueEvents = nil
		}
		if !deferUntil.IsZero() && c.deferRemaining(deferUntil) <= 0 {
			// The backpressure deadline elapsed while the worker was busy
			// with another case — e.g. the queue case won the select in
			// the same instant the timer fired, drained its tick, and the
			// held batch stayed below BatchSize. Retry NOW instead of
			// silently disarming and waiting for the next flush tick.
			// (publishWorkerBatch consumes the elapsed deadline.)
			if deferTimer != nil {
				stopAndDrainTimer(deferTimer)
			}
			batch = c.publishWorkerBatch(batch, &seenConsentEpoch, &deferUntil, &backoffAttempt)
			continue
		}
		if c.consentOutbox != nil && c.consentOutbox.deferralElapsed(c.clock.Now()) {
			// The consent plane's retry came due while the worker was busy
			// with another case. Dispatch NOW: the wake arithmetic below
			// cannot see an elapsed deadline (deferRemaining reports zero for
			// "passed" and for "none" alike), so without this the timer is
			// disarmed and the receipt waits for the flush tick — the exact
			// coupling retry pacing was separated from. Mirrors the events
			// plane's elapsed-deadline fast path above.
			//
			// The check does NOT consume the deadline; the dispatch does, once
			// it holds the claim. A pass refused the claim by a concurrent
			// caller-side dispatch has sent nothing, and must leave the
			// deadline standing for the wake that release triggers — which is
			// why THIS pass identifies itself as the worker's and the
			// caller-side ones do not.
			c.dispatchConsentReceiptsFrom(context.Background(), false, true)
		}
		var deferWake <-chan time.Time
		// The timer serves BOTH planes: it is armed at the earliest live
		// pacing deadline of either, so a consent receipt's own retry
		// schedule cannot be stretched to the flush interval by an events
		// plane that has nothing pending. See nextPacingWake.
		if wake := c.nextPacingWake(deferUntil); wake > 0 {
			if deferTimer == nil {
				deferTimer = time.NewTimer(wake)
			} else {
				stopAndDrainTimer(deferTimer)
				deferTimer.Reset(wake)
			}
			deferWake = deferTimer.C
		} else if deferTimer != nil {
			stopAndDrainTimer(deferTimer)
		}
		select {
		case event := <-queueEvents:
			c.queue.admitWaiting()
			// Withdrawal may have completed while select was waiting. Check
			// before admitting a fresh event, which would look like held work.
			reconcileSpoolWithdrawal()
			batch = c.admitReceivedEvent(batch, event, &seenConsentEpoch, &backoffAttempt)
			if len(batch) >= c.cfg.BatchSize && !c.publishDeferred(deferUntil) {
				batch = c.publishWorkerBatch(batch, &seenConsentEpoch, &deferUntil, &backoffAttempt)
			}
		case <-ticker.C:
			// Flush-cadence spool upkeep runs even while publishes are
			// deferred: an owed wipe and a failed record rewrite are disk
			// work, not endpoint traffic.
			c.spoolMaintain()
			if c.publishDeferred(deferUntil) {
				// The CONSENT plane is independent of the events plane's
				// pacing: retained receipts still dispatch while event
				// publishes wait out their deferral.
				c.dispatchConsentReceipts(context.Background(), false)
				continue
			}
			batch = c.publishWorkerBatch(batch, &seenConsentEpoch, &deferUntil, &backoffAttempt)
		case <-deferWake:
			// This wake may belong to EITHER plane, so both get their turn.
			// The consent dispatch is a no-op when that plane is still parked
			// or has nothing owed, and it must run before the events check
			// below returns: a receipt whose retry came due while the events
			// plane was healthy has no other wake source but the flush tick.
			c.dispatchConsentReceipts(context.Background(), false)
			if c.publishDeferred(deferUntil) {
				// The events deadline has not passed yet.
				continue
			}
			if deferUntil.IsZero() && !(c.spool != nil && c.spool.hasResendWork()) {
				// This wake was the consent plane's alone. Publishing here
				// would flush a partial batch early and defeat the BatchSize
				// / FlushInterval batching this whole loop exists to do.
				//
				// Startup spool recovery is the exception, and the reason
				// this is not simply `deferUntil.IsZero()`: undelivered
				// entries reloaded with no deadline of their own arm a wake
				// through nextPacingWake, and returning here would swallow it
				// — the work would sit until the flush tick, which is exactly
				// what that wake exists to avoid. Bounded: hasResendWork goes
				// false once the queue drains, and a failing resend arms a
				// real deadline that publishDeferred then gates.
				continue
			}
			// The backpressure deadline passed: retry the held batch now
			// rather than waiting out the remainder of the flush interval.
			batch = c.publishWorkerBatch(batch, &seenConsentEpoch, &deferUntil, &backoffAttempt)
		case <-c.pacingWake:
			// A publish succeeded elsewhere (typically a synchronous Track)
			// while the worker was parked: loop back so the pacing check at
			// the top clears any stale deferral and retries the held batch.
			continue
		case <-c.consentWake:
			// A consent decision was recorded under the floor: dispatch its
			// receipt promptly — and, with the gate possibly released, give
			// the batch leg its chance — instead of waiting for the flush
			// tick. An armed events-plane deferral is respected: only the
			// consent plane dispatches then.
			if c.publishDeferred(deferUntil) {
				c.dispatchConsentReceipts(context.Background(), false)
				continue
			}
			batch = c.publishWorkerBatch(batch, &seenConsentEpoch, &deferUntil, &backoffAttempt)
		case request := <-c.flushRequests:
			var err error
			batch, err = c.flushAvailable(request.ctx, batch, &seenConsentEpoch, &backoffAttempt)
			// Before the reply: what the flush delivered or dropped is off the
			// low-water mark by the time the caller can observe the flush.
			c.publishExpPipelineLow(batch)
			// Caller abandonment produces ZERO pacing side-effects — the
			// empty-batch clear included: a canceled spool-only flush comes
			// back with an empty batch while the requeued chunk is exactly
			// the work the armed deadline still protects, and clearing it
			// would retry that chunk at the next tick inside the server's
			// window.
			if !callerAbandonedFlush(request.ctx, err) {
				if len(batch) == 0 {
					// The batch the deferral was protecting is gone —
					// delivered, dropped as permanent, or discarded by a
					// consent denial. A stale deadline must not gate later
					// queued events (it could hold them up to the 24h clamp);
					// a fresh failure below re-arms it when it carries its
					// own hint.
					deferUntil = time.Time{}
				}
				c.applyRetryPacing(err, &deferUntil, &backoffAttempt)
			}
			request.reply <- err
		case <-c.stop:
			// Close already flushed; whatever is still undelivered — the
			// retained batch and any queue remainder a failing endpoint left
			// behind — is the spool's remnant (grant-gated; no-op without a
			// spool). A memory-only FLOOR client instead accounts the
			// discarded remnant so Close can report the loss.
			remnantRefused, remnantMirrored, remnantCapacityDropped, remnantExpired, remnantPoisoned := c.spoolCloseRemnant(batch)
			c.recordDiscardedCloseRemnant(batch)
			// Final settle: a record write that failed earlier (dirty mirror)
			// gets one last retry before the worker exits, whatever shape the
			// remnant took — empty, refused, or unserializable, the remnant
			// append alone cannot be relied on to reach the disk retry, and
			// exiting with a recovered-but-unwritten spool would lose events
			// that a flush-cadence tick tomorrow would have saved.
			closeCapacityDropped := remnantCapacityDropped + c.spoolMaintain()
			// AFTER the final settle (a recovered write reads as safe): a
			// FLOOR client's remnant that is still neither delivered nor
			// durable is a reportable discard, exactly like the memory-only
			// case above — Close must not read as clean over it. Capacity
			// evictions the CLOSE phase settled count in too (an eviction
			// landing at exit is a permanent loss with no later resend;
			// still-deferred evictions stayed on disk and reload), as do the
			// remnant's retry-age expiries and its poisoned (unserializable)
			// members — every one an event the teardown lost.
			c.recordUnspooledCloseRemnant(remnantRefused, remnantMirrored, closeCapacityDropped, remnantExpired, remnantPoisoned)
			return
		}
	}
}

// deferRemaining is the time left until the backpressure deadline, or zero
// when no deferral is active.
// nextPacingWake is the shortest live pacing deadline across the two planes,
// or zero when neither is parked.
//
// Both planes back off on their own schedules, but only ONE timer wakes the
// worker, so it has to be armed at whichever comes first. Arming it from the
// events deadline alone was the defect: a consent receipt deferred one second
// while the events plane was healthy had no wake source at all except the
// flush ticker, so its retry silently inherited the batching cadence — one
// second when that was the default, fifteen now. The consent plane's own
// backoff never asked for fifteen.
func (c *Client) nextPacingWake(eventsDeferUntil time.Time) time.Duration {
	// An ARMED deadline that has already elapsed reports "due now", not "no
	// deadline". deferRemaining collapses the two to zero, and the loop's
	// elapsed fast paths run BEFORE this computation — so a deadline that
	// expires in between (a preemption is enough) leaves this returning no
	// wake at all, the timer disarmed, and an otherwise idle client waiting
	// out the 15-second flush tick. The window is small and the cost is a
	// whole flush interval, on both planes.
	//
	// Floored to a positive duration so the shared timer actually fires. The
	// pass it wakes runs the fast paths again, which is what consumes the
	// deadline — so this cannot repeat.
	wake := c.deferRemaining(eventsDeferUntil)
	if wake <= 0 && !eventsDeferUntil.IsZero() {
		wake = time.Millisecond
	}
	if c.consentOutbox != nil {
		now := c.clock.Now()
		remaining := c.consentOutbox.deferRemaining(now)
		if remaining <= 0 && c.consentOutbox.hasDeferral() {
			remaining = time.Millisecond
		}
		if remaining > 0 && (wake <= 0 || remaining < wake) {
			wake = remaining
		}
	}
	// Undelivered spool work with NO deadline of its own is due on the RETRY
	// clock, not the batching one. initSpool reloads it before the worker
	// starts, and when its persisted deadline is zero or already past nothing
	// arms the timer — so a restarted process with no enqueue and no explicit
	// Flush would leave durable retries sitting until the first flush tick,
	// which raising the flush default just stretched from one second to
	// fifteen. That is outstanding recovery work, not a partial idle batch.
	//
	// Arming a wake rather than publishing inline is deliberate: a startup
	// Flush racing this would otherwise be doubled into two attempts at a
	// failing endpoint. By the time this wake fires, either the work is gone
	// or a real deadline is armed and publishDeferred gates it. The clause
	// self-clears — hasResendWork goes false once the queue drains — so it
	// cannot keep the worker awake past recovery.
	//
	// The deadline is ABSOLUTE, remembered across iterations. Re-deriving a
	// fresh one-second duration on every pass would let unrelated wakes —
	// enqueues arriving faster than once a second — reset the timer each time
	// and postpone the recovery indefinitely, which is the coupling this
	// clause exists to break rather than a smaller version of it. Recomputing
	// the REMAINING time instead means other activity can only shorten it.
	//
	// NOT armed while the events plane is deferred, and that guard is load-
	// bearing rather than an optimisation. A restart with spool entries AND a
	// still-future persisted retry_after_until_ms has both conditions at once:
	// this clause armed a one-second deadline, the wake it produced hit the
	// deferWake case, publishDeferred refused the publish, and so nothing
	// cleared the deadline — only publishWorkerBatch does. Expired-reports-
	// due-now then floored it to a millisecond, on every pass, for as long as
	// the persisted deferral had left to run (up to the 24-hour clamp). A
	// millisecond spin, in a client SDK, on a path taken by any process
	// restarting under server backpressure.
	//
	// The events deferral is a strictly better wake source for that work
	// anyway: when it expires the deferWake case publishes, which is the
	// resend. Nothing is lost by standing down.
	if c.spool != nil && c.spool.hasResendWork() && !c.publishDeferred(eventsDeferUntil) &&
		!c.consentGatedResendParked() {
		now := c.clock.Now()
		if c.startupResendWakeAt.IsZero() {
			c.startupResendWakeAt = now.Add(publishBackoffBase)
		}

		// An EXPIRED deadline is not rolled here, and that is the point. This
		// function computes a wake; only publishWorkerBatch attempts the
		// resend, and only it clears the deadline. Rolling on expiry meant an
		// unrelated case that merely SPANNED the deadline — a consent HTTP
		// dispatch, slow spool maintenance — pushed the recovery out by a
		// fresh second without anything having tried it, and repeated cases
		// could do that indefinitely to a deadline described as absolute.
		//
		// Expired therefore reports "due now", floored to a positive duration
		// so the shared timer actually fires rather than being disarmed. The
		// pass it wakes clears the deadline, and the next one arms a full
		// window — or the work is gone and the branch below clears it.
		remaining := c.startupResendWakeAt.Sub(now)
		if remaining <= 0 {
			remaining = time.Millisecond
		}
		if wake <= 0 || remaining < wake {
			wake = remaining
		}
	} else {
		c.startupResendWakeAt = time.Time{}
	}
	return wake
}

// consentGatedResendParked reports whether startup-loaded spool work is held
// behind an analytics-grant receipt whose OWN retry is parked.
//
// The events deferral is not the only thing that can gate that work, and the
// startup clause spins the same way behind either: the wake it arms reaches
// publishWorkerBatch, which clears the deadline and returns at the still-armed
// grant gate without attempting the spool, so the next pass arms another one
// — once a second for the whole consent deferral, up to the 24-hour clamp.
//
// Parked is the operative word. A grant gate with no deferral behind it
// dispatches at the next point and the startup wake is the right nudge; a
// PARKED one already has an authoritative wake source, because
// nextPacingWake takes the consent plane's own remaining time as one of its
// terms.
func (c *Client) consentGatedResendParked() bool {
	if c.consentOutbox == nil || !c.consentOutbox.deferralActive(c.clock.Now()) {
		return false
	}
	return c.grantReceiptGateArmed(nil)
}

func (c *Client) deferRemaining(deferUntil time.Time) time.Duration {
	if deferUntil.IsZero() {
		return 0
	}
	remaining := deferUntil.Sub(c.clock.Now())
	if remaining < 0 {
		return 0
	}
	return remaining
}

// stopAndDrainTimer stops a timer and drains an already-delivered tick so a
// later Reset never wakes on a stale expiry.
func stopAndDrainTimer(timer *time.Timer) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}

// publishDeferred reports whether the server-backpressure deadline is still
// in the future, i.e. automatic publishes should hold off.
func (c *Client) publishDeferred(deferUntil time.Time) bool {
	return !deferUntil.IsZero() && c.clock.Now().Before(deferUntil)
}

// applyRetryPacing re-arms or clears the worker's retry-pacing deadline from
// a publish outcome. A retryable failure that carried a Retry-After hint sets
// the deadline to now + hint — the server's LATEST word wins, so an explicit
// "Retry-After: 0" ("retry now") replaces an earlier longer deadline and the
// worker retries immediately via the elapsed-deadline path. A retryable
// failure WITHOUT a usable hint falls back to the client-side backoff
// schedule: it advances the consecutive-failure count and re-arms the
// deadline from backoffDelay — clearing it on the first failure, whose
// schedule slot is "retry at the flush cadence" (the latest failure's word
// wins here too, so a stale longer hint from a previous attempt cannot park
// the batch) — so a sustained outage is retried with exponentially growing,
// jittered spacing instead of at a fixed cadence in lockstep across the
// fleet. A fully successful outcome clears the deadline and resets the
// backoff. A permanent failure never arms a deferral; when it is an HTTP
// response (the endpoint answered — the outage, if any, is over) it also
// resets the backoff streak, while client-side permanent errors (encode,
// consent) say nothing about the endpoint and leave pacing untouched.
func (c *Client) applyRetryPacing(err error, deferUntil *time.Time, backoffAttempt *int) {
	// This outcome is the worker's newest knowledge: consume every success
	// recorded up to now, so only a success that lands strictly AFTER this
	// settles can later clear the pacing armed below (see the run() loop's
	// publishSuccesses check).
	c.workerSeenSuccesses = c.publishSuccesses.Load()
	if err == nil {
		*deferUntil = time.Time{}
		*backoffAttempt = 0
		c.workerPacingFromRestore = false
		return
	}
	if errors.Is(err, ErrConsentReceiptPending) || errors.Is(err, errExperimentAgePending) {
		// Privacy gating is not an event-publish outcome: the batch leg was
		// HELD, never attempted, so nothing was learned about the ingest
		// endpoint. Event pacing stays untouched: receipts have their own
		// deferral and age waits for the host decision. Feeding either into
		// event backoff would hold unrelated events after the gate opens.
		return
	}
	var statusErr *HTTPStatusError
	if errors.As(err, &statusErr) && statusErr.Retryable() && statusErr.retryAfterPresent {
		retryAfter := statusErr.RetryAfter
		if retryAfter < minRetryNowSpacing {
			// "Retry now" still gets a tiny spacing floor so a server that
			// keeps answering an explicit zero cannot induce a hot retry
			// loop; 100ms is immediate in product terms.
			retryAfter = minRetryNowSpacing
		}
		*deferUntil = c.clock.Now().Add(retryAfter)
		c.workerPacingFromRestore = false
		return
	}
	if errors.Is(err, ErrConsentDenied) {
		// A denial discarded the batch mid-publish: the failure streak
		// belonged to that batch and goes with it, so fresh post-re-grant
		// events never start deep in the backoff schedule (mirrors every
		// other denial-discard site).
		*backoffAttempt = 0
		return
	}
	if isPermanentPublishError(err) {
		if statusErr != nil {
			*backoffAttempt = 0
		}
		return
	}
	*backoffAttempt++
	c.workerPacingFromRestore = false
	if delay := c.backoffDelay(*backoffAttempt); delay > 0 {
		*deferUntil = c.clock.Now().Add(delay)
	} else {
		*deferUntil = time.Time{}
	}
}

// callerAbandonedFlush reports whether a failed explicit Flush was cut short
// by its own caller's context (cancellation or deadline) rather than by the
// ingest endpoint. Only a failure that IS the caller context's OWN error
// state counts (errors.Is against ctx.Err()): a real endpoint outcome — an
// HTTP status error, a connection refusal, or even a transport timeout
// (DeadlineExceeded) under a merely CANCELED caller context — is still
// endpoint feedback and must pace. Caller abandonment is not a backpressure
// signal, so it must neither advance nor re-arm retry pacing — and it must
// not reset it either, since nothing was learned about the endpoint.
func callerAbandonedFlush(ctx context.Context, err error) bool {
	if err == nil || ctx == nil {
		return false
	}
	ctxErr := ctx.Err()
	return ctxErr != nil && errors.Is(err, ctxErr)
}

// minRetryNowSpacing floors an explicit "Retry-After: 0" so honoring the
// server's retry-now hint can never degenerate into a hot loop.
const minRetryNowSpacing = 100 * time.Millisecond

// Client-side fallback pacing for retryable publish failures that carry no
// Retry-After hint (server unreachable, or a 5xx without the header):
// exponential backoff with full jitter, mirroring the shardpilot-defold
// reference semantics. Every failure — the FIRST included — defers by a
// random duration in [base, ceiling], with the ceiling doubling per
// consecutive failure up to the cap and the jitter de-synchronizing clients
// so a recovering server does not face the whole fleet at once.
//
// The first failure used to defer by NOTHING, which read as "retry promptly"
// only because the flush interval was one second. It was never prompt on its
// own — it was the flush tick wearing a retry's clothes, and raising the idle
// flush default to 15s turned the same code path into a 15-second stall with
// the queue stopped at BatchSize. Retry pacing owns its own clock now, so the
// batching cadence can move without dragging the retry cadence with it.
const (
	publishBackoffBase = time.Second
	publishBackoffCap  = 60 * time.Second
)

// backoffCeiling is the deterministic upper bound of the jitter window for
// the given consecutive-failure attempt: base·2^(attempt−2), clamped to the
// cap (the exponent is clamped too, so an arbitrarily long outage cannot
// overflow the shift).
//
// The FIRST failure shares the second's window rather than having none. Its
// old zero meant "no deferral", which handed the retry to the flush tick —
// fine at a one-second interval and a fifteen-second stall at the current
// default. Giving it exactly `base` reproduces the timing the old default
// actually delivered (~1s) while making it independent of FlushInterval,
// which is the entire point: an operator lengthening the idle flush interval
// is asking for fewer requests when nothing is happening, not for a slower
// recovery when something is wrong.
func backoffCeiling(attempt int) time.Duration {
	if attempt < 1 {
		return 0
	}
	exp := attempt - 2
	if exp < 0 {
		exp = 0
	}
	if exp > 16 {
		exp = 16
	}
	ceiling := publishBackoffBase << exp
	if ceiling > publishBackoffCap {
		ceiling = publishBackoffCap
	}
	return ceiling
}

// backoffDelay is the deferral for the given consecutive-failure attempt:
// zero for the first failure (retry at the next flush cadence without an
// extra wait), then full jitter in [base, ceiling] — never below the base,
// so a dead endpoint is always given breathing room before the next probe.
func (c *Client) backoffDelay(attempt int) time.Duration {
	ceiling := backoffCeiling(attempt)
	if ceiling <= 0 {
		return 0
	}
	return publishBackoffBase + time.Duration(c.jitterValue()*float64(ceiling-publishBackoffBase))
}

// jitterValue returns a uniform value in [0, 1) from the client's jitter
// source, falling back to the shared math/rand source when none was injected
// (bare Clients constructed by tests).
func (c *Client) jitterValue() float64 {
	if c.jitter != nil {
		return c.jitter()
	}
	return rand.Float64()
}

// discardConsentEvents is the accounting boundary for actual consent
// discards, including exits reached after blocking receipt, spool or publish
// work. The delivery receipt prevents another owner from counting a point twice.
func (c *Client) discardConsentEvents(batch []Event, drainQueue bool) {
	for _, event := range batch {
		c.countPointEventConsentDrop(event)
	}
	dropped := len(batch)
	if drainQueue {
		dropped += c.queue.drainAllVisit(c.countPointEventConsentDrop)
	}
	if dropped > 0 {
		c.stats.dropped.Add(uint64(dropped))
	}
}

// dropBatchOnConsentEpoch discards the worker-held batch when a consent
// denial happened since the worker last looked. Events cleared here count
// as Dropped; events drained from the shared queue are counted by
// SetConsent itself, so each event is counted exactly once. The discarded
// batch takes its backoff streak with it — fresh post-re-grant events must
// never start deep in a schedule that belonged to condemned data.
func (c *Client) dropBatchOnConsentEpoch(batch []Event, seenEpoch *uint64, backoffAttempt *int) []Event {
	// The sentinel-purge filter shares this gate: it runs at exactly the
	// dispatch points the consent drop does, before any send.
	batch = c.dropWithdrawnExperimentFacts(batch, backoffAttempt)
	epoch := c.consentEpoch.Load()
	if epoch == *seenEpoch {
		return batch
	}
	*seenEpoch = epoch
	if len(batch) > 0 {
		c.discardConsentEvents(batch, false)
		batch = batch[:0]
		*backoffAttempt = 0
		// The retained wire bytes described the discarded batch.
		c.retainedRequest = batchRequest{}
	}
	return batch
}

// admitReceivedEvent joins one queue-received event to the worker-held
// batch. The consent-epoch boundary settles FIRST: a denial that landed
// while the worker was parked in its select condemned the HELD events
// only, and after a deny → quick-re-grant round trip the re-grant's fresh
// events arrive while the worker still holds that stale batch — appended
// blindly they would be discarded WITH it at the next epoch observation,
// silently losing events accepted after consent was granted again. The
// epoch partitions batches: a batch never spans consent epochs, so the
// epoch drop only ever discards pre-denial events. The received event then
// joins only when its intake stamp belongs to the settled epoch — a
// pre-denial event this receive stole from the denial's concurrent queue
// drain (both consume the same channel) is dropped here, counted exactly
// once (it escaped the drain's own count), never revived into a later
// granted period.
func (c *Client) admitReceivedEvent(batch []Event, event Event, seenEpoch *uint64, backoffAttempt *int) []Event {
	if event.expFactSeq > c.workerLastFactSeq {
		c.workerLastFactSeq = event.expFactSeq
	}
	batch = c.dropBatchOnConsentEpoch(batch, seenEpoch, backoffAttempt)
	if event.intakeConsentEpoch < *seenEpoch {
		c.countPointEventConsentDrop(event)
		c.stats.dropped.Add(1)
		return batch
	}
	if c.isWithdrawnExperimentFactEvent(event) {
		// The sentinel-purge twin of the intake-epoch check above: the
		// purge epoch bumps under e.mu with the sentinel's decisive state
		// change — BEFORE the purge's queue drain — so a dispatch point can
		// observe the moved epoch (filtering its held batch and advancing
		// its seen mark) while withdrawn old-stamp facts still sit in the
		// queue, and this receive can steal one from the drain. Admitted
		// blindly it would ride under a matching seen epoch, unfiltered,
		// carrying a withdrawn subject-fact key onto the wire. Dropped
		// here, counted exactly once (it escaped the purge's own count).
		c.stats.dropped.Add(1)
		return batch
	}
	if c.isKeyWithdrawnExperimentFactEvent(event) {
		// The age-refusal twin of the check above: a fact of the refused
		// experiment and subject built before the refusal is withdrawn from
		// the queue here, at the consumer, counted once.
		c.stats.dropped.Add(1)
		return batch
	}
	return c.joinBatch(batch, event)
}

// joinBatch adds an event to a batch, which never holds one ID twice: the
// ingest service refuses such a request whole, with every other event in it.
//
// An ID names one event. A host that repeats it, as the retry of a purchase
// does, means the event it handed over before, so the repeat gets the answer the
// service gives for one it already took: the call was accepted, nothing more is
// sent, and Stats.Duplicates counts it. The held copy keeps its bytes, which an
// earlier attempt may have delivered, and takes over the delivery window of the
// repeat, so that an accepted repeat is worth as much as a call of its own.
//
// A held copy without a JSON form does not count: the build drops it, and the
// repeat is sent.
func (c *Client) joinBatch(batch []Event, event Event) []Event {
	for i := range batch {
		held := &batch[i]
		if held.ID != event.ID || held.encoded == nil {
			continue
		}
		held.delivery = event.delivery
		// The bytes of an earlier attempt carry the window too.
		for j := range c.retainedRequest.Events {
			if retained := &c.retainedRequest.Events[j]; retained.EventID == event.ID {
				retained.delivery = event.delivery
			}
		}
		c.stats.duplicates.Add(1)
		return batch
	}
	return append(batch, event)
}

// publishExpPipelineLow publishes the worker's low-water mark
// (Client.expPipelineLow): the lowest pipeline sequence of an experiment
// fact the worker's batch holds, else one past the highest it has received
// or the queue discarded directly. The held-batch minimum still protects an
// earlier member while a concurrent drain retires later queued facts. Worker
// goroutine only; a no-op without the experiments consumer.
func (c *Client) publishExpPipelineLow(batch []Event) {
	if c.exp == nil {
		return
	}
	low := max(c.workerLastFactSeq, c.queue.drainedFactSeq.Load()) + 1
	for i := range batch {
		if seq := batch[i].expFactSeq; seq != 0 && seq < low {
			low = seq
		}
	}
	// A delivered or discarded fact may release retained history.
	if c.expPipelineLow.Swap(low) != low && low > 1 {
		c.exp.signalWork()
	}
}

// drainQueueAdmitted is admitReceivedEvent's bulk form for the flush path.
// Each drained event re-settles the epoch boundary exactly like the
// per-event receive path: a deny → re-grant landing MID-drain enqueues
// post-grant events whose intake stamp is NEWER than the settled epoch —
// appended blindly they would join the pre-denial held batch and be
// discarded WITH it at the next epoch observation, silently losing events
// accepted after consent was granted again. The per-event re-settle drops
// the stale held batch FIRST, so a newer-stamped event never joins an
// older-epoch batch, and stale-stamped strays still drop, counted.
func (c *Client) drainQueueAdmitted(batch []Event, seenEpoch *uint64, backoffAttempt *int) []Event {
	batch = c.dropBatchOnConsentEpoch(batch, seenEpoch, backoffAttempt)
	for len(batch) < c.cfg.BatchSize {
		event, ok := c.queue.receive()
		if !ok {
			return batch
		}
		if c.drainReceiveSeam != nil {
			c.drainReceiveSeam(event)
		}
		batch = c.admitReceivedEvent(batch, event, seenEpoch, backoffAttempt)
	}
	return batch
}

func (c *Client) flushAvailable(ctx context.Context, batch []Event, seenConsentEpoch *uint64, backoffAttempt *int) (remaining []Event, failure error) {
	var held []Event
	defer func() {
		remaining = c.rejoinAgeHeld(remaining, held)
		if len(held) > 0 && failure == nil {
			failure = errExperimentAgePending
		}
	}()
	var firstErr error
	for {
		batch = c.dropBatchOnConsentEpoch(batch, seenConsentEpoch, backoffAttempt)
		batch = c.separateAgeHeld(batch, &held)
		// Consent-floor receipts dispatch first (a dispatch point of the
		// flush) — BEFORE the denied early-return below, because receipt
		// delivery is permitted (required) while consent is denied: a
		// parked grant-then-deny trail must still drain through an explicit
		// Flush in a denied session, even though the EVENT legs refuse. The
		// drain JOINS behind a concurrent pass (Track's synchronous
		// dispatch, Close's drain) instead of skipping: Flush promised its
		// caller the receipt work ran.
		handedReceipts, receiptsDrained := c.dispatchConsentReceipts(ctx, true)
		if !receiptsDrained && c.consentOutbox.pending() {
			// The caller's context ended before the drain could run (or
			// finish): receipts remain that this flush never drained, and a
			// nil return — the denied path below returns success — would
			// silently misreport them as handled. The caller's own bound is
			// the honest verdict; the retained trail re-dispatches at every
			// later dispatch point and Close's backstop still applies.
			return batch, contextCause(ctx)
		}
		if c.consentDenied() {
			c.discardConsentEvents(batch, true)
			// A denial-drained flush discards the pipeline the streak was
			// tracking along with it — including the retained wire bytes,
			// which described the discarded batch: kept, they could resend a
			// dropped event's stale encoding under a reused event_id after a
			// later grant.
			*backoffAttempt = 0
			c.retainedRequest = batchRequest{}
			return batch[:0], firstErr
		}
		// A still-undispatched analytics-grant receipt holds the event
		// legs: the flush reports ErrConsentReceiptPending instead of
		// letting queued events overtake the grant on the wire. An empty
		// pipeline is never gated.
		if c.grantReceiptGateArmed(handedReceipts) && (len(batch) > 0 || c.spoolHasResendWork() || len(c.queue.ch) > 0) {
			return batch, ErrConsentReceiptPending
		}
		// Spooled chunks flush before the fresh batch (they are the oldest
		// undelivered work), through the same error semantics: a denial or a
		// retriable failure ends the flush, a terminal chunk failure is
		// swallowed into firstErr and the flush keeps draining.
		if err := c.flushSpooledChunks(ctx, backoffAttempt); err != nil {
			if errors.Is(err, ErrConsentDenied) {
				c.discardConsentEvents(batch, true)
				*backoffAttempt = 0
				// The retained wire bytes described the discarded batch.
				c.retainedRequest = batchRequest{}
				return batch[:0], firstErr
			}
			if !isPermanentPublishError(err) && !errors.Is(err, errExperimentAgePending) {
				return batch, err
			}
			if firstErr == nil {
				firstErr = err
			}
		}
		if len(batch) > 0 {
			// Last purge re-check at the ACTUAL transport handoff: the
			// receipt dispatch and spool resends above can block while a
			// real-subjects sentinel lands, and the batch filtered at the
			// loop top must not carry a since-withdrawn fact onto the wire.
			batch = c.dropWithdrawnExperimentFacts(batch, backoffAttempt)
		}
		if len(batch) > 0 {
			// Build THROUGH the retained request: a batch a previous attempt
			// already marshaled resends its retained bytes verbatim, so the
			// in-process retry matches what that failure spooled. A member
			// that no longer serializes is dropped ALONE — settled, counted,
			// and folded into the flush's first-error the way a terminal
			// chunk failure is — and its batchmates publish on.
			request, kept, poisoned := c.buildBatchIsolating(batch, c.retainedRequest)
			if len(poisoned) > 0 {
				c.settlePoisonedEvents(poisoned)
				if firstErr == nil {
					firstErr = poisoned[0].err
				}
				batch = kept
			}
			if c.builtBatchHandoffSeam != nil {
				c.builtBatchHandoffSeam(batch)
			}
			if len(batch) > 0 {
				// The loop-top and pre-build checks and the build do not run
				// atomically: a sentinel landing between them left
				// pre-sentinel facts inside the just-built request under a
				// post-sentinel stamp — re-verify the BUILT pair immediately
				// before the transport/spool handoff (the same window the
				// dispatch path closes).
				request, batch = c.dropWithdrawnBuiltBatch(request, batch, backoffAttempt)
				request, batch = c.expireBuiltBatch(request, batch)
			}
			if len(batch) == 0 {
				// Every member poisoned or withdrawn: nothing is left to
				// publish or retain. The queue drain below still runs — later
				// enqueued events are unaffected by the condemned batch.
				c.retainedRequest = batchRequest{}
			} else if result, err := c.publishRequestResult(ctx, request, len(batch)); err != nil {
				if errors.Is(err, ErrConsentDenied) {
					// A denial landed between this iteration's consent check
					// and the publish: drop and drain exactly like the
					// denied path above, keeping Flush's nil result. The
					// streak goes with the discarded batch.
					c.discardConsentEvents(batch, true)
					*backoffAttempt = 0
					c.retainedRequest = batchRequest{}
					return batch[:0], firstErr
				}
				if !isPermanentPublishError(err) {
					// Retained for the in-process retry AND spooled
					// (grant-only) so a restart resends identical bytes. A
					// caller-abandoned attempt still spools (crash
					// insurance) but leaves the persisted deadline alone.
					c.retainedRequest = request
					c.spoolFailedBatch(request, err, callerAbandonedFlush(ctx, err))
					return batch, err
				}
				if firstErr == nil {
					firstErr = err
				}
				var statusErr *HTTPStatusError
				if errors.As(err, &statusErr) {
					// A swallowed permanent HTTP response is still a
					// RESPONSE: the endpoint answered, so the hint-less
					// streak ends here even though the flush keeps
					// draining — applyRetryPacing never sees this error
					// unless it is the flush's final word (same rationale
					// as its own permanent-HTTP reset).
					*backoffAttempt = 0
				}
				c.spoolSettleTerminal(request)
				c.stats.dropped.Add(uint64(len(batch)))
				c.noteTerminalLoss(err)
				batch = batch[:0]
				c.retainedRequest = batchRequest{}
			} else {
				// EVERY successful publish ends the failure streak — a flush
				// can deliver several batches and still return a later
				// batch's error, and that error must be paced as a FIRST
				// failure, not as a continuation of a streak a mid-flush
				// success already broke. Spool settled first, callback
				// second: an OnBatchResult callback may flip consent, and
				// the resulting purge must find the delivered events already
				// acked off disk — never dead-letter them as consent drops.
				c.spoolAckWithVerdicts(request, result)
				c.notifyBatchResult(result.toPublic())
				*backoffAttempt = 0
				batch = batch[:0]
				c.retainedRequest = batchRequest{}
			}
		}
		if len(held) >= c.cfg.BatchSize+c.cfg.BufferSize {
			return batch, errExperimentAgePending
		}
		batch = c.drainQueueAdmitted(batch, seenConsentEpoch, backoffAttempt)
		if len(c.queue.ch) == 0 {
			if len(batch) == 0 {
				return batch, firstErr
			}
			continue
		}
	}
}

func (c *Client) publishWorkerBatch(batch []Event, seenConsentEpoch *uint64, deferUntil *time.Time, backoffAttempt *int) (remaining []Event) {
	var held []Event
	defer func() { remaining = c.rejoinAgeHeld(remaining, held) }()
	// The startup-recovery deadline belongs to the pass that ATTEMPTS the
	// resend, which is this one. Clearing it here — rather than rolling it in
	// nextPacingWake when it happens to be expired — is what keeps unrelated
	// worker activity from postponing recovery: only a real attempt starts the
	// next window. A failed attempt arms an ordinary publish deferral, which
	// gates the next one on its own schedule.
	c.startupResendWakeAt = time.Time{}

	// Every automatic caller gates on the deadline having passed, so consume
	// it here: a follow-up failure re-arms it through applyRetryPacing (from
	// its own Retry-After hint, or the backoff schedule) instead of
	// re-firing immediately off the stale, already-elapsed deadline.
	*deferUntil = time.Time{}
	c.workerPacingFromRestore = false
	batch = c.dropBatchOnConsentEpoch(batch, seenConsentEpoch, backoffAttempt)
	// Consent-floor receipts dispatch FIRST — before every event leg, spool
	// resends included: receipts deliver under denied/unknown too, and the
	// pass's handoffs are what release the dispatch gate for this cycle
	// (no-op with the floor off).
	handedReceipts, _ := c.dispatchConsentReceipts(context.Background(), false)
	if c.grantReceiptGateArmed(handedReceipts) && (len(batch) > 0 || c.spoolHasResendWork() || len(c.queue.ch) > 0) {
		// An analytics-grant receipt is retained undispatched (parked in a
		// backoff/Retry-After window, or queued behind another receipt):
		// events sent now would overtake it on the wire and be terminally
		// suppressed on a strict-consent workspace. Hold the event legs;
		// an empty pipeline is never gated, so a retained receipt alone can
		// never wedge teardown.
		return batch
	}
	// Spooled chunks (a previous process's undelivered events) resend before
	// the fresh batch; a retriable chunk failure arms the pacing deadline
	// and the fresh batch waits behind the same gate.
	if !c.resendSpooledChunks(deferUntil, backoffAttempt) {
		return batch
	}
	if len(batch) == 0 {
		return batch
	}
	if c.consentDenied() {
		c.discardConsentEvents(batch, false)
		// Denial-discard: the streak belonged to the dropped batch.
		*backoffAttempt = 0
		c.retainedRequest = batchRequest{}
		return batch[:0]
	}
	// Last purge re-check at the ACTUAL transport handoff: the receipt
	// dispatch and spool resends above can block while a real-subjects
	// sentinel lands, and the batch filtered at the loop top must not
	// carry a since-withdrawn fact onto the wire.
	batch = c.dropWithdrawnExperimentFacts(batch, backoffAttempt)
	batch = c.separateAgeHeld(batch, &held)
	if len(batch) == 0 {
		return batch
	}
	// Unbounded here: the transport bounds each HTTP attempt, so the
	// gzip-refusal fallback gets its own budget.
	ctx := context.Background()
	// Build THROUGH the retained request (see buildBatchIsolating): the prefix
	// a previous failed attempt already marshaled resends its exact bytes. A
	// member that no longer serializes is dropped alone — settled and counted
	// — and its batchmates publish on.
	request, kept, poisoned := c.buildBatchIsolating(batch, c.retainedRequest)
	if len(poisoned) > 0 {
		c.settlePoisonedEvents(poisoned)
		batch = kept
		if len(batch) == 0 {
			// Every member poisoned: nothing is left to publish or retain,
			// and nothing was learned about the endpoint, so retry pacing
			// stays untouched (the same posture applyRetryPacing takes for
			// client-side permanent errors).
			c.retainedRequest = batchRequest{}
			return batch[:0]
		}
	}
	if c.builtBatchHandoffSeam != nil {
		c.builtBatchHandoffSeam(batch)
	}
	// The dispatch-point check above and the build do not run atomically: a
	// sentinel landing between them left pre-sentinel facts inside the
	// just-built request under a post-sentinel stamp — re-verify the BUILT
	// pair immediately before the transport/spool handoff.
	request, batch = c.dropWithdrawnBuiltBatch(request, batch, backoffAttempt)
	request, batch = c.expireBuiltBatch(request, batch)
	if len(batch) == 0 {
		// The whole built batch was withdrawn; the retained wire bytes
		// described it.
		c.retainedRequest = batchRequest{}
		return batch[:0]
	}
	result, err := c.publishRequestResult(ctx, request, len(batch))
	c.applyRetryPacing(err, deferUntil, backoffAttempt)
	if err != nil {
		if isPermanentPublishError(err) {
			// A terminal outcome settles any previously spooled copies of
			// these events too — a poison batch must not re-fail every
			// launch.
			c.spoolSettleTerminal(request)
			c.stats.dropped.Add(uint64(len(batch)))
			c.noteTerminalLoss(err)
			c.retainedRequest = batchRequest{}
			return batch[:0]
		}
		// Retriable: the batch is retained in memory for the in-process
		// retry — together with its built wire bytes — and spooled
		// (grant-only) as crash insurance so a restart resends the identical
		// bytes. The worker publishes under its own internal context, so
		// caller abandonment never applies here.
		c.retainedRequest = request
		c.spoolFailedBatch(request, err, false)
		return batch
	}
	// Spool settled first, callback second (see flushAvailable's success
	// path for the rationale).
	c.spoolAckWithVerdicts(request, result)
	c.notifyBatchResult(result.toPublic())
	c.retainedRequest = batchRequest{}
	return batch[:0]
}

func (c *Client) publish(ctx context.Context, events []Event) error {
	if len(events) == 0 {
		return nil
	}
	return c.publishBatchWithContext(ctx, events)
}

func (c *Client) publishBatchWithContext(ctx context.Context, events []Event) error {
	if len(events) == 0 {
		return nil
	}
	request, err := c.buildBatch(events)
	if err != nil {
		// Track's one event measured over the cap at build: refused as at
		// intake, counted once as dropped, never a failed batch. Only the
		// size check's own error matches, not a marshaler's that wraps it.
		var encodeErr *EncodeError
		if errors.As(err, &encodeErr) && encodeErr.Err == ErrEventTooLarge {
			return c.refuseOversizeEvent()
		}
		c.recordBuildFailure(err)
		return err
	}
	return c.publishRequest(ctx, request, len(events))
}

// recordBuildFailure records a batch-build failure with the same observable
// behavior the transport-level encode path produced before envelopes were
// marshaled at build time: every failure counts a failed batch, and an
// encode failure additionally logs (a validation failure never did).
func (c *Client) recordBuildFailure(err error) {
	c.stats.recordFailure(err)
	var encodeErr *EncodeError
	if errors.As(err, &encodeErr) {
		c.logf("shardpilot batch publish failed: %v", err)
	}
}

// settlePoisonedEvents drops the members a worker-path batch build could not
// serialize, attributed per event: each is counted Dropped and logged with
// its id, and the attempt records ONE build failure — the first error — on
// the same FailedBatches/LastError surface the whole-batch drop used to
// feed. Any previously spooled copy settles off the record as terminal;
// under today's invariants a poisoned member can never HAVE one (its bytes
// never marshaled, and a member whose bytes were retained rides the reuse
// prefix), so that settle is insurance: if the invariant ever drifts,
// counted-dropped must still equal gone-from-disk.
func (c *Client) settlePoisonedEvents(poisoned []poisonedEvent) {
	if len(poisoned) == 0 {
		return
	}
	c.stats.dropped.Add(uint64(len(poisoned)))
	c.stats.recordFailure(poisoned[0].err)
	c.noteTerminalLoss(poisoned[0].err)
	ids := make([]string, 0, len(poisoned))
	for _, poison := range poisoned {
		ids = append(ids, poison.id)
		c.logf("shardpilot batch build: event %q could not be serialized and was dropped (its batchmates were not): %v", poison.id, poison.err)
	}
	c.spoolSettleTerminalIDs(ids)
}

// publishRequest publishes one already-built batch request — fresh events
// (typed envelopes plus their retained wire bytes) or a spooled resend
// chunk (raw bytes only) — through the consent gate, transport, and stats
// plumbing shared by every publish path. Synchronous single-shot batches
// (Track) have no spooled copies to settle, so the success callback fires
// immediately here.
func (c *Client) publishRequest(ctx context.Context, request batchRequest, size int) error {
	result, err := c.publishRequestResult(ctx, request, size)
	if err == nil {
		c.notifyBatchResult(result.toPublic())
	}
	return err
}

// publishRequestResult is publishRequest returning the decoded batch response
// as well: the spool's resend settle needs the per-event verdicts to tell
// confirmed-delivered events from per-event terminal outcomes. It does NOT
// invoke OnBatchResult — each successful caller notifies AFTER settling the
// spool for the outcome, so user code observing a delivery never runs while
// the delivered events still sit in the record, where a callback-driven
// consent flip would purge (and dead-letter) entries the 202 already
// settled.
func (c *Client) publishRequestResult(ctx context.Context, request batchRequest, size int) (batchResult, error) {
	for _, entry := range request.retryEntries {
		if entry.application {
			return batchResult{}, errLocalExperimentApplication
		}
	}
	if c.ageHeldRequest(request) {
		return batchResult{}, errExperimentAgePending
	}
	// The SDK attempt timeout is applied inside the transport, per HTTP
	// attempt, NOT here: one publish can make two attempts (a gzip refusal is
	// answered by re-sending uncompressed), and bounding the pair together
	// left the second with the remainder of the first.

	// Load the denial gate BEFORE re-checking consent: a denial completed
	// after the load cancels the loaded gate (aborting the in-flight HTTP
	// request mid-transfer), while a denial completed before it stored the
	// denied state first and is caught by the re-check below. Either way no
	// event publish can run to completion past a completed denial.
	gate := c.consentGate.Load()
	if gate != nil {
		var cancelOnDenial context.CancelFunc
		ctx, cancelOnDenial = context.WithCancel(ctx)
		defer cancelOnDenial()
		stop := context.AfterFunc(gate.ctx, cancelOnDenial)
		defer stop()
	}
	if c.consentDenied() {
		c.countPointRequestConsentDrop(request)
		// Not a transport failure: callers count the batch as Dropped,
		// matching their own pre-publish denial paths.
		return batchResult{}, ErrConsentDenied
	}

	ctx, cancelRetry := c.analyticsAttemptContext(ctx, request)
	defer cancelRetry()
	result, err := c.transport.Publish(ctx, request)
	if err != nil {
		if errors.Is(err, errExperimentAgePending) {
			return batchResult{}, err
		}
		if gate != nil && gate.ctx.Err() != nil && errors.Is(err, context.Canceled) {
			c.countPointRequestConsentDrop(request)
			// THIS publish's gate was cancelled, so a consent denial aborted
			// the request mid-flight. Map the cancellation to ErrConsentDenied
			// regardless of the CURRENT consent state: a quick re-grant can
			// land before the transport returns, leaving consentDenied()
			// false, but the aborted batch must still count as Dropped and
			// never as a failed batch (callers treat ErrConsentDenied exactly
			// like their pre-publish denial paths). A CALLER-context
			// cancellation is never reclassified — it leaves this gate's
			// context intact, so gate.ctx.Err() stays nil unless a denial
			// actually happened during this publish.
			return batchResult{}, ErrConsentDenied
		}
		c.stats.recordFailure(err)
		if isSchemaRevisionMismatch(err) {
			// Terminal for the batch (isPermanentPublishError routes it to
			// the drop path, never a retry): this build's declared schema
			// revision no longer matches what the ingest service serves.
			c.logf("shardpilot batch publish rejected: schema revision mismatch (this build declares %q); batch dropped as terminal — rebuild against the server's current schema set, override Config.SchemaRevision, or clear Config.SchemaRevision to stop declaring: %v",
				effectiveSchemaRevision(c.cfg), err)
		} else {
			c.logf("shardpilot batch publish failed: %v", err)
		}
		return batchResult{}, err
	}
	if result.responseMalformed {
		c.stats.unparsedBatchResponses.Add(1)
		c.logUnparsedWrite("batch")
	}
	c.stats.recordBatch(result, size)
	c.retainRejections(result)
	if c.spool != nil {
		// ANY successful publish proves the server's backpressure window
		// over: a persisted Retry-After deadline surviving it would defer the
		// next start's publishes for a window that already ended.
		if c.spool.clearRetryDeadline() {
			c.recordSpoolPersistFailure()
		}
		c.drainSpoolCapacityDrops()
	}
	// Signal the success to the worker's pacing state: a synchronous Track
	// (or any other path) proving the endpoint healthy must clear a stale
	// retry deadline instead of letting it hold automatic publishes. The
	// non-blocking nudge wakes a parked worker so the held batch retries
	// promptly instead of at the next flush tick.
	c.publishSuccesses.Add(1)
	select {
	case c.pacingWake <- struct{}{}:
	default:
	}
	return result, nil
}

// notifyBatchResult emits diagnostics after spool settlement. Rejections were
// already retained before settlement could invoke a user dead-letter hook.
func (c *Client) notifyBatchResult(result BatchResult) {
	c.warnRejections(result)
	if c.cfg.OnBatchResult == nil {
		return
	}
	defer func() { _ = recover() }()
	c.cfg.OnBatchResult(result)
}

func contextDone(ctx context.Context) <-chan struct{} {
	if ctx == nil {
		return nil
	}
	return ctx.Done()
}

func contextCause(ctx context.Context) error {
	if ctx == nil {
		return context.Canceled
	}
	return ctx.Err()
}

func cloneEvent(event Event) Event {
	event.Props = cloneMap(event.Props)
	event.Context = cloneMap(event.Context)
	if event.SchemaVersion != nil {
		version := *event.SchemaVersion
		event.SchemaVersion = &version
	}
	return event
}

// stageEvent prepares and encodes an event for Enqueue before intake takes
// lifecycleMu. An event whose name, id or version the intake checks refuse is left
// unprepared: those checks report and count it in their usual order.
func (c *Client) stageEvent(event Event) (Event, error) {
	id := strings.ToLower(strings.TrimSpace(event.ID))
	if normalizeEventName(event.Name) == "" || (id != "" && !validEventID(id)) || !validEventSchemaVersion(event.SchemaVersion) {
		return event, nil
	}
	event.ID = id
	event, err := c.prepareEvent(event)
	if err != nil {
		return Event{}, err
	}
	return event, c.encodeAtIntake(&event)
}

// prepareEvent validates and normalizes an event at intake. The event id and
// timestamp are stamped HERE, exactly once, so every later publish attempt of
// the same event ships the identical envelope: the ingest service
// de-duplicates re-sends by event_id, which only works when a retry reuses
// the id of the attempt it repeats (a per-attempt id would turn a
// delivered-but-timed-out batch into permanent duplicates).
func (c *Client) prepareEvent(event Event) (Event, error) {
	event = cloneEvent(event)
	event.delivery = newEventDelivery(c.clock.Now())
	if normalizeEventName(event.Name) == "" {
		return Event{}, ErrEventNameRequired
	}
	if strings.TrimSpace(event.ID) == "" {
		id, err := newEventID()
		if err != nil {
			return Event{}, fmt.Errorf("%w: generate event id: %v", ErrInvalidEvent, err)
		}
		event.ID = id
	}
	if event.Timestamp.IsZero() {
		event.Timestamp = c.clock.Now()
	}
	return event, nil
}

// TODO: partial-batch acceptance. A permanent 4xx (e.g. one invalid event)
// currently drops the whole batch, discarding the events the server would
// still accept. Once the ingest envelope reports which events failed on a
// 4xx (the same per-event statuses BatchResult already exposes on a 202),
// retain and re-publish the still-valid events instead of dropping them all.
func isPermanentPublishError(err error) bool {
	if errors.Is(err, ErrInvalidEvent) {
		return true
	}
	// A consent denial that raced the publish start: retrying would only
	// re-reject, and the events must be dropped (never published).
	if errors.Is(err, ErrConsentDenied) {
		return true
	}
	// An enforce-mode schema-revision-mismatch 409 is terminal by contract:
	// the server sends no Retry-After because re-sending the same batch from
	// the same build can never succeed — only a rebuild against the current
	// schema set (or stop declaring by clearing Config.SchemaRevision) clears
	// it. The generic non-retryable branch below already drops it today; this
	// explicit branch pins that routing so no future 409 handling — e.g. the
	// partial-batch/split work in the TODO above, which the two
	// workspace-conflict 409 codes could legitimately feed — ever retries or
	// splits a schema-revision mismatch.
	if isSchemaRevisionMismatch(err) {
		return true
	}
	var statusErr *HTTPStatusError
	if errors.As(err, &statusErr) {
		return !statusErr.Retryable()
	}
	var encodeErr *EncodeError
	if errors.As(err, &encodeErr) {
		return true
	}
	return false
}
