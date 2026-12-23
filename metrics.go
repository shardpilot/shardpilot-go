package shardpilot

import (
	"sync"
	"sync/atomic"
)

type Stats struct {
	Enqueued      uint64
	Dropped       uint64
	Published     uint64
	FailedBatches uint64
	// UnparsedBatchResponses counts settled 2xx batches without a readable outcome.
	UnparsedBatchResponses uint64
	// UnparsedConsentResponses counts settled receipts without a readable outcome.
	UnparsedConsentResponses uint64
	Accepted                 uint64
	Rejected                 uint64
	// Duplicates counts events answered as already taken: by the ingest
	// service, and by this client when an event repeats the ID of one it still
	// holds for the same batch. Such a repeat is not sent.
	Duplicates uint64
	// ByStatus is the cumulative count of per-event ingest outcomes folded
	// from the events[] list of every batch response, keyed by status. Every
	// reported status is counted, including accepted/rejected/duplicate; the
	// value of the breakdown over the three aggregate counters above is the
	// finer outcomes they cannot express on their own (such as
	// EventStatusSuppressedNoConsent and
	// EventStatusSuppressedAdRevenueConsent). It is forward-compatible with
	// statuses the server adds later. Each Snapshot returns a fresh copy; it
	// is nil until a batch response carrying a per-event list is recorded.
	ByStatus map[EventStatus]uint64
	// LastError is the latest recorded operational failure or per-event rejection.
	// A rejection does not increment FailedBatches or change the Flush error.
	LastError string

	// Spool activity counters. SpoolExpired also counts expired live retries
	// when Config.SpoolDir is unset.
	// Spooled counts events durably appended to the spool (survivors only —
	// an append the caps immediately evicted from is not counted);
	// SpoolResent counts spooled events re-published from a previous
	// process's record and confirmed delivered by the response's per-event
	// verdicts (an event the response marked rejected or consent-suppressed
	// dead-letters instead of counting). An unreadable 2xx settles the spool
	// without incrementing SpoolResent. SpoolEvicted counts oldest-first cap
	// evictions; SpoolExpired counts local intake-age and ambiguous-delivery
	// retry-window drops, including unverifiable persisted clocks; and
	// SpoolPersistFailed counts failed spool record writes (the in-memory
	// mirror stays authoritative and the write is retried on the flush
	// cadence). Every SpoolEvicted/SpoolExpired drop is also reported through
	// Config.OnSpoolDeadLetter. SpoolForeignMerged counts on-disk records a
	// merging spool save found that this client neither holds nor settled —
	// i.e. another writer's mutations detected on a shared SpoolDir (one
	// client per SpoolDir is the supported topology; the reload-and-merge
	// save is the safety net, and this counter is how sharing shows up).
	Spooled            uint64
	SpoolResent        uint64
	SpoolEvicted       uint64
	SpoolExpired       uint64
	SpoolPersistFailed uint64
	SpoolForeignMerged uint64

	// Consent-floor counters (always zero when Config.ConsentFloor is
	// unset). ConsentRecorded counts receipts the ingest service
	// acknowledged; ConsentFailed counts delivery failures (retryable AND
	// terminal — a terminal one also drops the receipt);
	// ConsentOutboxEvicted counts oldest-first cap evictions from the
	// 32-receipt outbox; ConsentOutboxPersistFailed counts failed outbox
	// writes (the in-memory receipts stay authoritative and the write is
	// retried at every dispatch point); ConsentOutboxUnreadable counts
	// loads that found a durable outbox record they could not parse — the
	// only READ-side outbox signal, and the one whose absence made an
	// unreadable denial witness silent in the field: every other code here
	// reports a write. It is incremented for the READ itself, before the
	// persisted decision record is inspected, so a non-zero value means at
	// least one process start could not see its receipt trail — NOT that a
	// grant was withheld. Whether anything was withheld depends on what the
	// record then said: a grant is held back (LastConsentError
	// `consent_grant_unwitnessed`), while an absent record or a denial
	// needs no intervention and none happens. Read this as "the trail was
	// unreadable", and treat the withholding as the conditional
	// consequence, or a monitor will report incidents that did not occur;
	// LastConsentError is the most
	// recent consent-plane error, machine-readable where the failure had a
	// taxonomy code.
	ConsentRecorded            uint64
	ConsentFailed              uint64
	ConsentOutboxEvicted       uint64
	ConsentOutboxPersistFailed uint64
	ConsentOutboxUnreadable    uint64
	LastConsentError           string

	// ExperimentExposureDrops counts experiment applications the SDK dropped
	// before handing them to the analytics queue, keyed by reason code; nil
	// until the first one. Once queued, a fact a consent denial clears is
	// counted in Dropped, like any queued event. The codes:
	// not_recordable (the assignment carries no serving state, is not a
	// client_id assignment, or the client has no AnonymousID to post the fact
	// under — the variant is still served); owed_bound_exceeded (the bounded
	// owed queue dropped its oldest application); apply_refused (the apply
	// endpoint refused the application with a permanent 4xx);
	// real_subjects_disabled (the platform's real-subjects sentinel withdrew
	// every owed application); foreign_scope (the sealed fact names another
	// workspace, app or environment than this client's); unsealed_at_close
	// (still unsealed when Close ends); undelivered_at_close
	// (sealed, but Close could not hand the fact to the queue);
	// consent_withdrawn (owed when consent was withdrawn and not re-armed on
	// the re-grant: an extra application, or one whose assignment is no
	// longer served); event_too_large (the sealed fact exceeds the 2048-byte
	// ingest per-event limit). Each Snapshot returns a fresh copy.
	ExperimentExposureDrops map[string]uint64

	// ExperimentOutcomeDrops counts experiment outcomes the SDK dropped
	// before handing them to the analytics queue, keyed by the same reason
	// codes as ExperimentExposureDrops; nil until the first one. Each
	// Snapshot returns a fresh copy.
	ExperimentOutcomeDrops map[string]uint64
}

type statsCollector struct {
	enqueued                 atomic.Uint64
	dropped                  atomic.Uint64
	published                atomic.Uint64
	failedBatches            atomic.Uint64
	unparsedBatchResponses   atomic.Uint64
	unparsedConsentResponses atomic.Uint64
	accepted                 atomic.Uint64
	rejected                 atomic.Uint64
	duplicates               atomic.Uint64

	spooled            atomic.Uint64
	spoolResent        atomic.Uint64
	spoolEvicted       atomic.Uint64
	spoolExpired       atomic.Uint64
	spoolPersistFailed atomic.Uint64
	spoolForeignMerged atomic.Uint64

	consentRecorded            atomic.Uint64
	consentFailed              atomic.Uint64
	consentOutboxEvicted       atomic.Uint64
	consentOutboxPersistFailed atomic.Uint64
	consentOutboxUnreadable    atomic.Uint64

	mu               sync.Mutex
	expDrops         map[string]uint64
	outcomeDrops     map[string]uint64
	lastError        string
	lastConsentError string
	byStatus         map[EventStatus]uint64
}

func (s *statsCollector) snapshot() Stats {
	s.mu.Lock()
	lastError := s.lastError
	lastConsentError := s.lastConsentError
	var byStatus map[EventStatus]uint64
	if len(s.byStatus) > 0 {
		byStatus = make(map[EventStatus]uint64, len(s.byStatus))
		for status, count := range s.byStatus {
			byStatus[status] = count
		}
	}
	var expDrops map[string]uint64
	if len(s.expDrops) > 0 {
		expDrops = make(map[string]uint64, len(s.expDrops))
		for reason, count := range s.expDrops {
			expDrops[reason] = count
		}
	}
	var outcomeDrops map[string]uint64
	if len(s.outcomeDrops) > 0 {
		outcomeDrops = make(map[string]uint64, len(s.outcomeDrops))
		for reason, count := range s.outcomeDrops {
			outcomeDrops[reason] = count
		}
	}
	s.mu.Unlock()

	return Stats{
		Enqueued:                   s.enqueued.Load(),
		Dropped:                    s.dropped.Load(),
		Published:                  s.published.Load(),
		FailedBatches:              s.failedBatches.Load(),
		UnparsedBatchResponses:     s.unparsedBatchResponses.Load(),
		UnparsedConsentResponses:   s.unparsedConsentResponses.Load(),
		Accepted:                   s.accepted.Load(),
		Rejected:                   s.rejected.Load(),
		Duplicates:                 s.duplicates.Load(),
		ByStatus:                   byStatus,
		ExperimentExposureDrops:    expDrops,
		ExperimentOutcomeDrops:     outcomeDrops,
		LastError:                  lastError,
		Spooled:                    s.spooled.Load(),
		SpoolResent:                s.spoolResent.Load(),
		SpoolEvicted:               s.spoolEvicted.Load(),
		SpoolExpired:               s.spoolExpired.Load(),
		SpoolPersistFailed:         s.spoolPersistFailed.Load(),
		SpoolForeignMerged:         s.spoolForeignMerged.Load(),
		ConsentRecorded:            s.consentRecorded.Load(),
		ConsentFailed:              s.consentFailed.Load(),
		ConsentOutboxEvicted:       s.consentOutboxEvicted.Load(),
		ConsentOutboxPersistFailed: s.consentOutboxPersistFailed.Load(),
		ConsentOutboxUnreadable:    s.consentOutboxUnreadable.Load(),
		LastConsentError:           lastConsentError,
	}
}

// recordExperimentExposureDrop counts n experiment applications not recorded
// for reason. It takes only this collector's lock (a leaf), so it may run
// under the experiment state's lock.
func (s *statsCollector) recordExperimentExposureDrop(reason string, n int) {
	s.mu.Lock()
	if s.expDrops == nil {
		s.expDrops = make(map[string]uint64)
	}
	s.expDrops[reason] += uint64(n)
	s.mu.Unlock()
}

// recordExperimentOutcomeDrop counts n experiment outcomes not recorded for
// reason, under the same leaf lock.
func (s *statsCollector) recordExperimentOutcomeDrop(reason string, n int) {
	s.mu.Lock()
	if s.outcomeDrops == nil {
		s.outcomeDrops = make(map[string]uint64)
	}
	s.outcomeDrops[reason] += uint64(n)
	s.mu.Unlock()
}

func (s *statsCollector) recordBatch(result batchResult, size int) {
	s.published.Add(uint64(size))
	s.accepted.Add(uint64(result.Accepted))
	s.rejected.Add(uint64(result.Rejected))
	s.duplicates.Add(uint64(result.Duplicates))

	if len(result.Events) == 0 {
		return
	}
	s.mu.Lock()
	if s.byStatus == nil {
		s.byStatus = make(map[EventStatus]uint64, len(result.Events))
	}
	for _, event := range result.Events {
		s.byStatus[EventStatus(event.Status)]++
	}
	s.mu.Unlock()
}

func (s *statsCollector) recordFailure(err error) {
	s.failedBatches.Add(1)
	s.mu.Lock()
	s.lastError = err.Error()
	s.mu.Unlock()
}

// setLastError surfaces a non-batch operational failure (a failed remote-
// config cache, spool/consent record write, or per-event rejection) without
// changing the parsed-202 Flush error contract. It updates Stats.LastError without
// counting a failed batch — no batch failed.
func (s *statsCollector) setLastError(message string) {
	s.mu.Lock()
	s.lastError = message
	s.mu.Unlock()
}

// setLastConsentError surfaces the most recent consent-plane failure
// (receipt delivery or outbox persistence) in Stats.LastConsentError.
func (s *statsCollector) setLastConsentError(message string) {
	s.mu.Lock()
	s.lastConsentError = message
	s.mu.Unlock()
}
