package shardpilot

import "time"

// A notification invalidates the worker's deadline. The data stays behind
// its existing locks, so one buffered notification covers a burst of changes.
func (e *experimentsState) signalWork() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

// Return the earliest eligible action. A server pause covers GETs and
// unsealed applications, but never local persistence or an already sealed
// fact. Snapshot the client and subject queues separately to avoid nesting
// their locks. A concurrent change leaves a notification for the next pass.
func (c *Client) nextExperimentWait(changed bool) (time.Duration, bool) {
	e := c.exp
	e.mu.Lock()
	if e.tornDown || e.laneParkedForTests {
		e.mu.Unlock()
		return 0, false
	}
	local := e.durableClearPending || len(e.durablePending) > 0 || e.owedExposureOverflow > 0 || e.pruneRetry
	revalidate := !e.authBlocked && (len(e.entries) > 0 || len(e.refetchAfterApply) > 0)
	at, retry, blocked := e.revalidateAtMS, e.retryAfterMS, e.applyBlocked
	var ready, apply bool
	var expires int64
	for key, list := range e.pendingExposure {
		if len(list) == 0 || e.declaring[key] != nil {
			continue
		}
		head := list[0]
		if head.withdrawn {
			ready = true
			break
		}
		if head.entry.ageGated() && !e.ageConfirmed[key] {
			continue
		}
		if head.sealed != nil {
			ready = true
			break
		}
		// Persistence and expiry precede the network gate, even during a pause.
		if c.durableExperimentApplicationsAllowed() {
			if !head.intentDurable || head.intentDelivery == nil {
				ready = true
				break
			}
			end := head.intentDelivery.intakeMS + spoolRetryAgeCap.Milliseconds()
			if expires == 0 || end < expires {
				expires = end
			}
		}
		apply = true
	}
	e.mu.Unlock()
	c.deferredLettersMu.Lock()
	letters := len(c.deferredSpoolLetters) > 0
	c.deferredLettersMu.Unlock()
	if local || letters || changed && c.experimentFactKeysHeld() {
		return 0, true
	}
	if c.experimentConsentRefusal() != nil {
		return 0, false
	}
	for _, s := range c.openExperimentSubjects() {
		s.mu.Lock()
		if len(s.owed) > 0 && s.consent == ExperimentSubjectConsentGranted && s.declaring[s.owed[0].experimentKey] == nil {
			if s.owed[0].sealed != nil {
				ready = true
			} else {
				apply = true
			}
		}
		s.mu.Unlock()
	}
	if ready {
		return 0, true
	}
	if apply && !blocked {
		at = retry
	} else if revalidate {
		at = max(at, retry)
	} else if expires != 0 {
		at = expires
	} else {
		return 0, false
	}
	if expires != 0 && expires < at {
		at = expires
	}
	if at == 0 {
		return 0, true
	}
	return time.UnixMilli(at).Sub(c.clock.Now()), true
}

func (c *Client) runExperimentsLane() {
	defer close(c.expLaneDone)
	defer c.expLaneCancel()
	ctx := c.expLaneCtx
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	// Preserve the one-second retry granularity for retained work (including
	// repeated immediate retries). Notifications must not slide this floor
	// forward, or a continuous stream of applications could starve a retry.
	earliest := time.Now().Add(time.Second)
	changed := false
	for {
		var due <-chan time.Time
		if wait, ok := c.nextExperimentWait(changed); ok {
			wait = max(wait, time.Until(earliest))
			if timer == nil {
				timer = time.NewTimer(wait)
			} else {
				timer.Reset(wait)
			}
			due = timer.C
		}
		select {
		case <-c.stop:
			return
		case <-ctx.Done():
			return
		case <-c.exp.wake:
			if due != nil {
				stopAndDrainTimer(timer)
			}
			changed = true
		case <-due:
			c.exp.mu.Lock()
			paused := c.exp.laneParkedForTests
			c.exp.mu.Unlock()
			if !paused && ctx.Err() == nil {
				earliest = time.Now().Add(time.Second)
				changed = false
				c.experimentCycle(ctx)
			}
		}
	}
}
