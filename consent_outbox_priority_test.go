package shardpilot

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"
)

func TestConsentOutboxCapEvictsGrantsBeforeDenials(t *testing.T) {
	outbox := newConsentOutbox(t.TempDir())
	if outbox.append(testConsentReceipt("deny-00", false)) {
		t.Fatal("append deny-00: unexpected persist failure")
	}
	for i := 1; i < maxConsentOutboxEntries; i++ {
		if outbox.append(testConsentReceipt(fmt.Sprintf("grant-%02d", i), true)) {
			t.Fatalf("append grant-%02d: unexpected persist failure", i)
		}
	}
	if outbox.append(testConsentReceipt("grant-32", true)) {
		t.Fatal("append grant-32: unexpected persist failure")
	}

	outbox.mu.Lock()
	kept := slices.Clone(outbox.receipts)
	outbox.mu.Unlock()

	if len(kept) != maxConsentOutboxEntries {
		t.Fatalf("kept = %d, want %d", len(kept), maxConsentOutboxEntries)
	}
	if kept[0].IdempotencyKey != "deny-00" {
		t.Fatalf("oldest retained = %q, want deny-00 preserved ahead of grants", kept[0].IdempotencyKey)
	}
	if kept[1].IdempotencyKey != "grant-02" {
		t.Fatalf("second retained = %q, want grant-02 after evicting oldest pure grant grant-01", kept[1].IdempotencyKey)
	}
	if kept[len(kept)-1].IdempotencyKey != "grant-32" {
		t.Fatalf("newest retained = %q, want grant-32", kept[len(kept)-1].IdempotencyKey)
	}
	if evicted := outbox.takeEvicted(); evicted != 1 {
		t.Fatalf("evicted = %d, want 1", evicted)
	}
}

func TestConsentFloorGrantRefusedWhenOutboxFullOfDenials(t *testing.T) {
	for _, durable := range []bool{false, true} {
		t.Run(fmt.Sprintf("durable=%t", durable), func(t *testing.T) {
			server, capture := newConsentKindServer(t)
			capture.setFailConsent(true)
			spoolDir := ""
			if durable {
				spoolDir = t.TempDir()
			}
			cfg := consentKindConfig(server.URL, SourceBackend, kindSceneUser, kindSceneAnon, true, spoolDir)
			client, err := NewClient(cfg)
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			defer func() { _ = closeConsentKindClient(t, client) }()

			for i := 0; i < maxConsentOutboxEntries; i++ {
				if _, err := client.SetConsent(false); err != nil {
					t.Fatalf("SetConsent(false) #%d: %v", i, err)
				}
			}

			if _, err := client.SetConsent(true); !errors.Is(err, ErrConsentOutboxFull) {
				t.Fatalf("SetConsent(true) = %v, want ErrConsentOutboxFull", err)
			}
			if got := client.ConsentState(); got != ConsentDenied {
				t.Fatalf("ConsentState() = %q after refused grant, want denied", got)
			}
			stats := client.Snapshot()
			if stats.LastConsentError != "consent_outbox_full" {
				t.Fatalf("LastConsentError = %q, want consent_outbox_full", stats.LastConsentError)
			}
			if stats.ConsentOutboxEvicted != 0 {
				t.Fatalf("ConsentOutboxEvicted = %d, want 0", stats.ConsentOutboxEvicted)
			}
			client.consentOutbox.mu.Lock()
			denials := len(client.consentOutbox.receipts)
			client.consentOutbox.mu.Unlock()
			if denials != maxConsentOutboxEntries {
				t.Fatalf("retained denials = %d, want %d", denials, maxConsentOutboxEntries)
			}

			// Another denial is still admitted and evicts the oldest denial.
			if _, err := client.SetConsent(false); err != nil {
				t.Fatalf("SetConsent(false) at cap: %v", err)
			}
			if got := client.Snapshot().ConsentOutboxEvicted; got != 1 {
				t.Fatalf("ConsentOutboxEvicted after overflow denial = %d, want 1", got)
			}

			// Once retained denials drain, grants open normally. Clear deferral
			// across any in-flight failing dispatch until the outbox is empty.
			capture.setFailConsent(false)
			deadline := time.Now().Add(2 * time.Second)
			for {
				client.consentOutbox.mu.Lock()
				client.consentOutbox.deferUntil = time.Time{}
				client.consentOutbox.mu.Unlock()
				if err := client.Flush(t.Context()); err != nil {
					t.Fatalf("Flush after server recovery: %v", err)
				}
				client.consentOutbox.mu.Lock()
				remaining := len(client.consentOutbox.receipts)
				client.consentOutbox.mu.Unlock()
				if remaining == 0 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("outbox still holds %d receipts after recovery flush", remaining)
				}
				time.Sleep(10 * time.Millisecond)
			}
			if _, err := client.SetConsent(true); err != nil {
				t.Fatalf("SetConsent(true) after drain: %v", err)
			}
			if got := client.ConsentState(); got != ConsentGranted {
				t.Fatalf("ConsentState() = %q after drain+grant, want granted", got)
			}
		})
	}
}

func TestConsentFloorGrantEvictsPureGrantWhenOutboxAtCap(t *testing.T) {
	server, capture := newConsentKindServer(t)
	capture.setFailConsent(true)
	cfg := consentKindConfig(server.URL, SourceBackend, kindSceneUser, kindSceneAnon, true, t.TempDir())
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = closeConsentKindClient(t, client) }()

	if _, err := client.SetConsent(true); err != nil {
		t.Fatalf("initial SetConsent(true): %v", err)
	}
	for i := 0; i < maxConsentOutboxEntries-1; i++ {
		if _, err := client.SetConsent(false); err != nil {
			t.Fatalf("SetConsent(false) #%d: %v", i, err)
		}
	}

	// Outbox holds 1 grant + 31 denials (32 total): a new grant must succeed by
	// evicting the older pure grant while retaining all 31 denials.
	if _, err := client.SetConsent(true); err != nil {
		t.Fatalf("SetConsent(true) with 1 evictable grant: %v", err)
	}
	if got := client.ConsentState(); got != ConsentGranted {
		t.Fatalf("ConsentState() = %q, want granted", got)
	}
	if got := client.Snapshot().ConsentOutboxEvicted; got != 1 {
		t.Fatalf("ConsentOutboxEvicted = %d, want 1", got)
	}

	client.consentOutbox.mu.Lock()
	kept := slices.Clone(client.consentOutbox.receipts)
	client.consentOutbox.mu.Unlock()
	if len(kept) != maxConsentOutboxEntries {
		t.Fatalf("kept = %d, want %d", len(kept), maxConsentOutboxEntries)
	}
	denialCount := 0
	for _, r := range kept {
		if !r.analyticsGranted() {
			denialCount++
		}
	}
	if denialCount != maxConsentOutboxEntries-1 {
		t.Fatalf("denialCount = %d, want %d (all denials preserved)", denialCount, maxConsentOutboxEntries-1)
	}
	if !kept[len(kept)-1].analyticsGranted() {
		t.Fatal("newest retained receipt should be the newly admitted grant")
	}
}

func TestConsentFloorOwedGrantMintHoldsWhenOutboxFullOfDenials(t *testing.T) {
	server, capture := newConsentKindServer(t)
	capture.setFailConsent(true)
	cfg := consentKindConfig(server.URL, SourceBackend, kindSceneUser, kindSceneAnon, true, t.TempDir())
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = closeConsentKindClient(t, client) }()

	for i := 0; i < maxConsentOutboxEntries; i++ {
		if _, err := client.SetConsent(false); err != nil {
			t.Fatalf("SetConsent(false) #%d: %v", i, err)
		}
	}
	client.setConsentMintOwed(&consentOwedMint{
		decision:         ConsentDecisionGranted,
		analyticsGranted: true,
		decidedAt:        client.consentDecisionStamp(),
	})

	client.retryOwedConsentMint()

	if client.consentMintOwedSnapshot() == nil {
		t.Fatal("owed grant mint was cleared despite outbox full of denials")
	}
	if got := client.Snapshot().LastConsentError; got != "consent_outbox_full" {
		t.Fatalf("LastConsentError = %q, want consent_outbox_full", got)
	}
	if got := client.Snapshot().ConsentOutboxEvicted; got != 0 {
		t.Fatalf("ConsentOutboxEvicted = %d, want 0", got)
	}
}

func TestConsentOutboxRefusesGrantWhenUntrimmedMirrorHasFullDenials(t *testing.T) {
	server, capture := newConsentKindServer(t)
	capture.setFailConsent(true)
	cfg := consentKindConfig(server.URL, SourceBackend, kindSceneUser, kindSceneAnon, true, t.TempDir())
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = closeConsentKindClient(t, client) }()

	if _, err := client.SetConsent(true); err != nil {
		t.Fatalf("initial SetConsent(true): %v", err)
	}

	// Inject transient persistence failures so the untrimmed in-memory mirror
	// retains the older grant alongside 32 denials.
	client.consentOutbox.mu.Lock()
	client.consentOutbox.renameFn = func(oldpath, newpath string) error {
		return os.ErrPermission
	}
	client.consentOutbox.mu.Unlock()

	for i := 0; i < maxConsentOutboxEntries; i++ {
		if _, err := client.SetConsent(false); err != nil {
			t.Fatalf("SetConsent(false) #%d during rename outage: %v", i, err)
		}
	}

	// Persistence recovers; all 32 cap slots are already occupied by retained
	// denials, so admitting a new grant would evict it on trim and must fail.
	client.consentOutbox.mu.Lock()
	client.consentOutbox.renameFn = os.Rename
	client.consentOutbox.mu.Unlock()

	if _, err := client.SetConsent(true); !errors.Is(err, ErrConsentOutboxFull) {
		t.Fatalf("SetConsent(true) error = %v, want ErrConsentOutboxFull", err)
	}
	if got := client.ConsentState(); got != ConsentDenied {
		t.Fatalf("ConsentState() = %q, want denied", got)
	}
	if got := client.Snapshot().LastConsentError; got != "consent_outbox_full" {
		t.Fatalf("LastConsentError = %q, want consent_outbox_full", got)
	}
}
