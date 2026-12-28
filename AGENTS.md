# AGENTS.md — ShardPilot Go SDK

## What this repository is and is not

Public, zero-dependency Go SDK (`github.com/shardpilot/shardpilot-go`, Go `1.25.0`+) for backend analytics, crash reporting, Remote Config, opt-in experiments, categorical feedback forwarding, and the optional game-server `pkg/gameplay` layer.
**Not here:** third-party Go module dependencies (standard library only), private infrastructure or internal tracking identifiers, or client-side publishable-key defaults.

## Map: where a change of X goes

- **Core client, config, transport, queue & spool:** `client.go`, `config.go`, `transport.go`, `queue.go`, `spool.go`, `analytics_retry.go`, `event.go`, `envelope.go`, `errors.go`.
- **Consent, outbox & purpose records:** `consent.go`, `consent_actor.go`, `consent_notice.go`, `consent_outbox.go`, `consent_record.go`, `purpose_consent.go`, `internal/consentpolicy/`.
- **Experiments, Remote Config, monetization & feedback:** `experiments*.go`, `remote_config.go`, `monetization.go`, `economy.go`, `feedback.go`.
- **Optional game-server gameplay & crash packages:** `pkg/gameplay/` (`gameplay.go`, `progression.go`, `resources.go`, `errors.go`), `pkg/crash/`, `internal/activetime/`, `internal/corehook/`.
- **Wire-conformance corpus & tests:** `testdata/conformance/v1/`, `conformance/gameplay-v1.json`, `conformance_test.go`, `conformance_corpus_test.go`, `pkg/gameplay/conformance_gameplay_test.go`.
- **Runnable examples & version/release checks:** `examples/` (`basic`, `crash`, `evidence`, `experiments`), `internal/sdkversion/sdkversion_test.go`, `scripts/` (protected by `gate-integrity`).
- **Docs & customer skills (keep):** `README.md`, `REFERENCE.md`, `CHANGELOG.md`, `docs/` (`release.md`, `wire-conformance.md`), `.claude/skills/connect-a-game/SKILL.md` (copied from developer docs), `.claude/skills/shardpilot-go-integration/SKILL.md`.

## Commands that work today

Compatible with Go `1.25.x`; `gofmt` is gated on Go `1.27.x` in CI. Run from the repository root:

- **Format check (Go `1.27.x` `gofmt`):** `gofmt -l $(git ls-files '*.go')` (must print nothing).
- **Focused unit tests:** `go test -count=1 -run '^<TestPattern>' .` (e.g. `TestConformance`, `TestRestoredDeadlineAfterWithdrawal`, `TestFeedbackForwarding`; optional packages: `go test ./pkg/gameplay ./pkg/crash ./internal/... -count=1`).
- **Release consistency check:** `./scripts/check_release_consistency.sh` (verifies `README.md`, `CHANGELOG.md`, and integration skill tag parity).
- **Script self-tests (when touching gate tooling separately):** `python3 scripts/test_gate_integrity.py`, `python3 scripts/test_publication_host.py`, `python3 scripts/test_public_surface_base.py`.
- **Hosted CI gates (`.github/workflows/ci.yml`):** `go` matrix (`1.25.x` + `1.27.x` `go test ./...`, `TestConformance`, `go vet ./...`), `format` (`1.27.x`), `benchmarks` (`scripts/run_benchmarks.sh`), `release-consistency`, `gate-integrity`, `public-surface`, `surface-ratchet-controls`, `publication-receipt-controls`, `secret-scan` (gitleaks).

## Rules the code does not show

- **Keep the repository public-safe and stdlib-only:** Never add external Go dependencies to `go.mod`, and never commit internal tracking IDs, private repo/service paths, or real credentials in code, docs, commits, or pull requests (`public-surface` and `gitleaks` run on every push and PR).
- **Do not modify `scripts/` in feature or doc PRs:** The `gate-integrity` CI job intentionally fails (`exit 1`) whenever a PR modifies `scripts/` (deliberate gate changes land separately with explicit review).
- **Preserve `README.md` release-consistency markers and cross-links:** Keep exactly one `` `vX.Y.Z` is the latest tag `` claim, the matching `go get github.com/shardpilot/shardpilot-go@vX.Y.Z` command (`scripts/check_release_consistency.sh`, `internal/sdkversion/sdkversion_test.go`), and the `#batch-verdicts` and `#experiments-dark-opt-in` anchors linked by `CHANGELOG.md` and the Go integration skill.
- **Preserve retry pacing and spool boundaries:** Worker pacing state belongs to the worker goroutine; distinguish a restored spool deadline from one armed by a publish in the current launch (`TestRestoredDeadlineAfterWithdrawal`). Persisting a fresh failed batch does not schedule startup resend; named-purpose consent retries stay byte-identical and retain pending withdrawal receipts on retry exhaustion.
- **Keep `pkg/gameplay` consent-fenced and lossless on close:** Withdrawing consent empties open progressions, invalidates deferred starts, and makes `RestoreProgression` refuse; `gp.Close(ctx)` flushes accepted work and retries transient failures until `ctx`'s deadline without hiding terminal errors.
- **Keep Remote Config and feedback contracts narrow:** Never put player identity in Remote Config URLs (keep consent-gated headers and ETag scope separation); keep feedback labels to the server's closed sets and preserve operation IDs across retries (`TestFeedbackForwarding`).
- **Never edit the captured wire-conformance corpus by hand:** Keep `testdata/conformance/v1/` intact with complete case-ID dispositions (`TestConformance`), pin decoded source fields and derived header controls independently, and keep consent-policy fixture notices aligned with the published disclaimer.
- **Keep HTTP and scheduling tests deterministic:** Use virtual time for experiment scheduling and canceled spool flushes; tests that hold a dispatch request must verify the request reached the barrier and release handlers before cleanup so failures never hang.

## Traps

- **`gofmt` differs between Go 1.25 and Go 1.27:** Always format with Go `1.27.x` (the `format` CI job runs on `1.27.x` only, while tests run on both `1.25.x` and `1.27.x`).
- **CI runs on EVERY branch push, not only `main`:** This repository is public, so `secret-scan` and `public-surface` scan every pushed branch with no workflow-level cancellation.
- **`.claude/skills/connect-a-game/SKILL.md` is a cross-SDK copy:** Edit the canonical page in developer documentation first and copy it here rather than diverging locally.
- **Git and scratch fixtures must stay isolated:** Keep fixture Git config in private temporary directories with `GIT_CONFIG_NOSYSTEM=1` and verify scratch owner/identity before recursive removal.
