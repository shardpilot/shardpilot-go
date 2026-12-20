# Contributor instructions

Keep the SDK dependency-free and compatible with the Go version in `go.mod`.
Run `go test ./...`, `go vet ./...`, and the current CI toolchain's `gofmt`
check when changing Go code.
Resolve README formatting commands from CI's Go 1.27.x family and verify the exact resolved version.

For retry pacing changes, run `TestRestoredDeadlineAfterWithdrawal`, including
its queued-before-withdrawal cases and retained-work controls. Preserve the
distinction between a restored spool deadline and one armed by a publish in
the current launch. Worker pacing state belongs to the worker goroutine.

HTTP fixtures that block a dispatch leg must verify the request held there.
Persisting a fresh failed batch does not schedule it for startup resend;
restore the persisted record when a test needs that ordering. Keep the
consent-dispatch delivery and drop-count assertions intact.

Blocked-request fixture changes must run the failure-path subprocess control.
Release handlers before blocking cleanup and retain the existing timing bounds.
Keep the canceled spool flush fixture on virtual time and the shared HTTP
handler. Preserve the held-request release and attempt-deadline controls.

Document behavior and verification changes in `README.md` and `CHANGELOG.md`.
For publication receipt CI changes, run both receipt-scene commands documented
in `README.md`. Prove the append fault fired and distinguish its permission
bypass model from execution as root. Retain the gate-integrity check.
Place gate inputs under `scripts/`. Run `python3 scripts/test_gate_integrity.py`
for integrity changes and preserve the event-specific comparison base.
Keep Git configuration files in the fixture's temporary directory and retain
`GIT_CONFIG_NOSYSTEM=1` where it is set.
Keep scratch identities registered; verify their owner and identity before
recursive removal, and refuse temporary parents that permit replacement. Receipt controls must prove their tool and interrupt faults fired.
Keep repository content and pull request discussions suitable for public SDK
consumers.
Verify synthetic fixture matches by hash before retaining exact squash-commit fingerprints.
Keep the publication host preflight before dependent setup and retain the gate's
behavioral probes. Run `python3 scripts/test_publication_host.py` for preflight changes.
Keep refusal controls independent of unrelated SDK files; retain their shared
derived fixture and the separate complete-tree publication check.

Keep the server in control of feedback scope and preserve the closed label
sets and operation ID across retries. Reject unrelated success pages and
mismatched acknowledgements. Run `TestFeedbackForwarding` for sender changes.

Keep experiment scheduling tests on virtual time. Check idle clock reads,
coalesced wake-ups, deadlines and delivery for the client and its
`ExperimentSubject` handles.
Preserve the routing error distinction for event and consent retries.

Keep Remote Config identity out of URLs; cover consent-gated headers and ETag scope separation through the public fetch API.

Keep the complete pinned wire corpus and explicit per-case dispositions intact.
Run `go test -v -count=1 -run '^TestConformance' .` for conformance changes.
Use synchronous batch dispatch and test-owned response schemas; keep async grouping out of the claim.
Pin every decoded source field independently and require exact case-ID disposition coverage.
Crash expectations enumerate every public result field independently of its SDK type.
Compare complete Remote Config results and exact failure messages in corpus reports.
Derive ingest-error retry expectations independently from captured response headers.
Keep the captured corpus unchanged and label derived header controls separately.
Keep consent-policy fixture notices aligned with the published disclaimer.
Keep named-purpose consent retries byte-identical and preserve the pending withdrawal receipt on retry exhaustion.
