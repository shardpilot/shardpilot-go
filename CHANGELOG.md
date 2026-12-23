# Changelog

## Unreleased

### Added

- Optional Gameplay Layer package (`github.com/shardpilot/shardpilot-go/pkg/gameplay`)
  for Go game servers (`SourceBackend`): per-player stateful `Progression` handles
  (`StartProgression`, `RestoreProgression`, `Finish`, `Reopen`, `ID`,
  `ElapsedMS`) emitting `progression_start` / `progression_end` v2, immediate
  server-authoritative resource transactions (`Earn`, `Spend`) emitting
  `economy_tx` v2, verified against `conformance/gameplay-v1.json`. When a call
  returns without an error, its event is sent: a start waits for room in a full
  queue, and `gameplay.Client.Close` repeats failed deliveries until its
  deadline. A consent denial empties open progressions for good. See
  [Gameplay layer](REFERENCE.md#gameplay-layer).
- Optional typed `TransactionID` and `Store` fields on `shardpilot.Purchase`
  (written to `props.transaction_id` and `props.store` when set) and
  `Client.Source()` accessor.
- A one-page skill for AI coding tools that connect a game
  (`.claude/skills/connect-a-game/SKILL.md`): what every game sends, with the
  calls, and the check that all of it has arrived.
- A backend can forward a categorical observation with `FeedbackSender.Send`
  when its feedback endpoint and dedicated service key are enabled.
  See [Forward feedback from a trusted backend](./docs/feedback.md).

### Changed

- The [quickstart](README.md) checks the player's analytics choice before
  sending a backend event. The [full SDK reference](REFERENCE.md) retains
  the configuration, examples and troubleshooting details.

- The experiment example checks ledger calls in every non-test Go file in
  its directory. See [the helper boundaries and verification command](examples/experiments/helper-boundary.md).

- The experiment worker sleeps when idle. New applications and outcomes wake
  it, and a timer handles revalidation and retries. No API or storage changes
  are required.

- Under `Config.ConsentFloor`, the 32-receipt consent outbox now uses
  denial-preferring capacity eviction: pure grant receipts evict oldest-first
  before any retained denial, denials evict oldest-first only when denials fill
  the cap, and `SetConsent(true)` / `SetConsentDecision(ConsentDecisionGranted)`
  refuses fail-closed with `ErrConsentOutboxFull` (`consent_outbox_full`)
  without changing live consent state while retained denials occupy every slot.

### Fixed

- A batch never carries one `event_id` twice. An event that repeats the ID of
  one still held for the same batch, such as a purchase that is reported twice,
  is answered as accepted, not sent again, and counted in `Stats.Duplicates`.
  Before, the ingest service refused the request and every event in it was lost.

- Retry event batches and queued consent receipts after HTTP `404` or `421`
  when the response has no ShardPilot error code. The original event IDs and
  existing retry limits still apply. A typed `404` or `421` remains terminal.

## v0.12.0 — 2026-11-22 — named-purpose consent

### Added

- Trusted backends can record named-purpose decisions with stable retries and explicit withdrawal cleanup status.

### Documentation

- Correct the README, the integration guide and the `Config.OnBatchResult`
  comment on unregistered event names. The retired
  `observed` status is no longer described as a current outcome: an
  unregistered name is refused with `schema_not_found`, per event or as a
  whole-batch `400`, and the guide no longer names the removed
  `EventStatusObserved` constant.

### Tests

- Use virtual time for the canceled spool flush regression. A held request
  exercises both release and expiry under the same HTTP attempt deadline.

## v0.11.2 — 2026-11-08 — wire conformance

### Tests

- Align consent-policy fixture notices with the published text after removal of
  the legacy prefix.
- Retain the exact synthetic conformance-fixture fingerprint after squash merging.
- Typed ingest-error conformance independently verifies header-derived retry delays
  while retaining status, envelope and complete field-detail assertions.
- Remote Config conformance compares complete outcomes and exact failure codes.
- Crash conformance expectations independently retain all public result fields.
- Conformance validates the exact source commit and metadata pins independently,
  and requires an explicit request disposition for every case ID.
- Conformance replay uses synchronous batch dispatch and independent response
  expectations instead of timing assumptions or shared SDK decoder types.
- Publication refusal controls share a derived fixture so added SDK artifacts
  do not multiply their runtime; the complete-tree publication check is retained.
- Git fixtures use private temporary configuration files with scoped cleanup.

### Added

- Public wire-conformance corpus, byte-integrity controls and explicit per-case
  request/response reports on both supported Go toolchains.

## v0.11.1 — 2026-11-03 — remote config identity header

### Fixed

- Remote Config always uses the two-key workspace/environment URL. Granted
  consent sends anonymous identity in `X-ShardPilot-Anonymous-Id`, preserving
  valid UTF-8 without URL encoding. Other consent states omit identity and
  targeting attributes. IDs unsuitable for an HTTP header use identifier-free
  fetching and its cache scope, retaining ETag/304 revalidation.

## v0.11.0 — 2026-10-26 — server-tier ingest tokens

### Fixed

- A `SourceServer` or `SourceBackend` client now accepts a server-tier ingest
  token that starts with `sp_ingest_`. Server-tier and client ingest tokens
  share that prefix, so v0.10.0 refused every server-tier token at
  configuration with "server/backend source requires a service token". The
  SDK still refuses `sp_pub_` keys and static JWTs as `ServiceToken`; the
  ingest server enforces which tier a token holds.

### Tests

- Publication suites preflight GNU rename and timeout behavior before dependent
  setup, reporting a single host-prerequisite message when tools are unsuitable.
- Publication checks name unexpected command failures and clean owned scratch
  directories on interruption. Receipt controls cover command failures, identity
  and symlink refusals, and temporary-parent safety.
- Release-consistency guidance now names the separately checked in-code version.
- Gate integrity compares the complete `scripts/` subtree directly. CI controls
  cover quoted filenames and the directory boundary without a text-derived roster.
- CI runs the publication receipt scenes and the explicit permission bypass
  model on non-root hosted Ubuntu, checking append failure before refusal.
- Blocked-request fixtures release handlers before client and server cleanup
  on every exit. Subprocess controls exercise deliberate failed assertions
  while preserving the existing timing assertions.
- The consent-dispatch spool fixture now reloads its persisted ordinary retry
  and verifies the blocked request's event ID before denying consent. This
  establishes the intended resend ordering while retaining delivery and drop
  accounting assertions.

### Changed

- Resolve the README formatter from CI's Go 1.27.x family, preserving the Go 1.25 consumer floor.
- A `Close` whose context expired after its final flush succeeded, while
  the event worker, the experiments lane or the consent sender was still
  finishing, no longer returns that deadline from every later `Close`. A later
  call, or one that was waiting for it, waits again within its own context and
  reports the teardown's outcome.
  A deadline that cut the final flush stays the verdict.
- Terminal experiment withdrawals now clear a restored ingest retry deadline
  when no restored resend work remains and the worker holds only fresh events
  or no batch. Events queued before withdrawal can publish automatically
  without inheriting the withdrawn Retry-After; a current-launch publish
  failure still paces a held batch.
- Consent-denial queue drains now report discarded experiment sequences to
  the worker's liveness bookkeeping. Retired fact keys can be pruned after the
  held batch settles without waiting for another experiment fact; an earlier
  worker-held fact still keeps its key live.
- The opt-in disk spool now retains the client's unsealed experiment exposure
  and outcome applications with their original IDs and clocks. Atomic sealing,
  drop-time capture recovery, current-launch age/consent gates and withdrawal
  cleanup keep a restart from losing or replaying both forms. Memory-only
  clients and per-player handles retain their existing durability boundary.
  Capacity eviction and retry-age expiry settle a local application's stored and
  owed forms once, with per-kind diagnostics; later sweeps cannot re-admit it.
  Canonical-subject save failures hold durable admission until the same subject
  is saved. Cold restoration retains the sanitized entry, and point-application
  consent diagnostics include worker discards after blocking dispatch.
  Retained applications restore under their recorded subject after a remint, and
  load-time retention losses increment exposure/outcome diagnostics once.
- Incomplete sealed-fact scope stays retryable; apply budgets rotate across
  pending experiments. Withdrawn apply answers cannot change newer plane state,
  queued point-application consent drops count once, and outcome-ID mint
  failures increment their per-kind diagnostic counter.
- Restored client-id experiment assignments and sealed facts wait for a fresh
  host age/consent decision on every launch. Offline restored serving no longer
  substitutes for that decision, including after an interrupted fetch or failed
  state write. Pending non-adult fetches quarantine their facts; ordinary
  analytics and synthetic assignments remain available.
- Host age declarations reserve fetch order at the call boundary. Plane-wide
  authorization refusals bypass per-experiment response fences, and a fact key
  must reach durable state before its fact enters the analytics pipeline.

### Removed

- The opt-in disk spool no longer reads the single-object `spool.json` layout
  that earlier pre-release builds wrote. The SDK writes only the line format (a
  header, then one record per line); a file in any other layout is discarded at
  load and the spool starts clean, as with any record this build does not write.
- A persisted consent record without a decision stamp no longer yields to any
  stamped receipt at reload. Every build writes the stamp, so such a record is
  damaged rather than old: like a record whose stamp cannot be ordered, it is
  kept as recorded until the next decision.
- The consent-receipt outbox no longer trims a `consent-outbox.json` holding
  more than 32 receipts when it loads. Every save caps the record at 32, so
  only a different writer could leave a larger one; such a record now loads
  as written and the next save applies the cap, counting its evictions in
  `Stats.ConsentOutboxEvicted` then.
- The local 2048-byte event size check no longer exempts experiment exposure
  and outcome facts at schema version 1. The SDK emits its experiment facts
  only at schema version 2 and refuses those names from the host, so no event
  it builds can take the exemption; the check is now the trimmed byte length
  alone.
- Remote config no longer serves a response body without a `values` member as
  the configuration map. The config endpoint always answers with the
  `{"version", "values"}` wrapper, so such a body is now `malformed_response`,
  like a `values` member that is not an object. Cached records, which hold the
  served body verbatim, follow the same rule.

## v0.10.0 — 2026-10-15 — scoped config retries and terminal closure

- Remote-config retry policy changes from `v0.9.0`: only a positive server
  `Retry-After` on `429`/`5xx` creates a retry window, independently per
  identified or identifier-free request scope. Removes client-wide local
  backoff and the one-second floor for missing/non-positive hints.
  Terminal responses keep their scope closed across explicit transient
  refetches and fenced successes until an installed valid response (fresh or
  304-revalidated), or a new client/session. A success in another consent
  scope does not reopen the closed scope. Retains `408` classification,
  HTTP-date parsing, the 24-hour hint cap and caller cancellation.
- Updates release pins and the SDK identity header to `go/0.10.0`.

## v0.9.0 — 2026-10-15 — per-event schema version

- Adds optional `Event.SchemaVersion *int` to `Track` and `Enqueue`: nil
  retains version 1; explicit values must be 1..65535. Invalid values return
  `ErrSchemaVersionInvalid` (`schema_version_invalid`). Intake snapshots the
  selected value for wire-size checks, retries and newly written spool records.
  Adds the exact `event_schema_version` capability; SDK-owned facts keep their versions.
- Updates release pins and the SDK identity header to `go/0.9.0`.

## v0.8.1 — 2026-10-14 — retire the superseded pre-alpha line

- Retracts `v0.1.0` through `v0.1.2`, the superseded pre-alpha line, without
  changing the public API or its behavior.
- Updates release pins and the SDK identity header to `go/0.8.1`.

## v0.8.0 — 2026-10-14 — scope keys and explicit consent outcomes

- Analytics configuration uses `WorkspaceKey`, `AppKey` and `EnvironmentKey`
  for literal scope keys. Ordinary event envelopes send `workspace_key`,
  `app_key` and `environment_key` at their existing schema major. Existing
  queued bytes and signed experiment facts retain their exact encodings.
  The example environment variables are `SHARDPILOT_WORKSPACE_KEY`,
  `SHARDPILOT_APP_KEY` and `SHARDPILOT_ENVIRONMENT_KEY`.

| Previous analytics setting | Current setting |
| --- | --- |
| `Config.WorkspaceID` | `Config.WorkspaceKey` |
| `Config.AppID` | `Config.AppKey` |
| `Config.EnvironmentID` | `Config.EnvironmentKey` |

- Crash events and client defaults use `AppInfo.Key` and emit `app.key`.
  Replace `AppInfo.ID` with `AppInfo.Key` and the crash example host variable
  `SHARDPILOT_APP_ID` with `SHARDPILOT_APP_KEY`. There is no old-name alias
  or dual wire spelling. Crash, session, module, debug and build identifiers
  retain their existing contracts; credential scope remains authoritative.

- One process can serve experiments to many players. `ExperimentSubject`
  opens a handle for one player's `spcid_` subject and analytics identity;
  its `Fetch`, `Variant`, `VariantPayload`, `Apply`, `SetConsent` and `Close`
  keep assignments per handle, in memory, and never fall back to the client's
  own subject or `Config.AnonymousID`. A handle acts only while that player's
  consent is granted and the client's consent admits the experiment plane.
  New `ErrInvalidExperimentSubject`. A handle records outcomes with
  `TrackOutcome` and declares an age with `FetchWithAgeBand`; a non-adult
  declaration and an age refusal withdraw what the handle owes for the
  experiment, its facts not yet sent included, as on the client.
- `Close` stays within its context while a subject handle is delivering: a
  handle's delivery pass waits for its turn only as long as its caller's
  context allows, and `Close` passes its context to every handle sweep. What a
  handle still owes is counted at close, as before.
- An event that could not be encoded at intake is measured against the
  2048-byte cap when its batch builds it: over the cap, that member alone is
  dropped and counted in `Stats.Dropped`, and never sent.
- Every request now carries `X-ShardPilot-SDK: go/<version>` (event batches,
  consent, remote config, the experiment routes and crash ingest). The version
  is a constant in code, which a test holds to the README's latest-tag claim.

- Assignment, exposure apply, and outcome apply requests use the public
  `/api/cp/v1/runtime/experiments/` routes on `AppURL`.
- Configuration and experiment responses use exact stable error codes, ignore
  unknown members, and accept valid read/sealed-apply bodies throughout 2xx.
  Unknown assignment reasons or units become not assigned with reason `unknown`.
  Terminal config responses close getters; an unpublished config clears its cache.
  Config retries use both Retry-After forms or exponential backoff with jitter.
  Apply conflicts drop the fact and schedule a newer assignment fetch, including
  when the cached assignment was removed. Code-based decisions require a server
  that publishes the structured error envelope.

- Batch, consent, and crash writes settle on every HTTP 2xx, including an
  empty, malformed, truncated, or oversized response body. Unparsed successes
  emit a diagnostic and increment `Stats.UnparsedBatchResponses`,
  `Stats.UnparsedConsentResponses`, or `crash.Client.UnparsedResponses()`;
  partially decoded outcomes are discarded. Unreadable spool successes settle
  without incrementing `Stats.SpoolResent`. Unknown response members remain
  accepted. These transports refuse redirects without modifying an injected
  HTTP client, classify 408, 429 and 5xx as retryable, and read bounded error
  envelopes. Ordinary consent stays single-shot; automatic receipt retries
  remain with the opt-in `ConsentFloor` outbox.
- Crash retries use exponential backoff with jitter when there is no usable
  `Retry-After`. Exact structured `kind_not_enabled` on crash 400/404 also
  retries within the existing call budget, preserving the original encoded
  report, ID and clocks. The header is honored on this exception and on 429/5xx,
  in either standard form with a 24-hour cap. Caller cancellation still
  interrupts the wait; exhausting the call budget returns its failure.
- Remove the retired `EventStatusObserved` constant. Unrecognized per-event
  status strings are retained for diagnostics without resending the event.

- Reject `RemoteConfigAttributesEnabled` unless `RemoteConfigEnabled` is also
  enabled; attributes cannot operate without the remote-config client.

- Events over the ingest per-event cap are refused locally. `Track`,
  `Enqueue` and the SDK's own experiment facts encode each event once at
  intake; when that JSON, with surrounding whitespace trimmed, is longer
  than 2048 bytes they return `ErrEventTooLarge` (`event_too_large`), count
  one drop and send nothing. An oversize experiment fact leaves the owed
  queue and is counted under `event_too_large` in
  `Stats.ExperimentExposureDrops` or `Stats.ExperimentOutcomeDrops`, not in
  `Stats.Dropped`. An event of exactly 2048 bytes is admitted, and
  retired experiment facts keep the ingest exemption. The intake bytes are
  the bytes sent, spooled and retried: a nested `Props` or `Context` value
  changed after the call no longer reaches the wire. An event that cannot be
  encoded at intake keeps the existing per-member isolation at publish.

- Consent receipts carry the actor `kind`, chosen by one consent actor rule.
  A client source sends `AnonymousID` as `anon`: its `UserID` is
  self-asserted and never a consent key, so a client configured with both
  IDs now records consent for the anonymous ID. A server or backend source
  sends `UserID` as `user_verified`, else `AnonymousID` as `anon`. A client
  source with a `UserID` and no `AnonymousID` refuses grants with
  `ErrInvalidConsentIdentity`; its denial applies locally with the
  `consent_actor_invalid` warning and no receipt. Under `ConsentFloor` the
  same rule scopes retained receipts, the persisted decision, the event
  actor check and spool eligibility: on a client source an event that
  overrides only `UserID` keeps the consent actor, and the SDK's own
  experiment facts are covered by the anonymous-scoped decision. A stored
  receipt without a valid kind is malformed.

### Migration from `v0.7.2-alpha`

| Previous configuration | Current configuration |
|---|---|
| `Config.Token` | `ServiceToken` for server/backend ingest; `PublishableKey` for client ingest. Static JWT configuration is refused. |
| `Config.APIKey` | `PublishableKey` for app requests. |
| `Config.RemoteConfigURL` | `AppURL`, plus explicit `RemoteConfigEnabled` for configuration fetches. Experiments retain their own switch. |
| `crash.ClientOptions.APIKey` | `CrashKey` |
| `crash.ClientOptions.IngestURL` | `CrashURL` |
| `crash.ClientOptions.Source` | `CrashComponent`; the former alias is removed. |
| `crash.ClientOptions.RetryBackoff` | `RetryBaseDelay` |

No compatibility aliases are provided. Example environment variables name the
credential purpose (`SHARDPILOT_SERVICE_TOKEN`, `SHARDPILOT_PUBLISHABLE_KEY`,
`SHARDPILOT_CRASH_KEY`) and app/crash origins (`SHARDPILOT_APP_URL`,
`SHARDPILOT_CRASH_URL`). Scope configuration and wire names are unchanged.

- Analytics retries retain events for up to seven days from SDK intake,
  independently of host timestamps. A potentially accepted request without a
  definitive response starts a durable 15-minute retry window; definite
  offline failures do not. Expiry preserves the original envelope in an
  `expired` dead letter and increments `SpoolExpired`, including live retries
  with disk spooling disabled. Older spool records without local clock metadata
  expire on reload. Deduplication remains best effort.

- Caller event IDs must be UUID versions 4, 5 or 7 and are normalized to
  lowercase before queueing or delivery. Malformed values return `ErrInvalidEventID` locally,
  with one drop and a diagnostic. This also applies to typed purchase/economy
  IDs; use stable UUIDs for receipt or ledger retries. Omitted IDs now use
  UUIDv7 through the shared generator.

- Remote config remains available without granted consent through the
  identifier-free workspace/environment route. Only granted requests carry
  the configured anonymous ID; non-granted requests also omit targeting
  attributes. Anonymous and identified cache records and validators have
  separate scopes, including startup reload and responses arriving after a
  consent change. Existing getters retain their last served snapshot until
  a later successful fetch replaces it.

- Both consent setters accept optional per-call `ConsentNotice` provenance.
  A valid tuple follows its receipt through retry and durable reload. Invalid
  metadata cannot block a denial: the tuple is omitted and the result includes
  `consent_notice_invalid` along with other warnings. Grants with invalid notice
  metadata are refused with `ErrInvalidConsentNotice`, without state or receipt
  changes. Omitted arguments preserve behavior; update setter method-value
  adapters for the variadic `...ConsentNotice` parameter. Notice text is never
  part of this carrier. Locale validation enforces RFC 5646 syntax and
  case-insensitive variant and extension-singleton uniqueness; extension values
  and private-use subtags may repeat. Other locale validity remains server-side,
  with no registry lookup or normalization of the host's spelling.

- Durable notice decoding preserves field presence. Explicit empty/null,
  partial, ill-typed and invalid stored tuples cannot become legacy receipts.
  A denial sends without the tuple and diagnoses `consent_notice_invalid`;
  a malformed grant never dispatches and is removed under the existing durable
  rejection-evidence rules. Recorded denials remain honored; an unprovable
  grant stays Unknown until a fresh explicit decision. Persistence diagnostics
  take precedence. No server-confirmed consent history is introduced.

- Both analytics consent setters now return `(ConsentResult, error)`. Nil error
  means the local decision applied; `Warnings` identifies unfinished record,
  receipt or purge work. Denial with an invalid actor applies locally with
  `consent_actor_invalid` and sends no receipt; an invalid-actor grant is refused.
  Grants wait for prior purge debt to settle, and shutdown/uninitialized calls
  are refused without applying a decision. Ordinary denial under forced-minor
  consent succeeds as a no-op, preserving the state, record and owed work with
  no new receipt. Ordinary grants remain refused after purge recovery and a
  restart with `SpoolDir`; the existing persisted state spelling is unchanged.

  | Previous call | Migration |
  |---|---|
  | `client.SetConsent(granted)` | Read `result, err := client.SetConsent(granted)`; handle refusal before inspecting `result.Warnings`. |
  | `err := client.SetConsentDecision(decision)` | Use `result, err := client.SetConsentDecision(decision)` and inspect `result.Warnings` after a nil error. |

- Rename the analytics consent getter to `Client.ConsentState()`, returning the
  existing `ConsentState` named string. All four values and read-only behavior
  are unchanged; a zero-value client reports `unknown`. Remove `Client.Consent()`
  with no compatibility alias.

- Keep every valid non-fatal crash report by default, including the first report
  from each client. Previously the default sent only every tenth call and
  returned `nil` for the dropped calls. Explicit custom samplers remain opt-in,
  fatal reports still bypass sampling, and the existing built-in wire rate is
  now `non_fatal_sample_one_in: 1`. Review expected report volume when upgrading.

- The experimental `pkg/consentpolicy` package is now internal. Its parser,
  restrictive verifier, tests and fixtures are unchanged; it no longer adds a
  supported public plan API. Root analytics consent behavior is unchanged.

  | Previous API | Migration |
  |---|---|
  | `github.com/shardpilot/shardpilot-go/pkg/consentpolicy` | Remove the experimental import before upgrading. There is no public replacement in this release; do not bypass retained admission restrictions or replace a refusal with permission. |

- `Track` and `Enqueue` now refuse the documented reserved names before delivery,
  count each refusal once in `Stats.Dropped`, and expose `ErrReservedEventName`
  (`reserved_event_name`). Empty/ASCII-whitespace-only names expose
  `ErrEventNameRequired` (`event_name_required`); both match `ErrInvalidEvent`.
  Name admission and wire encoding share ASCII-only whitespace trimming, so an
  admitted Unicode-wrapped name is not rewritten into a reserved name later.
  Existing lifecycle/consent precedence and typed experiment producers remain.
  The evidence example now uses ordinary screen-view events.

- Schema-revision declaration is now opt-in. Only an explicit, nonblank
  `Config.SchemaRevision` sends the batch header; default clients send none.
- Add `Supports(key string) bool` for the five documented capabilities. The
  query works before initialization and rejects unknown or non-exact keys.
- Describe consent-policy jurisdiction estimates in neutral terms while
  retaining restrictive defaults.

- Crash reports and explicit module platforms now use the same twelve canonical
  platform values as analytics. Aliases are normalized, including `darwin` to
  `macos` and the crash runtime alias `js` to `web`; empty or unmapped crash
  values become `other`. Analytics host-alias behavior is unchanged.
  Omitted module values inherit the crash platform at ingest. Unmapped host input
  produces one warning per crash client without logging or retaining the raw value.
  Automatic panic capture and `SanitizeEvent` use the same normalization. Custom
  crash platform slugs therefore become `other`; use `OS.Name` for the OS name.

- Crash reports send the component slug as `component`; the retired crash wire
  member `source` is never emitted. `ClientOptions.CrashComponent` supplies the
  client-wide default; `Event.Source` overrides it for an individual event.

- Analytics `Platform` now preserves `tvos`, `ps4`, `ps5`, `xbox`, `switch` and `other`. Empty or unmapped values are sent as `other`; previously they were omitted. Supported host aliases keep their existing mappings. Explicit unmapped values still produce bounded, once-per-value logger warnings.

- `pkg/consentpolicy`: a plan may now carry the resolver's optional **advisory part**, and `ParsePlan` reads it as `Plan.Advisory` instead of refusing the whole plan as carrying an unknown key. Before, any response that included it was unreadable. The advisory is a non-binding estimate for the connection's jurisdiction. The resolver serves it only when a client SDK asked for it with `advisory: true` and the workspace accepted the advisory terms; this package sends no request. It is validated against the same closed contract as the rest of the plan:
  - `jurisdiction` and `row_id` are a two-letter code or `OTHER`;
  - `estimate` is `SOFT_OPT_OUT`, `STRICT_OPT_IN` or null, and always null for `OTHER`;
  - `row_status` is `COUNSEL_PENDING` and `row_basis` is `ai_draft`;
  - `advisory_basis` is non-empty, at most 2048 bytes and free of control characters;
  - `matrix` carries a 40-character commit, a 64-character SHA-256 and a calendar date;
  - `resolved_by` is `server_country` or `unknown`, and `unknown` means `OTHER`.

  An advisory that is `null`, carries an unknown member, or appears on a refusal makes the plan unreadable, like any other malformed member. It **never changes the regime** or any other answer a `Decision` gives, and `Prepare` still uses no plan in this release. The estimate has its own type, `AdvisoryEstimate`, so it cannot be passed where a `Regime` is expected without an explicit conversion.

### Migration from `v0.7.2-alpha`

| Previous API | Replacement |
|---|---|
| `Client.Consent()` | Call `Client.ConsentState()`; the result type and state values are unchanged. |
| `Config.DisableSchemaRevision` | Remove it. Leave `Config.SchemaRevision` empty to send no declaration. |
| `DefaultSchemaRevision` | Removed. A writer that opts in supplies its deployed schema's revision explicitly. |
| Implicit schema header on every batch | Set `Config.SchemaRevision` only when the writer is released with that schema. |
| Direct `Track`/`Enqueue` of reserved names | Remove those calls; use the experiment API for experiment facts. There is no new session/ad-revenue producer in this release. |
| Unicode whitespace trimmed from event names | Only ASCII whitespace is trimmed; choose the intended ordinary event name explicitly. |

No aliases are provided for the removed symbols. Tagging and publication
follow the merged release PR.

## v0.7.2-alpha — 2026-10-02

- A non-adult age declaration no longer leaves the experiment served while its fetch is unanswered ([#138](https://github.com/shardpilot/shardpilot-go/issues/138)). When a host fetch declares an age other than exactly `adult` (under either spelling, `age_band` or `custom_attribute_age_band`), the experiment stops serving at once: `ExperimentVariant` and `ExperimentVariantPayload` return nothing, `ApplyExperimentVariant` and `TrackExperimentExposure` record nothing, and `TrackExperimentOutcome` returns `ErrExperimentNoAssignment`. The automatic revalidation no longer re-sends the earlier declaration for it, and an assignment answer to a fetch sent before the declaration is not handed to its caller. The server's answer to the declaration then governs, as before: `age_ineligible` withdraws the owed applications, `kill_switch` keeps them. If the fetch ends without an answer (a `5xx`, a timeout, a `401`/`403`, a consent refusal), the declaration is treated as the `age_ineligible` refusal it would receive: the cached assignment is dropped from memory and the durable cache, the owed applications and their facts are withdrawn (counted `age_ineligible`), and no answer to a fetch sent before the declaration can reinstall it. Before, the adult assignment kept being served and recorded, and the next revalidation declared `adult` again. A later `adult` declaration is decided by its own fetch, and a re-admitted assignment is a new application with a new `exposure_id`. A fetch without an age declaration changes nothing, and a synthetic-subject assignment, which has no age gate, is left serving as before.
- An `age_ineligible` refusal now withdraws what the refused subject still owes for that experiment, instead of delivering it: the owed exposures and outcomes (counted in `Stats.ExperimentExposureDrops` / `Stats.ExperimentOutcomeDrops` as the new reason `age_ineligible`), their sealed facts already queued, held for a retry or spooled, and the application a new outcome would follow — `TrackExperimentOutcome` now refuses outcomes for that experiment (`ErrExperimentNoAssignment` while nothing is served) until a new assignment is applied. The refusal writes no durable copy of those facts, and a copy spooled before it is not replayed after a restart. It applies to the explicit fetch, the automatic revalidation, and the exposure and outcome apply requests, which now treat a `409` `{"error":"not_assigned","reason":"age_ineligible"}` as the same refusal and also stop serving the assignment. Other experiments and other subjects are unaffected, and a fact already on the wire when the refusal lands is not re-sent. `kill_switch`, `targeting_unmatched` and traffic-gate verdicts keep delivering the owed applications, and any other apply-route `4xx` still drops only that application (`apply_refused`).

- An `age_ineligible` refusal now also withdraws the subject's facts that carry an older subject fact key: one of an earlier published version, which the platform rotates on every republish, and one the apply endpoint minted for an assignment that carried none ([#138](https://github.com/shardpilot/shardpilot-go/issues/138), [#145](https://github.com/shardpilot/shardpilot-go/issues/145)). Before, such facts were delivered once they had left the owed records, in the same process and after a restart. The SDK keeps those keys per experiment in a new `fact_key_history` member of the durable experiments record under `SpoolDir` (in memory without one) while a fact under them is still owed, queued, held for a retry or spooled, and drops each key within about a second of its last fact being delivered, dropped or withdrawn; facts restored from the spool after a restart are matched too. An apply answer carrying a minted key is kept only once that key is written to the record: while the record cannot be written, the application stays owed and is re-sent on the next cycle. The per-experiment record of age refusals the SDK keeps in memory is now bounded by the same rule. A record written by an earlier version loads with an empty history, and an earlier version ignores the member and drops it on its next write. A kill switch still delivers the owed applications.

- Documentation: the Experiments section of the README now states that the experiments state follows the existing one-client-per-`SpoolDir` rule, and what two clients sharing a `SpoolDir` do not coordinate: an age refusal on one withdraws nothing the other holds in memory, and one client's `fact_key_history` can drop a key the other's facts still carry.

## v0.7.1-alpha — 2026-09-29

- A client-id experiment assignment cached without an age declaration is no longer restored after a restart. This includes every assignment `v0.6.x` persisted. It serves nothing, and records no exposure, until the next fetch, which carries the current declaration, decides it. Before, such an assignment was served until its first revalidation, about 300 s later, which the platform now refuses with `age_ineligible`. Assignments cached with a declaration, and synthetic-subject assignments, restore as before. ([#141](https://github.com/shardpilot/shardpilot-go/issues/141))

## v0.7.0-alpha — 2026-09-28

**BREAKING:** experiment fetches and getters no longer record an exposure. Apply the variant when the application uses it, then record outcomes against that application. Exposure and outcome facts are sealed by the platform and delivered asynchronously.

- Experiment assignment now recognizes `age_ineligible` as an authoritative refusal, preserves its `Reason`, and drops the cached assignment instead of retaining it as a malformed-response transient. Unknown reasons remain malformed. Added `ExperimentAgeBand` and `FetchExperimentAssignmentWithAgeBand` for the exact `unknown`, `under_threshold`, and `adult` declarations; invalid or conflicting canonical declarations return `ErrInvalidExperimentAgeBand`. The legacy fetch remains undeclared by default. Experiment requests preserve both age spellings without trimming a refusal into `adult` or losing it at the attribute cap; oversized declarations become `unknown`. Consent and server gates still apply.

- **Behaviour change — an outcome now requires `ApplyExperimentVariant` first, and is sealed by the platform.** `TrackExperimentOutcome` no longer builds the fact itself: it keeps the outcome owed, and the background lane sends it to the platform's outcome apply endpoint (the application it follows, plus a random `outcome_id`, `occurred_at`, the key and the value) and posts the sealed fact it answers with, verbatim with its `attestation_seal`. Recording is not synchronous, and `TrackExperimentOutcome` no longer reports `ErrQueueFull`. An outcome follows the session's most recent application of the experiment: with none, the call returns the new `ErrExperimentNotApplied` (or `ErrExperimentNoAssignment` when nothing is served). After a revalidation installs a newer version, outcomes keep following the older application until the host applies the newer one, and they still follow the last application after the assignment is dropped. Refused at the call with `ErrInvalidExperimentFact`: a value that is not an integer of magnitude at most 2^53 (fractional values are refused until the platform seals decimals); a key outside 1–128 of `A–Z a–z 0–9 . _ : -`, or an IP address; an outcome earlier than its application. Outcomes share the experiment's bounded owed queue, and every outcome the SDK drops before it reaches the analytics queue is counted in the new `Stats.ExperimentOutcomeDrops` by the same reasons as exposures (a queued one a consent denial clears is counted in `Stats.Dropped`, like any queued event). A consent withdrawal discards owed outcomes (counted `consent_withdrawn`) and never re-arms them.
- **Exposures are sealed by the platform before they are posted.** An application (`ApplyExperimentVariant`, or `TrackExperimentExposure`) is now sent by the background lane to the platform's exposure apply endpoint on the assignment host, with the same `APIKey`; the SDK posts the sealed fact it answers with — verbatim, with its `attestation_seal` — instead of building the fact itself. **Recording is not synchronous:** neither call touches the network; the fact reaches the analytics queue within about a second (the lane revalidates first and sends at most 8 applications per cycle), and `Close` makes one pass, bounded by its context, over what is still unsealed — stopping at the first refusal that keeps an application owed; the rest is counted `unsealed_at_close`. Each application carries a random `exposure_id` (the fact id is derived from it, so a retried or re-armed application collapses as a duplicate); the SDK-derived exposure event id is retired. The apply request is gated by consent like an assignment fetch, and a real-subjects-disabled answer from it withdraws exactly as on the assignment route. `TrackExperimentExposure` no longer reports `ErrQueueFull` — it only accepts the application — and an assignment that cannot be recorded (no serving state, not a `client_id` assignment, or no `AnonymousID`) is still served and counted. New `Stats.ExperimentExposureDrops` counts every application the SDK drops before it reaches the analytics queue, by reason (`not_recordable`, `owed_bound_exceeded`, `apply_refused`, `real_subjects_disabled`, `foreign_scope`, `unsealed_at_close`, `undelivered_at_close`, `consent_withdrawn`). Until the platform enables the apply endpoint, applications cannot be sealed and are counted at `Close`.
- **Behaviour change — exposure is recorded only by `ApplyExperimentVariant`.** From this version, fetching an assignment, a revalidation, a cache restore and the getters `ExperimentVariant` / `ExperimentVariantPayload` record **no** exposure. Call the new `ApplyExperimentVariant(key)` at the point your code acts on the variant: it returns `(variant, payload)` — the same variant as `ExperimentVariant` and a copy of its payload, both from the entry it records — and records the exposure, once per (experiment, version, subject) per client instance. An integrator who relied on the fetch recording the exposure must add this call, or no exposure is recorded. `TrackExperimentExposure` keeps its re-arm meaning; called before any application, it records that application. After a consent denial and re-grant, only the exposures of assignments this instance applied are re-armed.
- An experiment assignment keeps the serving state its fetch returned (`served_revision`, `served_kill_gate`, `served_at`) with the cached assignment, in memory and in the durable cache under `SpoolDir`. The exposure and outcome apply requests carry that state so the platform can validate the application against the assignment that was served. Value serving is unchanged: a response without the three members, or with any of them ill-typed, keeps serving the assignment without the pin. `served_at` is stored in UTC.
- Crash reports carry an SDK-owned `fatal` flag and, for non-fatal reports admitted by the built-in sampler, `non_fatal_sample_one_in`. Custom sampler rates remain unknown and are omitted. The public `crash.Event` is unchanged; each admitted wire body is encoded once and retried byte-for-byte. Default non-fatal sampling remains 1-in-10.

### Migration from `v0.6.4-alpha`

1. Call `ApplyExperimentVariant(key)` at the point your application acts on a variant, and use the returned variant and payload together. Fetches, revalidation, cache reloads and `ExperimentVariant` / `ExperimentVariantPayload` do not record exposure. `TrackExperimentExposure` remains the explicit way to record an additional application.
2. Call `TrackExperimentOutcome` only after applying the experiment in this client instance. Without an application it returns `ErrExperimentNotApplied` (or `ErrExperimentNoAssignment` when nothing is served). Outcomes follow the most recent application until another is applied; the background lane sends them to the platform for sealing before analytics delivery. Use integer values of magnitude at most 2^53, observe the drop counters, and keep bounded `Close(ctx)` on shutdown.
3. Pass the game's declared age through `FetchExperimentAssignmentWithAgeBand`: `ExperimentAgeBandUnknown`, `ExperimentAgeBandUnderThreshold`, or `ExperimentAgeBandAdult`. Do not infer adulthood from missing information. An omitted or non-adult declaration yields `Reason == "age_ineligible"`, an authoritative refusal that drops the assignment cache and needs no transient retry. The declaration is not age verification and does not override consent or forced-minor restrictions; every present age spelling must say exactly `adult` for admission.

## v0.6.4-alpha — 2026-09-21 — BREAKING: consent-policy wire contract and caller API

- Release the `pkg/consentpolicy` changes in [#117](https://github.com/shardpilot/shardpilot-go/pull/117), merged as `04e0b0a065ba8c3e0057ee906656dbbb898f6430`. Callers of the withdrawn API from `v0.6.3-alpha` must migrate before upgrading.
- Read the resolver's nested `flags` and lower-case flag values (`off`, `denied`, `minimised`); `regime` remains upper case. All required contract keys must be present at every depth; the top-level `reason` appears only on a refusal. Only `signature` may be null: the initial contract sends `signature: null`, including on refusals. `operation_blocks` is a required array inside `flags`, with `[]` for no entries. Version strings now accept the contract's `strict-fallback/1` spelling.
  Separately, `signals_used[].reason` is required whenever a signal is unavailable, even in a resolved plan, and uses the closed vocabulary `source_not_permitted`, `source_unavailable`, or `not_enabled_in_release`.
- Recognize a refusal by the top-level `reason`, before comparing its empty scope tuple with the caller's scope; return `ReasonResolverRefused` instead of misreporting it as a scope mismatch. HTTP status alone is not the discriminator. Known empty operation lists retain a non-nil empty slice; an unused plan still returns `(nil, false)` from `OperationBlocks()` and blocks every operation through `OperationBlocked()`.
- **STRICT means ask**, with the optional-analytics choice defaulted off and an explicit grant required. A grant under a fallback remains valid. The policy decision is not an ingest authorization: the host still combines it with the scoped actor's choices, retained floors, age evidence and its admission rules. The package does not fetch a plan or change analytics consent.
- Vendor the resolver's golden bodies in wire and indented review forms. `TestTheReviewFormsCompactToTheWireBytes` removes only insignificant whitespace outside strings and requires byte equality; omission and whitespace scenes exercise the recorded nested keys and both representations.

### Migration from `v0.6.3-alpha`

1. Replace flat plan flags with `Plan.Flags`, use the lower-case constants, and pass the complete resolver body, including `signature: null` and `flags.operation_blocks: []`; stop supplying the withdrawn `age_band`, `prohibited_purposes` and `server_analytics_objection_required` fields.
2. Replace `OptionalProcessingClosed()` / `AnalyticsClosed()` with `AnalyticsChoiceDefault()` and `ExplicitGrantRequired()` when presenting the choice; replace `CrashClosed()` with `CrashProfileOffered()` and read `ServerAnalytics()` instead of `ServerAnalyticsBasis()`.
3. Remove calls to `ProhibitedPurposes()` / `PurposeProhibited()` and the old objection requirement; these have no replacement in this contract. Keep host admission checks, and use `OperationBlocked()` or the `known` result of `OperationBlocks()` for operation restrictions; a fallback never supplies a known empty restriction list.

### Known limits

- `SOFT_OPT_OUT` and non-empty `operation_blocks` are unreachable with the resolver's first release. Parser support is not evidence that either can be issued by that release.
- There is no signature verification yet. `Prepare` uses no plan, including a well-formed unsigned plan: `PlanUsed()` stays false, the analytics choice defaults off with an explicit grant required, no crash profile is offered, server analytics is denied, child rules apply and every operation reports blocked. Asking for a choice does not override an operation block or independently authorize ingestion.
- JSON escape-level unpaired surrogates and out-of-range RFC 3339 zone offsets retain the validation limits recorded in `v0.6.3-alpha`; rejecting them remains required before a later verifier can use authenticated plans.

## v0.6.3-alpha — 2026-09-18 — consent-regime plan verifier (release 1), unsigned plans never used

- `v0.6.2-alpha` was tagged on 2026-09-18 without a release entry; this section covers both tags, including the SDK evidence sender, controlled-crash rehearsal (#114), typed purchase/economy events, rejection history, compression, retry/flush pacing and consent/spool repairs since `v0.6.1-alpha`.
- Add `pkg/consentpolicy` (#115) with a fail-closed release-1 posture: no plan is authenticated or used, including an unsigned plan; `PlanUsed()` is false, every lane is closed, every purpose is prohibited and every operation is blocked. Plan-text validation still checks raw UTF-8, exact-case unique keys, EOF and required-scalar presence before reporting the refusal.
- Recorded validation limits: JSON escape-level unpaired surrogates are replaced by `encoding/json`, and out-of-range RFC 3339 zone offsets are normalized by `time.Parse`. Neither changes a decision while no plan is used; rejecting both is required of the release-2 verifier before it can use authenticated plans.

- Retain per-event batch rejections in a configurable in-memory ring (default
  64 entries) exposed through concurrent-safe `Client.Rejections()` copies.
  Parsed `202` responses keep the existing nil `Track`/`Flush` error contract;
  rejection history, cumulative counters and `Snapshot().LastError` make
  partial rejection inspectable. A configured observer or logger handles
  diagnostics; otherwise bounded standard warnings are emitted. Terminal
  events leave the retry spool once. Rejections and counters are recorded before
  spool dead-letter hooks; warnings and batch observers follow settlement.
  See [Batch verdicts](README.md#batch-verdicts).

- **Typed resource verb: `TrackEconomyTx` / `EnqueueEconomyTx`.** An `EconomyTx`
  value builds the canonical `economy_tx` event — `direction` (`EconomySource` or
  `EconomySink`), `currency_type`, `reason` and a strictly positive integer
  `amount` required; `match_id` carried when supplied, omitted when empty;
  further properties carried through with the typed fields winning. The verb
  refuses an invalid transaction (`ErrInvalidEconomyTx`) and refuses outright on a
  client whose `Source` is not `backend` (`ErrBackendSourceRequired`), keeping the
  schema's backend pin. The schema's match-scoped rule is enforced before publishing:
  `match_reward` and `tower_upgrade` require `MatchID`, every other reason
  refuses one (`ErrInvalidEconomyTx`).OnBatchResult`.
  `EconomyTx.EventID` is the idempotency key, forwarded to `Event.ID`, so a
  redelivered ledger entry repeats the id the fact layer collapses on.

- **Typed monetization verb: `TrackPurchase` / `EnqueuePurchase`.** A `Purchase`
  value builds the canonical `purchase` event — `props.amount`, `props.currency`
  and `props.product` required, `sku` and `quantity` optional, further
  properties carried through with the typed fields winning. The verb refuses a
  purchase missing a required field or carrying a non-finite amount
  (`ErrInvalidPurchase`), and refuses outright on a client whose `Source` is not
  `backend` (`ErrBackendSourceRequired`) rather than rewriting the event's
  source: the schema pins `purchase` to the backend lane, and this SDK keeps
  that pin. Everything else — consent, queueing, delivery — is `Track`'s and
  `Enqueue`'s, unchanged. `Purchase.EventID` is the idempotency key,
  forwarded to `Event.ID`, so a redelivered receipt repeats the id the fact
  layer collapses on; `Currency` is upper-cased to the ISO 4217 canonical
  form. The quickstart and `examples/basic` use it.

- **Documentation cleanup.** No API, wire-format or behaviour change.

- **An unreadable consent outbox no longer resurrects a superseded grant
  (privacy fix).** The durable outbox is this SDK's only cross-restart
  witness to a DENIAL. Its reader treated a record it could not parse the
  same as a record that parsed and held nothing: file unreadable, over the
  read limit, corrupt, or written by an unknown version all returned "no
  receipts". When `consent.json` still held an older GRANT — the state the
  SDK produces on its own, because a denial whose spool purge fails leaves
  the record write owed while the deny receipt is already on disk — the
  denial became invisible and the stale grant was promoted to live state.
  Consent read back as granted and events published.

  The reader now distinguishes three states instead of two. A MISSING file
  is honestly empty and behaves exactly as before — a fresh install has
  expressed nothing, and reading absence as refusal would disable analytics
  for every new install. A file that EXISTS and cannot be understood is
  UNKNOWN, and a persisted grant is not promoted on the strength of a
  witness we cannot read: the floor starts undecided, which every publish
  gate already treats as closed, and the host records a fresh decision to
  proceed. This is not "denied" as a finding about the person — nothing was
  learned about them — it is "not entitled to act". Denials are honored
  regardless, as they always were.

  `Stats.ConsentOutboxUnreadable` is new and counts loads that found an
  unreadable record; it was previously impossible to see this in the field,
  because every outbox diagnostic reported a WRITE. `LastConsentError`
  surfaces `consent_outbox_unreadable` for the read itself and
  `consent_grant_unwitnessed` when a grant is held back because of it.

  "Could not be understood" includes records that parse but are not sound:
  a missing or `null` receipts list (this SDK always writes `[]`, so neither
  can come from a healthy writer), and any record with an entry the
  sanitizer rejected — a rejected entry is a hole in the trail, and a
  superseding denial is exactly what it might have been. Entries that DID
  survive are still honored, so a readable denial alongside a malformed
  entry still denies rather than falling back to undecided.

  **The consent RECORD's reader had the same defect, and it was worse.** It
  collapsed every failure — an unreadable file, an over-limit read,
  unparseable JSON, an unknown decision value — into the same answer as "no
  record", and the reload treats that as "no record at all", which makes a
  retained grant receipt apply UNCONDITIONALLY. That branch then HEALS, so
  the unreadable decision was OVERWRITTEN with a floor-proven grant: the
  denial was destroyed, not merely ignored. The record reader is now
  three-valued too, and a grant receipt is refused whenever EITHER witness is
  unreadable. A grant whose stamp alone is unorderable stays a deliberate
  discard, not an opaque failure — its decision was read, so it hides
  nothing and a readable trail may still decide.

  The conclusion is DURABLE, because withholding a grant only in memory is
  undone by ordinary housekeeping: the trail can be pruned clean underneath
  it and the next start would promote the grant this one refused. A withheld
  grant is marked `unwitnessed` on the decision RECORD. A fresh decision for
  THIS scope rewrites its record and clears the mark, which is the way back.

  The record is NOT per-scope, and an earlier draft of this entry claimed it
  was: `consent.json` is one file per `SpoolDir`, STAMPED with an actor
  digest rather than keyed by one, and overwritten whole. So a sibling
  scope's decision — a login that sets a `UserID`, a tenant switch, a second
  app — erases this scope's mark, while that sibling's own merging outbox
  save sanitizes the unreadable trail away at the same moment. Both
  witnesses disappear together, and the refused grant would be promoted and
  healed to disk. A record carrying a DIFFERENT digest is therefore treated
  as its own tombstone: it records nothing about this scope, and it cannot
  be ruled out that it replaced a mark, so a retained grant receipt is
  refused beside it. Denials are unaffected.

  Whether a grant may take effect is decided once at startup from all
  durable signals. Local promotion, trail-tail healing and the dispatch
  worker read that same verdict. Persist it regardless of the record's
  decision, including a denial, so receipt pruning cannot clear the
  withholding state. A fresh explicit decision clears it.

  The mark carries a STAMP — the newest decision time the trail showed when it
  was applied — and is an ordering question rather than a veto. Receipt-first
  persistence means a fresh
  decision's receipt lands durably before the record is rewritten, so a crash
  in that window leaves a marked record beside a clean, strictly newer receipt.
  An unconditional mark refuses that receipt forever and loses a decision that
  was already durable. Anything strictly newer than the stamp is provably a
  decision the mark could not have been about, and supersedes it.

  **An absent stamp reads as infinitely NEW.** Records written before this
  field existed carry none, and reading absence as infinitely OLD would let
  every retained receipt clear the mark — reopening the defect on every
  upgraded client at once. Unstamped marks therefore keep behaving exactly as
  before: they block, and only a fresh decision clears them. The field is
  additive at the SAME record version, deliberately: a version bump would make
  existing records unreadable, and unreadable means unusable, which would
  withhold every persisted grant in the fleet on upgrade. An older build
  reading a newer record ignores the unknown key and sees the boolean alone —
  strictly more blocking, so safe in the direction that matters. This is local
  SDK state on the device's own disk; it is not part of any wire contract.

  Comparing stamps across restarts uses the device clock, so a backward jump
  yields a decision that is genuinely newer but does not compare newer, and the
  mark STICKS until the host records another decision. That is the safe
  direction and it is chosen rather than overlooked.

  Two reads also stopped treating a DANGLING SYMLINK as an absent file: `Open`
  returns ENOENT for both, but a dangling link leaves a directory entry
  pointing at a witness that cannot be read, and only `Lstat` separates them.

  The mark is honoured at every point a grant is trusted, because guarding
  one path and not another guards nothing: a retained grant receipt cannot
  override — and so heal away — a marked record; the ordinary state-only
  loader refuses a marked grant, so disabling `ConsentFloor` on a later run
  cannot turn an explicit "unprovable" back into authorization for the
  floor-off spool path (the full-info loader still returns it, because the
  floor must see the mark to withhold and to recover); and if the mark itself
  cannot be written, maintenance rewrites are held so the unreadable bytes
  survive as the remaining evidence rather than being sanitized away before
  the mark lands, while a FRESH explicit decision still writes through and
  lifts the hold — it is newer than anything the unreadable bytes could have
  held, and without that carve-out the documented recovery does not exist.

  A grant recovered from an unprovable trail is also held from the WIRE, not
  just from local state: dispatching it would leave the server granted for an
  actor whose rejected entry may be the very denial that made the trail
  unusable, and the server side outlives the device. It is deferred, not
  dropped — a fresh decision releases it. Denials are never held; sending a
  denial is the fail-closed direction.

  Finally, the mark is read out of the record BEFORE any other field can
  invalidate it, and the record's shape is checked before its identity. A
  damaged timestamp, an empty object, a JSON `null` or a missing
  `actor_digest` previously read as "some other scope's record" — honestly
  absent — which let a retained grant receipt apply unconditionally and heal
  over the file. Corruption anywhere in the record is not a way to launder a
  deliberate withholding.

  KNOWN RESIDUAL, named rather than left to be discovered: a DELETED outbox
  beside a persisted grant still promotes that grant. The file is not
  distinguishable from one that was never written, and refusing that
  combination would make every seeded or legacy proven grant start undecided
  and demand a fresh decision.

  Behaviour is unchanged for every other class of state: a corrupt cache or
  telemetry spool still means "start over", and a corrupt record still never
  crashes into the host.
- **Module `go` directive moves to 1.25 (was 1.24).** The source-compatibility
  baseline for SDK consumers rises with it: these releases require
  **Go 1.25+**. Already-published tags are unaffected — every tag from `v0.1.2`
  onward declares `go 1.24` in its own immutable `go.mod` and keeps requiring
  Go 1.24+, as it always did. CI's matrix moves to `1.25.x` (the baseline) and
  `1.27.x` (the current toolchain).

  Stated honestly, because the reason it was taken did not survive
  measurement: 1.25 was chosen for `testing/synctest`, expecting it to retire
  the SDK suite's real-time waits. It does not, on the suite as written. The
  root package spends 28.0s, of which only 6.55s is literal `time.Sleep`; the
  rest is genuine machinery — 21 test files stand up an `httptest.NewServer`
  and there are 287 `t.TempDir()` calls, and a real listener and a real
  filesystem both defeat a fake clock. The piece that would make those
  convertible, `httptest.NewTestServer`'s in-memory network, is Go **1.27**,
  above a baseline this module holds below the current toolchain on purpose.
  So `synctest` is available for tests written against it from here on, and
  converting the existing retry-pacing cluster stays a separate question that
  a 1.25 baseline does not answer.

- **Goroutine-dump parsing tolerates Go 1.27 traceback labels.** For a consumer
  built with a `go 1.27+` directive the runtime appends the goroutine's
  `runtime/pprof` labels to each header:
  `goroutine 1 [running] {route: /v1/ingest, tenant: "acme-123"}:`.

  `parseGoroutineHeader` scanned to the LAST `]` on the line, so a label value
  containing `]` produced a corrupted state such as
  `select] {route: "/v1/items[id`, and the label block could otherwise ride
  into `Thread.Name` and out with the crash report. Label contents are the
  embedding application's own text and routinely name a tenant, a route or a
  user, so this is a privacy boundary and not only a parsing bug. The state is
  now bounded by its own bracket, which keeps labels out of every field the
  parser returns — and the raw dump text has never been carried into the
  payload. The trailing `:` is no longer required either, so a future runtime
  that moves the block would not silently drop every non-crashing thread.

- **`FlushInterval` now defaults to 15s (was 1s).** BEHAVIOUR CHANGE for integrations that
  never set it: a PARTIAL batch can now wait up to 15s before it is published, instead of up
  to 1s.

  It is **not** a heartbeat, and an earlier draft of this note said it was. An idle process
  makes no requests at either value: every tick reaches `publishWorkerBatch`, which returns
  without a request when there is no pending batch, spool resend, or consent receipt. What
  `1s` actually cost was batching itself — a process emitting an event every few seconds
  never reached `BatchSize` inside the window, so every event became its own request with its
  own TLS handshake. The reduction in requests is therefore proportional to the event rate,
  not a fixed four-per-minute.

  The batch-size trigger is untouched, so a busy process still publishes the moment it has a
  full `BatchSize`, and `Flush()` still publishes on demand. An explicit `FlushInterval`
  always wins, including one below the new default; this is a default, not a floor. Set
  `FlushInterval: time.Second` to keep the old behaviour.

- **Retry pacing no longer follows `FlushInterval`.** A retryable publish failure without a
  `Retry-After` hint now waits on its own clock — every failure, the first included, a
  full-jitter random wait in [1s, ceiling], the ceiling doubling from the third consecutive
  failure up to 60s, reset on success. Previously the first hint-less failure retried at the
  flush cadence, which with the new 15s default would have stretched a one-second retry to
  fifteen. Consent-receipt retries and retained-batch retries ride the same independent
  clock, and a server-sent `Retry-After` still binds ahead of it.

  Two places that clock could still be preempted by the flush tick are closed
  here: a consent-retry deadline that elapsed while the worker was busy with
  another select case (the wake arithmetic reports zero for "already passed"
  and "no deadline" alike, so the timer was disarmed), and a deadline armed by
  a concurrent synchronous `Track` after the worker had already parked with no
  wake source. Undelivered spool entries reloaded at startup are on the same
  clock: a restarted process with no enqueue and no explicit `Flush` no longer
  waits out a flush interval before retrying them.

- **Request bodies over 1 KiB are now gzip-compressed by default**
  (`Content-Encoding: gzip`), on batch publishes and consent writes alike. A batch body is
  the same envelope keys repeated per event, so it compresses hard: measured on a real
  100-event batch, 41.7 KB becomes 2.4 KB on the wire — 17x, for ~36 microseconds and 2
  allocations.

  **This is an upgrade-visible WIRE-FORMAT change.** Anything that inspects raw request
  bodies — a custom ingest deployment, a proxy, a logging sidecar, your own test servers —
  must decode gzip or set `Config.DisableRequestCompression: true`. Two of this repo's own
  test servers had to be updated for exactly that reason.

  Bodies under 1 KiB are sent uncompressed (gzip's 18 bytes of framing make a single-event
  batch bigger, not smaller), as is any body compression fails to shrink. The ingest body cap
  applies to the **uncompressed** body, so compression buys throughput and not headroom.

  A server that cannot read the coding is handled without data loss, but only through the
  documented detail codes: a `400` carrying `unsupported_content_encoding` or
  `invalid_content_encoding` latches compression off for the process and re-sends the same
  batch uncompressed. A deployment that refuses a compressed body some OTHER way — a bare
  400 with no envelope, a connection reset, a proxy 502 — does **not** reach that
  fallback; set `DisableRequestCompression` for those.

## v0.6.1-alpha - 2026-08-20

- **Documentation-only release.** No API, wire-format or behaviour change, and
  no Go source difference from `v0.6.0-alpha`.

## v0.6.0-alpha — 2026-08-03 — crash actor key, experiments, remote-config targeting

- Optional pseudonymous actor keys on crash reports: `Event.AnonymousID` / `Event.SessionID`,
  with `ClientOptions.AnonymousID` / `ClientOptions.SessionID` as client-wide defaults that a
  per-event value overrides (the same rule as `Source`). Both fields are `omitempty`, so a
  client that does not opt in keeps a byte-identical wire shape.
  - Setting an anonymous id is what lets a crash be measured against an active-user
    denominator, honour a per-subject diagnostics opt-out, and be reached by a per-subject
    erasure. It is hashed server-side; the raw value is not stored on the occurrence.
  - No default and no host-derived fallback. A backend process serves many players, so a
    process-wide identity would attribute every crash to one synthetic actor; prefer the
    per-event field, set from the request being served.
  - A raw account id is deliberately **not** carried: crash ingest authenticates with an API
    key, so a client-asserted account id is unverified and is never used as the actor key.
  - A malformed value (free text, email, IP, JWT, raw `user_`/`player_`/`device_` id, or over
    512 bytes) drops the field only — never the crash report.

- Crash-capture opt-ins in `pkg/crash` (both default `false` —
  while off zero new code paths execute and the auto-captured wire shape is byte-identical;
  enable only with the SDK's client-side consent gate and durable
  crash spool in place):
  - `ClientOptions.DebugIDFillEnabled` — the running binary's self-module on every
    auto-captured event: executable base name + `debug_id` self-read from the binary (ELF GNU
    build-id as lowercase hex, else lowercase-hex SHA-256 of the Go build id — both scrubber-
    safe renderings; `printf %s "$(go tool buildid <binary>)" | sha256sum` reproduces the fallback), resolved
    once at `NewClient`, fail-open on non-ELF/unreadable binaries, `load_address` pinned to the
    schema-required `0x0` placeholder (frames stay function-only).
  - `ClientOptions.AllGoroutineCaptureEnabled` — all-goroutine snapshot at panic time
    (`runtime.Stack` all) parsed into additional pre-symbolicated `threads[]` (id
    `goroutine-<n>`, scheduler state as the thread name, leading runtime park frames trimmed,
    created-by spawn site kept) beside the precise crashed thread, bounded by the event caps
    (64 threads / 256 total frames, ≤16 frames per non-crashing goroutine).
- Dark opt-in experiment-assignment consumer (`Config.ExperimentsEnabled`, default `false` —
  while off ZERO experiment code paths execute and nothing new touches the wire or the disk;
  the same semantics the other ShardPilot SDKs carry, in Go idiom):
  - `FetchExperimentAssignment(ctx, key, attributes)` against the assignment
    endpoint (`RemoteConfigURL` host, path-swapped; publishable `APIKey` bearer): full verdict
    parsing (assigned / the three not-assigned shapes distinguished by `reason` — absent,
    `kill_switch`, `targeting_unmatched`; unknown reasons are malformed), strict verdict-shape
    validation (present positive `version`, non-empty keys, known unit member, echo-consistent
    `app_key`/`environment_key`/`experiment_key`), and the server-evaluated targeting attribute
    vocabulary (allowlist + `custom_attribute_*`, ≤512-byte values, 64-attribute cap, sorted,
    out-of-vocabulary dropped never sent).
  - The ratified failure canon on this plane: transients (offline/`408`/`429`/`5xx` incl. the
    kill-state `503`, malformed bodies) serve the durable last-known-good record; `401`/generic
    `403` fail closed per fetch, halt serving and the automatic lane until a later authorized
    fetch, and leave the durable record untouched; the real-subjects sentinel `403` additionally
    drops the record and its subject-fact keys durably; `404` and non-grammar `400`s drop the
    cached entry permanently; the subject-grammar `400` sentinel re-mints the subject once per
    process and retries with the exact normalized attribute set of the rejected request.
    `Retry-After` (429 and 5xx) paces the revalidation cadence only. Per-(scope, experiment)
    sequence fences with auth-epoch gating: stale in-flight responses install nothing, pace
    nothing, re-mint nothing, and their callers receive the SETTLED state, never the discarded
    variant. Durable writes converge to memory through owed-sync intent (writes cancelled by an
    ordinary latch, authoritative drops still land, whole-record clears demote to per-key drops
    the moment fresh state installs) with clock-rollback-proof stamps.
  - SDK-managed `spcid_` subject id (UUIDv7, dashes stripped, 32 hex; full wire grammar accepted
    on load for stickiness; no host override path), persisted under `SpoolDir` when set.
    Scope-stamped durable cache (workspace, app, environment, subject, base URL, and a
    non-secret credential fingerprint; corrupt = miss, bounded read-back).
  - Granted-only consent posture from the SAME effective consent state the analytics path uses
    (`ConsentFloor` composition included): denial — the forced-minor state included — closes the
    whole plane (zero experiment traffic on both planes); floor-off keeps this SDK's documented
    open-under-unknown posture; downgrades retain the cache unserved, re-grants re-serve.
  - Automatic revalidation every 300s ± 10% jitter over the cached assignments (the SDK-side
    kill-switch reach), with transport-parity backoff, a day-clamped `Retry-After` park, and a
    lane that never blocks `Close`.
  - Consent-gated `experiment_exposure`/`experiment_outcome` producers through the existing
    analytics pipeline: strict props allowlist, `sfk1_` subject-fact key verbatim as
    `assignment_key` (the raw subject id never egresses; no fact without one), `source: client`,
    `user_id` omitted, `anonymous_id` = the configured client identity; once per (experiment,
    version, subject) per client instance with DETERMINISTIC event ids (retries and purge
    re-emissions collapse server-side); `TrackExperimentExposure` re-arms an extra fact with a
    distinct id — while the automatic arm-0 emission is still owed, both facts emit; owed
    emissions ride bounded FIFO snapshots swept by the lane and once more at `Close` after the
    flush frees room, with owed durable syncs retried before teardown. NOTE: the producer lane
    is dark end-to-end today — the ingest service rejects these event names from publishable
    client keys until the lane is enabled for the workspace.
  - `ExperimentVariant`/`ExperimentVariantPayload` cached-variant getters (consent- and
    latch-gated, deep-copied payloads). New errors: `ErrExperimentsNotConfigured`,
    `ErrExperimentNoAssignment`, `ErrExperimentFactUnavailable`, `ErrInvalidExperimentFact`.
- Dark opt-in remote-config targeting-attribute pass-through
  (`Config.RemoteConfigAttributesEnabled`, default `false` — while off the fetch URL is
  byte-identical to today's attribute-less path and `SetRemoteConfigAttributes` is inert;
  the remote-config leg):
  - `SetRemoteConfigAttributes(map[string]string)` stores the client's targeting attribute
    set (`nil`/empty clears); enabled fetches append it to the `GET /config/v1/...` request
    as sorted, percent-escaped query parameters so server-side delivery rules can target
    this client. The vocabulary and bounds are the experiment consumer's, verbatim: `geo`,
    `app_version`, `device_type`, `install_date`, `user_segment`, `custom_attribute_<name>`;
    ≤512-byte values, 64-attribute cap; out-of-vocabulary keys dropped client-side, never
    sent. Targeting stays 100% server-evaluated.
  - PRIVACY CONTRACT: attributes ride ONLY while BOTH the opt-in is true AND consent is
    granted. Unknown consent and both denied states (forced-minor included) keep the fetch
    attribute-less — the fetch itself still happens (config delivery stays consent-neutral)
    and serves the untargeted defaults. Deliberately STRICTER than this SDK's
    open-under-unknown analytics posture: "unknown = zero bytes of personal data" holds on
    this leg. A consent downgrade strips attributes from the very next fetch.
  - Last-known-good caching stays scope-keyed for value serving (a cached body may reflect
    the previously sent attribute set until the next successful fetch — documented v1
    limit), and the cached ETag revalidates ONLY a fetch carrying the SAME attribute
    signature — a signature change (opt-in, set change, consent downgrade) forces a full
    fetch so a shared publication validator can never 304 a differently-targeted request
    into the previous target's body. The signature is an IN-MEMORY-ONLY equality token
    (never persisted — even a digest of the small targeting vocabulary is
    dictionary-guessable, so zero attribute-derived bytes go to disk), and an attributed
    record persists WITHOUT its ETag — a reloaded record could not prove a
    same-signature fetch — so the first fetch after a restart of a previously-attributed
    record is a full fetch on every leg. The setter is inert at the MEMORY
    level while the opt-in is off (nothing is retained), and the consent gate is read at
    the last moment before dispatch. Under the opt-in `ConsentFloor`, the grant-receipt
    dispatch gate holds this leg exactly like the event legs: while an analytics-grant
    receipt is retained undispatched, fetches stay attribute-less so attributes can never
    overtake the grant on the wire.
- Opt-in client-side consent floor (`Config.ConsentFloor`), adopting the engine SDKs'
  consent-first contract for integrations that need client-side enforcement (per the
  sdk-stability-1.0 disposition: user-facing adopters bound by the DPIA condition opt in;
  the DEFAULT — `ConsentFloor` nil — keeps this SDK's documented server-side posture
  byte-for-byte, proven by an explicit equivalence test plus the whole existing suite
  running floor-off). With the floor enabled:
  - Consent-first gating: `Track`/`Enqueue` refuse the new `ErrConsentUnknown` until an
    explicit decision is recorded (distinct from `ErrConsentDenied`); with `SpoolDir` the
    persisted decision reloads as the LIVE state at startup, and an undecided session
    transmits nothing at all. Persisted floor state is trusted only through a state
    directory whose privacy is established (the spool's ensurePrivateDir-first gate): a
    refused tighten starts the floor fail-closed — undecided, empty outbox, surfaced via
    `Stats.LastError` — with the on-disk files left for a run with fixed permissions.
    Decisions recorded after `Close` are memory-only IN FULL under the floor: no receipt
    is minted, retained, or persisted, and the local decision record is not rewritten
    (the next launch runs on the pre-`Close` state; record decisions before `Close`).
    The floor requires IN-CONTRACT identifiers: a non-empty `UserID`/`AnonymousID` over
    the 512-byte clamp rejects the decision whole with the new
    `ErrInvalidConsentIdentity` (reject, never truncate, never silently mint the receipt
    for a different actor than events carry — go's event path stamps configured
    identifiers verbatim, deliberately unclamped), and the same contract holds at
    RELOAD: a persisted decision for an out-of-contract configuration is refused
    fail-closed (undecided, diagnosed `consent_identity_invalid`). At reload the
    receipt trail's TAIL is the newer truth: when the decision record disagrees with
    the newest retained receipt (the record write was still owed when the previous
    process ended), the tail's decision governs fail-closed and the stale record is
    healed — a stale grant can never reopen the pipeline for an actor whose last
    decision was a denial. The override reads the latest IN-SCOPE receipt — scanned
    newest→oldest for the configured workspace/app/environment tuple and the configured
    actor, matching BOTH actor components (the wire identifier AND the retained
    AnonymousID metadata, mirroring the record digest's actor scope), so a reused
    `SpoolDir` with the same UserID but a different configured AnonymousID treats
    the old identity's receipts as foreign — so a foreign receipt retained in a reused `SpoolDir` can neither flip this
    client's state, nor heal the record for a digest its decision never covered, nor
    HIDE this client's own latest decision by merely being newer — and it may override
    only when its decision is STRICTLY NEWER than the record's decision moment
    (`consent.json` now carries the decision's `decided_at`, the same instant its
    receipt carries): a STALE receipt left on disk by a failed prune rewrite — already
    acknowledged long ago — can never flip the state back over a record persisted for
    a newer decision. A failed HEAL registers as an owed record write exactly like a
    live decision's failure, holding the denial's proof receipt until the record
    lands. `consent.json` also carries FLOOR PROVENANCE: a granted record written
    without `Config.ConsentFloor` (the fire-and-forget era — its POST may have failed;
    no receipt exists) is never promoted to live floor state — the floor starts
    undecided, diagnosed `consent_record_unproven` — while denials are honored
    regardless of provenance (the fail-closed direction). A floor-confirmed granted
    record also reopens the spool's write gate at reload, so post-restart retriable
    failures and close remnants spool durably instead of dead-lettering until a fresh
    `SetConsent(true)`. The scope digest that
    keys `consent.json` now includes `AppID` (a reused directory across apps in one
    workspace/environment must not let another app's record — whose receipt was
    delivered for the other app's scope — become this app's live floor state); a record
    written by an earlier build reads as "no usable decision" and fails closed, the
    same treatment as any digest mismatch (this applies with the floor off too, where
    the record gates only the next launch's spool). The floor resolves BEFORE
    any spooled events load (construction ordering), and spooled events reload only
    under a grant the RESOLVED state confirms: a stale granted record whose operative
    decision is the trail tail's denial purges the spool instead of seeding resend
    work that would transmit pre-denial events — while a grant the trail proof
    RESOLVED whose record heal FAILED preserves and loads the spool (never purged
    and dead-lettered on the stale record read alone), with the write gate closed
    until the owed record write lands. The floor covers the CONFIGURED
    identity: an event whose per-event `UserID`/`AnonymousID` override resolves to a
    different effective actor is refused at intake with the new
    `ErrConsentActorMismatch` (that actor has no local decision and no receipt;
    per-actor decisions beyond the configured identity stay on the server-side path —
    floor-off, overrides pass through unchanged). The disk spool's actor eligibility
    mirrors the same effective-actor rule under the floor: an event the floor ADMITTED
    (say a secondary AnonymousID override under a configured UserID) is never refused
    disk retention later; floor-off keeps the released strict both-identifiers rule.
  - Durable consent-receipt outbox (`consent-outbox.json` under `SpoolDir`; in-memory
    without it): exactly one receipt per explicit decision — an append-only trail, a later
    decision never withdraws an earlier receipt — 32-cap FIFO evicting oldest on save AND
    at load (an over-cap legacy record keeps its newest receipts, and the load-time trim
    OWES the durable rewrite so the trimmed record lands at the first dispatch point
    instead of re-evicting and re-counting on every restart), no
    TTL, sanitize-on-load-and-save with a bounded record read, failed-write-never-evicts
    (the write is owed and retried at every dispatch point and at `Close`), strictly serial
    decision-order delivery retried until acknowledged, re-sent VERBATIM across restarts
    (same `idempotency_key`/`decided_at`; the server de-duplicates). Durable ordering
    per decision flavor (the engine SDKs' shared rule): a GRANT appends its receipt
    FIRST and writes the granted decision record only once the receipt trail is safely
    down — a crash can never leave a restored grant with an empty outbox flowing
    events receipt-less, and a failed receipt write WITHHOLDS the record (fail-closed
    across restart, healed from the trail tail once the owed write lands) — while a
    DENIAL keeps its record (and the spool purge it condemns) first — and WITHIN
    the denial the RECORD lands before the purge destroys anything: purge-first
    would open a crash window where the spool is gone with no durable evidence
    of the denial yet, and a relaunch would promote the stale granted record
    over a destroyed spool; a failed denied-record write DEFERS the purge with
    it (the write gate is already closed and the live denial refuses intake),
    completing both in the owed-record retry pass the record lands. The
    deferred purge is a DEBT carried independently of the single owed-record
    slot: the MEMORY half runs immediately regardless (the condemned entries
    dead-letter at denial time, cleared from the mirror and resend queue and
    tombstoned against merging saves — condemnation is never disk-dependent),
    and the deferred record-FILE removal rides the durable wipe-owed marker
    — created under the SAME spool-mutex hold that sets the owed flag, so a
    concurrent settle (maintain, the append gate, a superseding grant) can
    never consume the flag inside the window and leave a late-created
    marker orphaned on disk to wipe a later grant's events at the next
    start — which a SUPERSEDING grant settles BEFORE its own record can
    reopen the spool and which a crash re-derives at the next start — a later grant whose
    successful record write clears the owed slot can no longer silently forget
    that a denial condemned the spooled events, and events a denial condemned
    never resend, whatever decision follows. The debt's DURABILITY is itself
    an invariant: the deferring branch returns only after EITHER the denied
    record, the wipe-owed marker, or the spool file's removal is durable —
    when the marker creation fails too it escalates in order (retry the
    denied record, which restores record-first and completes the purge; else
    remove the condemned spool file itself, durable by destruction — and
    destruction counts as durable only once the DIRECTORY entry change is
    fsynced (settleOwedWipe keeps the wipe owed on a failed sync: POSIX
    permits a crash to lose an un-synced unlink, and a resurrected
    spool.json under the stale granted record with no marker would reload
    the condemned events), with the unlinks strictly ORDERED — the record
    file first, a dir-sync, only then the marker, then a second sync — so
    the marker OUTLIVES the record it condemns (both-before-one-sync would
    let a crash persist the marker's unlink but not the record's: no
    marker, condemned file back, stale grant); else
    surface the failure with the in-memory condemnation holding and the
    owed-record retry re-deriving the debt at every dispatch point), because
    a crash with none of them would leave stale granted state plus the
    condemned file and NO marker — reloading the condemned events under the
    old grant, with no deny receipt ever coming on the actorless local-only
    path. A decision-record
    write that fails (or is withheld) is OWED and retried at every dispatch point: the
    withheld grant record completes its receipt-first PAIR in the same pass the outbox
    write recovers — before the receipt can deliver and prune away the trail's only
    durable grant evidence — and while a DENIED record write is owed, the denial's
    in-scope proof receipt is HELD from dispatch entirely, so it can never be
    acknowledged and pruned while the stale pre-denial record would rule a restart
    (Close still completes over the durable held proof; the relaunch restores the
    denial from it and heals the record). A GRANT receipt dispatches only when its
    PAIR is fully durable: while the outbox write is owed (the grant's own failed
    append included), while the granted RECORD write is owed, or while a grant
    decision is still mid-persist, the dispatch pass holds — an acknowledgement
    followed by a crash would otherwise prune the only durable half and leave neither
    a receipt nor a granted record, losing the grant across restart though the server
    recorded it; the pass that recovers the writes completes the pair before the
    receipt can be acknowledged, and an owed GRANT record also pends `Close`
    (`ErrConsentPending`, retryable) so teardown never reads clean over an incomplete
    pair — and an owed DENIAL record pends `Close` too unless a durable in-scope
    proof receipt exists (the local-only path mints none: nothing durable would
    contradict the stale pre-denial record). The pair-incomplete hold is tracked
    PER RECEIPT, not only in the newest-decision owed slot: a newer denial whose
    record write also fails cannot release an earlier grant whose record never
    landed — the retained grant stays held instead of delivering and pruning
    while the deny proof is held (a grant must never become the server's last
    word against a local denial), and a successful record write (always the
    newest decision's) releases the whole trail in order. The rule GENERALIZES
    across the stale-grant family: an in-scope grant never dispatches past a
    PARKED newer in-scope denial, whatever parked it — the per-receipt owed
    mark, the owed mint (the receipt not yet in the trail), or the held deny
    proof — while a newer denial with no holds needs no park: the same serial
    pass delivers grant then denial in decision order. The handoff RE-CHECKS
    under the decision serialization point: immediately before the transport
    call a grant re-takes the record-apply lock opportunistically — a failed
    try means a decision is mid-flight (possibly appending that held denial)
    and the grant parks for the next pass, while a successful try re-runs the
    held-denial predicates against the settled trail, closing the window
    between the pass's hold checks and the post. A successful try ALSO
    consults the LIVE consent state: a denial's fast half flips the live
    state before any disk work, so in the window before its slow half
    appends the receipt the apply lock is free and no hold is visible in the
    trail — a grant with no newer in-scope denial behind it in the trail
    parks while the live state says denied, until the denial's evidence
    exists. An appended unheld denial then delivers in order BEHIND the
    grant (the normal grant-then-deny trail), while a stale grant receipt
    reloaded under a durably DENIED state simply stays retained — durable,
    never the server's last word past the denial, and a key-de-duplicated
    replay if it ever posts. A failed
    idempotency-key MINT for a CONFIGURED actor is never the local-only path:
    the receipt is OWED — re-minted at every dispatch point with the original
    decision's stamp — a mint-failed GRANT withholds its record and holds the
    batch legs exactly like a failed append, earlier in-scope grants park
    behind a mint-owed denial, and `Close` pends (`ErrConsentPending`) until
    the owed receipt exists; only a client with NO configured identifiers
    persists a decision receipt-less. The owed-record retry WAITS on the owed
    mint too: a mint-owed grant has no receipt anywhere, so the outbox owing
    no write proves nothing — writing the granted record at a dispatch point
    would make "granted record, no receipt ever minted" durable and a crash
    would promote the grant receipt-less — the record lands only after the
    retried mint appends the receipt, completing the pair receipt-first. Decision stamps are MONOTONIC per
    client AND seeded at reload from the maximum persisted stamp (record and
    retained receipts), so same-tick decisions, backward-stepping clocks, and
    behind-clock restarts all mint strictly increasing `decided_at` values — the
    reload's strictly-newer rule always sees the newest decision. The reload heals
    from the proof even when the state string matches: a strictly newer in-scope
    receipt promotes an UNPROVEN same-state grant record to the floor-marked,
    receipt-stamped one instead of discarding a grant whose durable proof exists.
    The sanitizer also drops receipts whose `decided_at` does not parse, whose
    `reason` is not the one value this SDK mints (`denied_forced_minor`, and
    only on DENIALS — a grant claiming it is a self-contradiction), or whose
    idempotency key duplicates an earlier entry (keep-FIRST: the ingest
    service de-duplicates by key and honors the first body it saw, so a later
    conflicting body could never take effect server-side) — corrupt data must
    never become reload truth. A FLOOR-MARKED `consent.json` whose
    `decided_at` is missing or unparsable fails closed PER FLAVOR: a corrupt
    GRANT reads as ABSENT (an unorderable grant must not beat a durable newer
    deny receipt), while a corrupt DENIAL is PRESERVED as
    denied-with-unknown-stamp — read as absent, a stale retained grant
    receipt would apply unconditionally and reopen the floor against a
    durable denial — and is never superseded by comparison. LEGACY unmarked
    records keep loading stampless, with the ordering rule they predate made
    explicit: a validly-stamped in-scope proof receipt supersedes a legacy
    record in BOTH directions (a denial proof heals denied over a legacy
    grant that provenance would otherwise strand as undecided — losing the
    denial — and a grant proof heals a floor-marked grant over a legacy
    denial); with no stamped proof retained, provenance vets legacy grants
    and legacy denials stay honored. Foreign receipts retained in
    a reused `SpoolDir` are never dispatched with this client's scoped bearer — a
    terminal 401/403 would prune ANOTHER scope's consent receipt — they stay retained
    for a correctly scoped client while this client's own trail dispatches around
    them in order, and outbox rewrites RELOAD-AND-MERGE the on-disk record
    exactly like the disk spool's saves (the fresh disk view first, minus the
    keys this process settled, plus its own unsaved appends; de-duplicated by
    idempotency key, cap re-applied on the merged view): a sibling floor
    client's receipts appended to the shared directory after this process
    loaded are never clobbered by a mirror-only rewrite, and a receipt its
    owner pruned concurrently never resurrects from this process's stale
    mirror copy. Retryable outcomes
    (transport failure, `429`, any `5xx`) keep the receipt at the head and park the consent
    plane behind the server's `Retry-After` — parsed on `429` AND `5xx` — or jittered
    backoff, independent of the events plane's pacing; every other outcome is terminal and
    chains the next receipt (including `401`: this SDK's bearer is static for the client's
    lifetime, the engine SDKs' static-credential rule). Dispatches on caller-driven
    operations (`Track`, `Flush`, `Close`) are bounded by the sooner of the caller's
    context and `HTTPTimeout`, and a caller-aborted attempt is no outcome (nothing
    counted, no deferral armed, receipt retained). Caller-driven DRAINS (`Flush`,
    `Close`) JOIN behind a concurrent dispatch pass — bounded by the caller's
    context — instead of silently skipping when the serial claim is held: losing
    the claim to a concurrent pass can no longer make a denied-path `Flush`
    report success over an undrained trail, and a join the caller's context cut
    short surfaces the caller's own error while receipts remain pending
    (automatic passes keep skipping — the work is being served). Consent gating never feeds the EVENTS
    plane's retry pacing. The consent route never decodes the response body: ANY `2xx`
    status is the acknowledgement (empty `200`, `204`, even a non-JSON body), while
    send-path and no-status errors stay retryable — on the floor path and the legacy
    fire-and-forget path alike. The dispatch gate releases only on an OBSERVED HTTP
    outcome: a grant whose POST failed with no response observed (connection refused,
    send-path EOF, a timeout before any status, a caller abort) stays unhanded and keeps
    holding the event legs — a batch must never be the server's first-seen request ahead
    of the grant; and a grant decision holds the event legs from the moment it is
    OBSERVABLE, before its receipt finishes appending (the arming window). Receipt
    delivery is permitted while consent is denied, on every dispatch point including an
    explicit `Flush` in a denied session; construction is a dispatch point too (reloaded
    receipts re-send promptly, not at the first flush tick). `Close` runs the consent
    drain whatever the event-plane outcome, folding both verdicts (`errors.Join`) so a
    terminal event error never masks the retryable `ErrConsentPending` state; a drain
    the CALLER's own context stopped — the join cut short, or an attempt aborted
    mid-flight — with receipt work remaining folds the caller's context error into
    the verdict too (on the first Close and on every retried one), so a
    deadline-bounded Close never reports bare `ErrConsentPending` — or a clean nil
    over durably-retained receipts — as if its delivery attempt had actually run to
    completion — and a
    floor client whose close remnant was neither delivered nor made durable reports the
    loss on every `Close` (`ErrEventsDiscarded`, counted in `Stats.Dropped`) instead of
    ever reading as a clean teardown: the memory-only discard, a remnant the spool's
    write gate refused, a remnant still unpersisted after the final settle retry,
    the close phase's settled CAPACITY evictions (a remnant overflowing
    `SpoolMaxEvents`/`SpoolMaxBytes` at exit is a permanent loss with no later
    resend — unlike a mid-session eviction — while a still-DEFERRED eviction
    stays on disk and reloads, the durable-eviction-deferral rule, so it is
    deliberately not counted; the deferral applies only to evictions with a
    durable stale copy — an eviction under a FAILED save of an entry that was
    never durably saved, a member of the failing batch itself or one accepted
    under an earlier failed write, has nothing the disk could undo and is a
    SETTLED loss returned and counted immediately, so a disk-full Close can
    no longer exit with such a member neither mirrored nor counted), remnant
    members past the RETRY-AGE cap (refused at
    the close append as too old to ever resend), and remnant members that could
    not SERIALIZE (poisoned — already counted `Dropped` at their settle, joining
    the verdict fold only) all fold the same way — counted PER EVENT through
    the mirror's unpersisted-entry tracking, so a remnant that merely
    de-duplicated against an earlier append whose
    save had failed counts exactly like a fresh dirty add; the retry-age
    discount removes exactly the EXPIRED COPIES (a per-entry multiset,
    never every entry sharing an id), so a fresh duplicate retained under
    the same event id as an expired stale copy still reaches the
    unpersisted-mirror fold instead of silently vanishing from a
    failed-save close. The discard fold is
    re-applied (idempotently) on every cached-`Close` return: a `Close` whose context
    expired before the worker's stop path finished counting cannot hide a loss
    counted after its verdict was cached — and a RETRIED `Close` (after an
    earlier one timed out pre-workerDone with consent pending) waits for the
    worker's stop path, bounded by its own context, before it can return nil:
    the caller never exits on a clean retried verdict while the close remnant
    is still being spooled or counted.
  - Grant-receipt dispatch gate: while an analytics-grant receipt is retained undispatched
    (parked, queued, or reloaded after a relaunch), event legs hold — `Track`/`Flush`
    return the new `ErrConsentReceiptPending`, intake stays open — so post-grant events
    can never overtake the grant on the wire and be terminally `suppressed_no_consent` on
    a strict-consent workspace. Released on an OBSERVED HTTP outcome for the receipt —
    success or a status error, never gated on its acknowledgement (a receipt the server
    answered does not hold that cycle's batch even when the answer is a retryable
    failure), while a no-response failure keeps holding — and an empty pipeline is never
    gated, so a retained receipt alone cannot wedge teardown. Only IN-SCOPE grants arm
    the gate: a foreign grant parked in a reused `SpoolDir` keeps re-sending for its own
    historic scope but never holds this client's pipeline.
  - `SetConsentDecision(ConsentDecision)` with the forced-minor denial
    (`ConsentDecisionDeniedForcedMinor`): analytics-wise identical to denied everywhere —
    same gates, same `ErrConsentDenied`, full denial path — with the receipt carrying
    `reason: "denied_forced_minor"`; persisted as its own state and reloading as itself
    under the floor; superseded normally by a later decision (whose receipt carries no
    reason). Available without the floor too, where the reason rides the legacy
    fire-and-forget post. Invalid values reject `ErrInvalidConsentDecision` and apply
    nothing. An AC-8 whole-session test pins the forced-minor session shape: exactly one
    analytics-plane request (the receipt), zero event batches.
  - Teardown durability: `Close` completes only when every retained receipt is delivered
    or durably on disk; otherwise the new `ErrConsentPending` is returned and `Close`
    stays RETRYABLE (a repeated call re-runs the delivery/persist drain), so a consent
    decision's receipt is never silently lost by process exit.
  - Receipt-path identifier clamp: `UserID`/`AnonymousID` over 512 BYTES reject the
    decision whole (`ErrInvalidConsentIdentity` — never truncated, never a substitute
    actor) at decision time AND at reload; the outbox sanitizer drops oversized or
    malformed entries fail-safe. The anonymous-id retention snapshot never rides the
    wire.
  - Consent-plane observability on `Snapshot()`: `ConsentRecorded`, `ConsentFailed`,
    `ConsentOutboxEvicted`, `ConsentOutboxPersistFailed`, `LastConsentError`.

- Audit follow-ups on the spool and transport machinery:
  - Poison-member isolation on the worker publish paths: a batch member whose nested
    `Props`/`Context` values no longer serialize (mutated after `Enqueue`) is now dropped
    ALONE — attributed by event id in the log, counted `Dropped`, and folded into an explicit
    `Flush`'s first-error the way a terminal spool-chunk failure already is — and its
    batchmates publish on, where the whole batch (previously spooled copies included) used to
    be condemned for one member's mutation. The Close remnant spools its serializable members
    under the same rule instead of dying whole. The synchronous `Track` path is unchanged:
    single-event, the caller owns the error.
  - `Config.HTTPClient`: optional injection of the `*http.Client` behind every request the
    SDK makes (event batches, consent posts, remote-config fetches) for pooled transports,
    proxies, mTLS, or instrumentation. Nil — the default — keeps the SDK's internal clients
    exactly as before. Injection preserves two SDK contracts: every attempt is bounded by
    the SOONER of `HTTPTimeout` and the caller's context deadline through per-request
    contexts — an injected client without a `Timeout` of its own can no longer stretch an
    attempt to a longer caller deadline — and remote-config fetches still refuse redirects
    (the SDK derives its remote-config client from the injected one with `CheckRedirect`
    pinned, sharing the transport).
  - Crash-durability of state publishes: the atomic record write (spool record, consent
    record, remote-config cache) now fsyncs the parent directory after the rename, and the
    owed-wipe marker create does the same — a crash right after a write can no longer forget
    the publish. A failed directory sync reports as a failed write, so the
    mirror-authoritative retry rewrites and re-syncs. Skipped on Windows, where directories
    cannot be opened for syncing and NTFS journals metadata on its own.
  - `SetConsent`'s disk side (consent-record persist + spool purge) moved off the lock every
    `Track`/`Enqueue` takes: a slow `SpoolDir` write no longer stalls event intake for the
    duration of a consent decision, and a decision issued while an earlier decision's write
    is stalled takes effect on intake IMMEDIATELY (a denial rejects events from the moment
    it is issued, never from when the disk frees up). Overlapping decisions' disk writes and
    transmissions still settle strictly in decision order (the last decision's record lands
    last), and `Close` now waits — bounded by its context — for decisions admitted before it,
    so teardown can no longer strand an in-flight decision's transmission or abandon a
    denial's purge half-way.
  - Tests for the spool-load discard branches that had none: an unparseable `spool.json` and
    a wrong-version record each load as a clean start — file removed, no dead-letters, no
    counters, and no deferral seeded from an incompatible record's persisted deadline.

## v0.5.0-alpha — 2026-07-19 — remote config, disk spool, schema revision

- Remote config client: explicit `FetchRemoteConfig` plus never-fail typed getters
  (`RemoteConfigValue/String/Number/Bool/Values/Version`) over a durable last-known-good cache
  (`Config.RemoteConfigURL`, `Config.APIKey`, `Config.RemoteConfigCachePath`), scoped by
  (workspace, environment, client_id, base URL) with ETag/`If-None-Match` revalidation. The
  fetch authenticates with the publishable `APIKey` only — never `Config.Token` — and the
  failure taxonomy ports the Defold/Unity contract: a transient outcome (offline, `408`,
  `429`, `5xx`, malformed or over-1MB body) serves the cached snapshot flagged from-cache,
  `401`/`403` fail closed (the cache is kept but never served for that outcome), and every
  other status is a permanent failure that never masquerades as healthy — redirects are not
  followed on this route, so a `3xx` is classified as its permanent `http_3xx` self instead
  of surfacing the redirect target's body, and a truncated response still classifies by its
  status (a cut-short `401` fails closed; only a `200` needs its body, so a truncated `200`
  is the transient malformed class). A fetch ended by the caller's own context
  (cancellation or the caller's deadline) returns that context error with no cache fallback;
  only SDK-internal timeouts classify as the transient `http_0`. A fresh `200`, like a `304`,
  never overwrites a durable cache record another process refreshed with different content
  while the response was in flight. Fetching is not consent-gated, and fetches are fenced
  by the client lifecycle like synchronous `Track` publishes: a fetch that begins after
  `Close` fails `ErrClosed`, and `Close` waits (bounded by its context) for in-flight
  fetches, so no fetch I/O or durable cache write outlives it. Deliberate delta vs
  Defold/Unity: a `429`'s `Retry-After` (digits-only, floor 1s, clamp 24h) arms an in-memory
  cooldown (sequence-fenced like installs: a stale `429` landing after a newer fetch already
  settled an authoritative outcome does not arm it), and an explicit fetch inside it serves
  the cache without touching the network — the client half of the server-side remote-config
  fetch rate limit.

- Bounded disk spool (closes the long-standing follow-up in `queue.go`): opt-in via
  `Config.SpoolDir`; 2000 events / 1 MiB caps with oldest-first eviction, and the record is
  read back through a hard limit derived from the byte cap (an over-limit `spool.json` is
  discarded as corrupt, never loaded whole); verbatim single-stamp envelope records — the
  failed batch also retains its built wire bytes, so an in-process retry resends exactly
  what the failure spooled even when the caller mutates nested `Props`/`Context` values
  after handoff — so every resend is byte-identical and the server de-dupes by `event_id`;
  ack-removal on delivery and on terminal outcomes, with a resent chunk settling by the
  response's per-event verdicts: only confirmed deliveries count as resent, and a per-event
  `rejected` or consent-suppressed outcome dead-letters with the matching class; spooled
  chunks resend before fresh events through the same pacing gates, and the recovery wake
  after a success that ends a failure streak kicks requeued spooled chunks too, not only
  the held batch. A live server `Retry-After` deadline is persisted with the record and
  re-seeds the deferral across restarts (24h clamp): a `429` on a spooled resend writes the
  refreshed deadline through, ANY successful publish clears it, an empty record never
  carries a stale deadline, and a load that discards every saved event drops the deadline
  instead of gating fresh work on it. Retriable failures (`429`/`5xx`/network) spool,
  terminal outcomes never do; a 7-day retry-age cap expires records whose age is
  unprovable, too old, or future-dated; and `Config.OnSpoolDeadLetter` fires on every drop
  (capacity, expiry, terminal, consent) — a capacity eviction reports only once the rewrite
  that removed it from disk durably lands, never for an eviction a failed rewrite left
  reloadable. `Stats.Spooled` counts only durably written events. One client per `SpoolDir`
  is the supported topology; as a safety net every save
  reloads and merges the on-disk record by `event_id` (union minus this process's settled
  ids, caps re-applied oldest-drop — a cap drop at merge time settles the local mirror and
  dead-letters locally-owned entries), so a sibling writer's undelivered records are never
  silently dropped — last-writer-wins over a merged view, at-least-once on concurrent
  acks, surfaced via `Stats.SpoolForeignMerged`. Disk participation is strictly grant-only
  and requires a PERSISTED grant for writes and loads alike: enabling the spool persists
  each `SetConsent` decision — scoped to the actor by a SHA-256 digest of the configured
  (workspace, environment, `UserID`, `AnonymousID`) tuple, never verbatim identifiers, so
  one actor's grant never authorizes another's disk participation over a reused directory,
  and enforced per envelope: an event whose effective actor differs from that tuple (a
  per-event identity override) dead-letters instead of spooling — spool writes open only
  after the granted record is durably written (stricter than the Defold reference on this
  seam, deliberately), loads happen only from a persisted matching grant, any other state
  purges the record, and a failed purge owes a wipe that fails the spool closed
  (`spool_purge_failed`) until it succeeds. The live pipeline's open-by-default
  `ConsentUnknown` posture is unchanged.

- Added a customer-facing AI integration skill
  (`.claude/skills/shardpilot-go-integration/SKILL.md`): a source-verified brief of the
  pinned install tag, credential handling, this SDK's server-side consent posture
  (open-by-default under `unknown`, inverted vs the consent-first client SDKs), crash
  reporting, offline limitations, and a verify-your-integration checklist, so AI coding
  tools integrate the SDK contract-correctly. The README points to it from a new
  "AI-assisted integration" section, and `scripts/check_release_consistency.sh` now also
  fails when the skill's single pinned install command drifts from the README's
  latest-tag claims (release runbook updated accordingly).

- Every `events:batch` publish now declares the ingest envelope schema-set revision this
  SDK build was coordinated against via the `X-ShardPilot-Schema-Revision` request header
  (`DefaultSchemaRevision` — the digest of the ingest service's embedded schema set,
  pinned to the schema set this SDK build was released against). The header rides on the batch
  route ONLY — the consent route never carries it — and is provably inert while the ingest
  service's schema-revision handshake runs in its default `off` mode (the header is neither
  read nor echoed there); it arms the server-side staleness alarm for the future `log` /
  `enforce` rollout. `Config.SchemaRevision` overrides the declared value and
  `Config.DisableSchemaRevision` stops declaring entirely (an undeclared revision always
  passes the handshake in every mode). An enforce-mode rejection — HTTP `409` with error
  code `schema_revision_mismatch`, discriminated by code since `409` is shared with the
  workspace-conflict codes — is terminal for the batch: it is dropped through the permanent-
  failure path with a dedicated log line, never retried (the server sends no `Retry-After`
  for it; re-sending the same batch from the same build can never succeed).

- Docs only: documented the strict-consent caveat for this SDK's open-by-default
  `ConsentUnknown` posture (README "Privacy & consent", plus the godoc on
  `ConsentUnknown`, `SetConsent`, `EventStatusSuppressedNoConsent`, and
  `Config.OnBatchResult`). On a workspace whose effective strict consent mode is
  `enforce`, events published for actors without an explicit consent decision
  recorded server-side are terminally suppressed per event (`suppressed_no_consent`
  inside the `202`), observable only via `OnBatchResult` or `Snapshot().ByStatus`.
  The docs now spell out that the grant must be recorded server-side before
  publishing (`SetConsent` posts fire-and-forget and covers only the configured
  actor — per-event `Event.UserID` actors need a service-path consent write) and
  recommend watching `OnBatchResult`/`Snapshot().ByStatus` for suppressions. No
  behavior change.

- Retryable batch publish failures **without** a `Retry-After` hint (server unreachable,
  `5xx` without the header) now fall back to client-side exponential backoff with full
  jitter instead of retrying at the fixed flush cadence indefinitely: the first failure
  still retries at the flush cadence, each further consecutive failure defers the next
  automatic attempt by a random wait in [1s, ceiling] with the ceiling doubling per
  failure up to 60s, and a successful publish resets the schedule. A server `Retry-After`
  hint still takes precedence exactly as before, explicit `Flush`/`Close` attempts remain
  ungated, and a consent denial that discards the held batch clears the backoff along
  with the deferral. This mirrors the shardpilot-defold reference semantics and removes
  the fixed ~1s fleet-wide retry storm during ingest outages.

- This is an early alpha pre-release. The API is unstable and may change
  before v1. Released as the `v0.5.0-alpha` git tag.

## v0.4.0-alpha — 2026-07-06 — consent, result callbacks, JWT mint

- The analytics client now parses the error envelope on non-2xx ingest responses and honors
  `Retry-After`. `HTTPStatusError` carries the server's machine-readable `ErrorCode`
  (e.g. `rate_limited`, `validation_error`), `ErrorMessage`, the per-field `Details` list,
  and the `Retry-After` header as a `RetryAfter` duration (both standard forms —
  delta-seconds and HTTP-date — parsed like the crash client; the analytics deferral
  clamps at 24h, while the crash client's short in-process retry loop keeps its own
  smaller bound) —
  `Error()` folds the code and up to five `field:code` detail pairs
  into the message, so logs show `status 429 (rate_limited) [events:events_rate_limited]`
  instead of a bare status. After a rate-limited automatic publish the background flush
  worker now defers its next automatic attempt until the `Retry-After` deadline passes
  (events keep buffering in the bounded queue meanwhile) and retries AT that deadline via a
  dedicated wake — not at the next flush tick, which could be much later when
  `FlushInterval` exceeds the hint. The server's latest hint wins (a fresh shorter value
  replaces an earlier longer deadline), and an explicit `Retry-After: 0` — "retry now" — is
  honored as an immediate retry (with a tiny anti-hot-loop spacing floor). Explicit `Flush`
  and `Close` attempts are not gated — they carry caller intent — a renewed failure re-arms
  the deferral, and a flush that leaves nothing retained (delivered or permanently dropped)
  clears any stale deadline so later events are never held behind it.

- Event ids and timestamps are now stamped once when an event is accepted (`Track`/`Enqueue`)
  rather than on each publish attempt, so every retry of a batch re-sends byte-identical
  event identities and the ingest service folds re-sends as duplicates instead of storing
  them twice. Caller-supplied `Event.ID`/`Event.Timestamp` values are used unchanged, as
  before.

- The analytics client now surfaces the ingest endpoint's per-event outcomes instead of
  discarding them. The `202` batch response carries an `events[]` list (one `event_id` +
  `status` + optional `code`/`message` per event), and a new optional
  `Config.OnBatchResult func(BatchResult)` callback reports it after each successful batch
  publish — the only way to learn which individual events the server **rejected**,
  **suppressed** for withheld consent (`suppressed_no_consent` /
  `suppressed_ad_revenue_consent` — the `2xx` alone is not delivery confirmation),
  **observed** (event name not registered), or folded as **duplicates**. The callback runs
  on the publish path (the background flush worker and synchronous `Track` publishes share
  it, so it may be called concurrently); keep it fast and non-blocking, and a panic inside it
  is recovered so a buggy callback cannot stop delivery. `Snapshot()` gains a
  `Stats.ByStatus map[EventStatus]uint64` per-status breakdown folded from the same list (the
  existing `Accepted`/`Rejected`/`Duplicates` aggregate counters are unchanged). The public
  `Track`/`Enqueue`/`Flush`/`Snapshot` signatures are unchanged; this is purely additive.
  (Partial-batch acceptance on a permanent `4xx` and a bounded disk-spool remain follow-ups,
  marked with TODOs in the source.)

- `pkg/crash` now surfaces the ingest response and honors server backpressure. A new
  optional `ClientOptions.OnResult func(Result)` callback reports the server's per-crash
  `Result` — the assigned `CrashID`/`Fingerprint`, a `Suppressed` flag (the crash was
  accepted but **not stored** because the actor withheld consent, so the `2xx` alone is not
  delivery confirmation), and any `Warnings` — on both manual `Emit`/`EmitFatal` and the
  auto-capture path; suppression and warnings are also logged. The retry loop now honors a
  `Retry-After` response header (delta-seconds or HTTP-date, clamped to a safe maximum) on a
  `429`/`5xx`, falling back to the fixed backoff when absent. `Emit`/`EmitFatal` signatures
  are unchanged; the previously discarded response body is now read (best-effort — a 2xx with
  an unparseable body is still treated as accepted).

- Added automatic panic capture to `pkg/crash`: `Client.Recover(ctx)` (defer at a
  goroutine / request-handler boundary — reports the panic as a fatal crash, then
  re-panics so normal crash behaviour is preserved) and `Client.CapturePanic(ctx,
  recovered)` (report an already-recovered value without re-panicking). Captured
  frames are pre-symbolicated from the Go runtime (package-qualified function, file,
  line — no native modules or addresses, accepted by the crash ingest API). New
  `ClientOptions.App` (defaulted onto every event; required for auto-capture, and
  `App.ID` must match the API key's app scope) and `ClientOptions.Source` (component
  slug) are stamped on events that don't set their own. The report send
  detaches from the caller's context cancellation/deadline (keeping its values) so a
  panic during graceful shutdown or after a client disconnect is still delivered; a
  nil client is a safe no-op and still re-panics. The runtime panic machinery
  (`runtime.gopanic`/`sigpanic`/`panicmem`/`panicdivide`/`panicBounds*`/`goPanic*`) and
  the SDK's own frames are trimmed so the application origin is the top frame across
  panic kinds. Frame function names are scrubbed as code symbols (email/IP only), not
  free text, so legitimate package-qualified symbols (incl. `player_*`/`user_*` package
  names) survive; ShardPilot re-scrubs server-side as defense in depth.
- Added `SignIngestJWT`: an optional, backend-only helper that mints a
  short-lived Mode-B per-tenant ingest JWT (HS256) that the
  ShardPilot ingest API's Mode-B verifier accepts. A trusted Go game-backend can use
  it to mint the per-user tokens that client SDKs (Unity/Unreal/Defold) then
  fetch over the studio's own authenticated channel via their `token_provider`
  callback. The helper holds the per-tenant signing secret obtained out-of-band
  from ShardPilot (`SigningKey{KID, Secret}`, secret as raw `[]byte`), and
  signs a conformant token: header `alg=HS256` + `kid`; claims `iss`/`aud`/`sub`/
  `iat`/`exp`/`scope=analytics:ingest`/`workspace_id`/`app_id`/`environment_id`
  and optional `bind_anon`. Lifetime defaults to 5m — equal to the server's 5m
  iat-age window, which the verifier enforces regardless of `exp` (capped at the
  server's 15m max-lifetime). `iat` is stamped to now (fresh against that 5m
  window), and
  every input is validated at mint time so a token it returns is never rejected
  downstream for a malformed claim, an over-long subject/anon, or an over-long
  lifetime. The `iss`/`aud` defaults are the neutral public values `shardpilot` /
  `shardpilot-ingest` (matching the ingest verifier's defaults); override either per
  deployment with `WithIngestIssuer`/`WithIngestAudience`/`WithIngestLifetime`
  and `WithIngestNow`/`WithIngestClock` (tests). The HS256 signing is hand-rolled
  (no new dependency; the SDK stays dependency-free) and can only ever emit
  HS256, so algorithm confusion is impossible by construction. The secret is
  never logged and `SigningKey.ZeroSecret()` wipes a copy in place. This is
  additive and does not change the existing service-tier `Config.Token`
  transport. **Backend-only: the secret must never ship in a client binary.**
- Fixed the quickstart (README and `examples/basic`) to demonstrate a
  backend-legal canonical event. The previous example tracked
  `session_start` with `Source: SourceBackend`, which is doubly wrong: the
  canonical session event is named `app.session_started` AND is
  client-source-only, so a backend SDK cannot legally send it. The
  quickstart now tracks `purchase` (source const `backend`) with the
  schema-required props `amount`, `currency`, and `product`. Remaining
  stale `session_start` literals in tests, the crash example, and docs were
  updated to canonical names.
- Added `LoadOrCreateAnonymousID(path)`: an opt-in helper that loads or
  creates a UUIDv7 anonymous identifier persisted at the given file path
  (0600 permissions, parent directories created as needed). The ID is fully
  written to a private temp file and then published to the final path
  atomically without overwriting (a hard link, which fails on EEXIST instead
  of replacing the winner like a rename would), so the final path only ever
  appears complete: concurrent first runs racing on the same path converge
  on a single winner's ID, never overwrite each other, and never observe an
  empty or partially written file. A write failure (disk full and friends)
  only ever touches the temp file, which is cleaned up so later calls
  recover. The SDK never calls it implicitly and never writes files on its
  own.
- Added a minimal consent API: `Client.SetConsent(analyticsGranted bool)`
  and `Client.Consent()` with tri-state semantics {unknown, granted,
  denied}. Unknown leaves the pipeline fully open. Denied drops events at
  enqueue (`Track`/`Enqueue` return the new `ErrConsentDenied`) and clears
  every pending event — the queued backlog, any batch the worker has
  already pulled in-flight, and any batch publish already on the network
  (the HTTP request is aborted) — so events from before a denial never
  publish, even across a later re-grant (cleared and aborted events count as
  `Dropped`, never as `Published` or as failed batches, even when the
  re-grant lands before the aborted request returns). An explicit decision
  is posted to
  `POST {IngestURL}/v1/consent` with the batch transport credentials; the
  post is fire-and-forget for the caller but transmitted by a single
  per-client sender in call order, so deny-then-grant cannot arrive at the
  server reversed, and `Close` waits (bounded by its context) for decisions
  recorded before it to finish transmitting. Failures are logged quietly
  and never affect the local state. Consent state is in-memory only —
  integrators persist and re-apply it across restarts. Consent never rides
  the event envelope.
- Added optional `Config.UserID` / `Config.AnonymousID` default actor
  identity fields: used as envelope defaults for events that do not set
  their own identity, and as the consent `actor_identifier` (user ID
  preferred, else anonymous ID).
- Internal: extracted the UUIDv7 generator shared by crash IDs, anonymous
  IDs, and consent idempotency keys into `internal/uuidv7` (behavior
  unchanged).
- This is an early alpha pre-release. The API is unstable and may change
  before v1. Released as the `v0.4.0-alpha` git tag.

## v0.3.0-alpha — 2026-06-07 — universal envelope

- BREAKING: Removed the game-flavored `MatchID` field from the universal
  `Event` envelope. ShardPilot is a universal multi-tenant analytics platform;
  domain-specific context does not belong on the universal envelope.
- Migration: move any `Event.MatchID` usage into the existing `Props` map as
  `Props["match_id"]` (it is serialized to `props.match_id`, exactly as before).
  No other behavior changes — the wire payload is unchanged when you set
  `Props["match_id"]`.

  ```go
  // before
  client.Track(ctx, shardpilot.Event{Name: "match_end", MatchID: "m-123"})

  // after
  client.Track(ctx, shardpilot.Event{Name: "match_end", Props: map[string]any{"match_id": "m-123"}})
  ```

- This is an early alpha pre-release. The API is unstable and may change
  before v1. Released as the `v0.3.0-alpha` git tag.

## v0.2.0-alpha — 2026-05-24 — crash SDK alpha

- Adds `pkg/crash` with typed crash event types, UUIDv7 crash IDs, sanitized
  breadcrumbs, no-PII scrubbing, fatal/non-fatal emit APIs, default non-fatal
  sampling, and a crash reporting example.
- Keeps the existing v0.1.x analytics API unchanged.
- This is an early alpha pre-release. The API is unstable and may change
  before v1.

## v0.1.2 — Go 1.24 modernization

- Bumped the `go` directive to 1.24 for Swiss Tables hash map performance and
  Go 1.24 language features such as generic type aliases. Module surface
  unchanged.
- Earlier 1.23-pinned consumers MUST upgrade their Go toolchain to 1.24+
  before pulling v0.1.2.

## v0.1.1 — 2026-05-23 — early alpha

- Documentation re-cut. CHANGELOG and README cleaned up; module surface unchanged from v0.1.0.
- v0.1.0 is retracted in this version's go.mod so consumers get a warning if they pin v0.1.0 directly.
- This is an early alpha pre-release. The API is unstable and may change before v1.

## v0.1.0 — 2026-05-23 — early alpha

- Covers app-first ingest envelopes for workspace, app, environment, event
  timestamp, and session sequence fields.
- Sends event batches to `/v1/events:batch` with bearer-token authorization.
- Supports synchronous `Track`, bounded async `Enqueue`, `Flush`, `Close`, and
  in-memory stats.
- Provides bounded batching, capped batch size, and retry handling for
  retryable HTTP responses.
- Includes a basic backend example and Go CI coverage for the compatibility
  baseline and current toolchain.
- This is an early alpha pre-release. The API is unstable and may change before v1.
