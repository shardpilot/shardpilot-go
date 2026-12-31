---
name: shardpilot-go-integration
description: The long reference of the ShardPilot Go SDK (shardpilot-go) for a Go server or backend service; to connect a game server use connect-a-game — pinned install, credentials, the server-side consent posture, analytics events, remote config, the opt-in disk spool, crash reporting, and how to verify the integration end to end.
---

# Integrating the ShardPilot Go SDK

**To connect a game server, follow [connect-a-game](../connect-a-game/SKILL.md) and not this page.**

The install command uses the pinned release tag `v0.12.0` for this source. Install after its release announcement; tagging/publication follow the merged release PR. The Known limitations section below records the source review for this release.
The release retains compression, the 15-second flush default, independent retry pacing, goroutine-label sanitization and rejection history. Opt-in experiment integrations must follow the [migration from v0.6.4-alpha](../../../CHANGELOG.md#migration-from-v064-alpha): apply the variant before recording outcomes, allow asynchronous platform sealing, and declare the game's age band. Read the [experiment contract](../../../README.md#experiments-dark-opt-in) before enabling it; the default remains off.

**SCOPE: the DEFAULT configuration.** `v0.6.0-alpha` added three opt-ins that
change behaviour this guide states categorically, and it does not describe
them — each has a large contract of its own, documented on the field:

| opt-in | what it changes here |
|---|---|
| `Config.ConsentFloor` | intake under unknown consent, restart survival, receipt queueing/retry/ordering, whether admission waits on a receipt, and which actor a spooled event is gated on. It does NOT gate the forced-minor state — `SetConsentDecision(ConsentDecisionDeniedForcedMinor)` works in either mode |
| `Config.ExperimentsEnabled` | adds a background revalidation lane, so the SDK is no longer call-only-when-asked |
| `Config.RemoteConfigAttributesEnabled` | attributes ride the fetch, and a cached targeted response outlives the consent state that permitted it until the next SUCCESSFUL fetch — a failed or offline attempt leaves the targeted values serving |

If you enable any of them, read that field's godoc for its contract — a claim
below that contradicts it is describing the default, not a bug.

## What the SDK does today

`shardpilot-go` is ShardPilot's **server-side** Go SDK (backend/service tier),
stdlib-only with zero third-party dependencies. It:

- builds and sends app-first analytics event batches to
  `POST {IngestURL}/v1/events:batch` with bearer-token auth;
- sends crash reports (separate `pkg/crash` client) to
  `POST {base}/api/v1/crashes/ingest`, including automatic Go panic capture;
- records explicit analytics consent decisions (`SetConsent` / `ConsentState`) and
  transmits them to ShardPilot in the background;
- mints short-lived Mode-B per-user ingest JWTs (`SignIngestJWT`) for client
  SDKs to consume — a backend-only helper;
- offers an opt-in persisted anonymous ID helper (`LoadOrCreateAnonymousID`);
- fetches remote configuration on explicit call (`FetchRemoteConfig`) with
  never-fail typed getters over a durable last-known-good cache (see
  "Remote config");
- optionally spools retriably failed queued batches to disk and resends them
  across restarts (`Config.SpoolDir` — opt-in and strictly
  consent-grant-gated; see "Offline behavior / spool").

It deliberately does **not**: manage session lifecycles (`Event.SessionID` /
`Event.SessionSequence` are passed through verbatim), refresh remote config
on its own (no polling — every remote-config fetch is an explicit call;
experiment ASSIGNMENT is a separate dark opt-in, see below), write anything
to disk unless explicitly opted in (`SpoolDir` / `RemoteConfigCachePath` /
`LoadOrCreateAnonymousID`; the live consent state is restored from disk only
under `Config.ConsentFloor`), or auto-instrument anything. On
the network it sends telemetry and fetches remote config when asked — no
other calls, no automatic actions.

## Install

```bash
go get github.com/shardpilot/shardpilot-go@v0.12.0
```

- Requires **Go 1.25+** at the pinned tag.
- Four import paths:
  - `github.com/shardpilot/shardpilot-go` — core analytics, consent, Remote Config (package `shardpilot`);
  - `github.com/shardpilot/shardpilot-go/pkg/gameplay` — optional Gameplay Layer for game servers: per-player `Progression` handles and `Earn`/`Spend` resources (package `gameplay`);
  - `github.com/shardpilot/shardpilot-go/pkg/crash` — crash reporting
    (package `crash`);
  - `github.com/shardpilot/shardpilot-go/pkg/consentpolicy` — fail-closed plan validation (no plan is used in this release).
- **`v0.1.0` through `v0.1.2` are retracted** in `go.mod`; never pin them. **Do not reach back to an
  earlier tag at all**, and do not offer one as a fallback. Do not pin
  `v0.5.0-alpha` or `v0.6.0-alpha`; use `v0.6.1-alpha` or later (`v0.6.1-alpha`
  has no Go source difference from `v0.6.0-alpha`). `v0.4.0-alpha` and below predate most of what this skill
  documents. If you need a release without the features described here, wait
  for a later one.
- `IngestURL` is the base URL of the ShardPilot ingest deployment you were
  given, or of a local stack you run yourself. HTTPS is required outside localhost/loopback. The **analytics
  client only** can opt into private-network HTTP via
  `Config.AllowInsecurePrivateNetwork`, and only for private (RFC1918) **IP
  literals** — the SDK never resolves DNS names, so an internal hostname
  (e.g. a `.internal` alias) still requires HTTPS. The crash client has no
  such option and rejects any plain-HTTP URL outside localhost/loopback.

- **`HTTPClient`** — when set, every request this SDK makes goes through it
  (event-batch publishes, consent posts, remote-config fetches), so you can
  supply a pooled transport, a proxy, mTLS, or instrumentation. Nil keeps the
  SDK's internal clients. Two contracts survive injection: every attempt is
  still bounded by the SOONER of `HTTPTimeout` and your context deadline, and
  remote-config fetches still refuse to follow redirects (the SDK derives that
  client from yours with `CheckRedirect` pinned, sharing Transport and Jar).

## Consent-policy handoff

`v0.6.4-alpha` introduced a breaking change to the `pkg/consentpolicy` API from `v0.6.3-alpha`; that migration still applies when upgrading to this release.
Follow the [migration note](../../../CHANGELOG.md#migration-from-v063-alpha):
flags are nested, the old closed-choice and purpose getters are withdrawn,
and the resolver's complete body is required, including `signature: null`.
Use `AnalyticsChoiceDefault()` and `ExplicitGrantRequired()` for the choice:
strict fallback means ask with the choice defaulted off, and an explicit grant
under that fallback remains valid. The host still owns admission; this package
does not fetch a plan, grant consent or authorize ingestion.

No signature verification is available, so `Prepare` uses no plan and
`PlanUsed()` is always false. Its operation checks therefore report blocked;
asking for consent does not override them. `SOFT_OPT_OUT` and non-empty
`operation_blocks` are unreachable with the resolver's first release.

## Credentials

The analytics client selects the ingest credential by its configured source.

- **Client source:** set `PublishableKey`; leave `ServiceToken` empty. The
  publishable key authenticates both ingest and enabled app features. Publishable
  keys can record denials, while grants require a consent-write-capable service
  credential provisioned outside this SDK.
- **Server/backend source:** set `ServiceToken` for ingest and a separate
  `PublishableKey` for enabled app features. Never place a publishable key in
  `ServiceToken`. A server-tier ingest token starts with `sp_ingest_`, like a
  client ingest key; the SDK accepts that prefix here and the ingest server
  refuses a client-tier key on a server source.
- **Mode B JWT minting:** `SignIngestJWT` remains a backend helper for issuing
  short-lived tokens to clients with a token-provider integration. This Go
  client's static configuration does not accept those JWTs, and has no token
  provider. It does not fetch, store, or rotate the signing secret.

The crash client (`pkg/crash`) takes its own `ClientOptions.CrashKey` — an API
key with the `crash:write` scope.

Handling rules — non-negotiable:

- **Never hardcode tokens, API keys, or signing secrets** in source, config
  files, or examples. Read them from environment variables or a secret
  manager (`os.Getenv("SHARDPILOT_SERVICE_TOKEN")` in the samples below).
- The Mode-B signing secret and minted JWTs are bearer credentials: never
  compile the secret into a shipped client binary, never log either
  (`SigningKey` redacts itself under `%v`/`%+v`, but `key.Secret` printed
  directly still leaks).

## Init

```go
import "github.com/shardpilot/shardpilot-go"

client, err := shardpilot.NewClient(shardpilot.Config{
    IngestURL:     os.Getenv("SHARDPILOT_INGEST_URL"), // base URL, no path
    ServiceToken:  os.Getenv("SHARDPILOT_SERVICE_TOKEN"),
    WorkspaceKey:   os.Getenv("SHARDPILOT_WORKSPACE_KEY"),
    AppKey:         os.Getenv("SHARDPILOT_APP_KEY"),
    EnvironmentKey: os.Getenv("SHARDPILOT_ENVIRONMENT_KEY"),
    Source:        shardpilot.SourceBackend, // or SourceServer
    AppVersion:    "1.0.0",
})
if err != nil {
    return err
}
defer func() {
    // Close flushes pending events and consent receipts, bounded by its
    // context — always give it a deadline so a degraded ingest cannot
    // stall shutdown.
    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    _ = client.Close(ctx)
}()
```

Required: `IngestURL`, the source-appropriate credential, `WorkspaceKey`, `AppKey`, `EnvironmentKey`, and a
valid `Source` (`SourceClient` / `SourceServer` / `SourceBackend`).
`NewClient` rejects an `IngestURL` with a path, query, fragment, or userinfo,
and non-HTTPS URLs outside localhost/loopback (plain HTTP to a private
RFC1918 **IP literal** only, via `AllowInsecurePrivateNetwork` — hostnames
are never resolved). Optional tuning: `BatchSize` (default 25, max
100), `BufferSize` (async queue capacity, default 1000), `FlushInterval`
(default 15s — the longest a PARTIAL batch waits before it is published, not
a heartbeat: an empty batch publishes nothing, so an otherwise-silent process
makes no requests at any value. A full `BatchSize` publishes immediately,
`Flush()` publishes on demand, and retry pacing runs on its own clock),
`HTTPTimeout` (default 2s), `Logger`, `UserID`/`AnonymousID`
(default actor identity), `OnBatchResult` (see verification),
`RejectionCapacity` (non-positive values use 64 entries), the
remote-config fields (`RemoteConfigEnabled` + `AppURL` + `PublishableKey` +
`RemoteConfigCachePath`; see "Remote config"), the disk-spool fields
(`SpoolDir`, `SpoolMaxEvents`, `SpoolMaxBytes`, `OnSpoolDeadLetter`; see
"Offline behavior / spool"), `SchemaRevision` (an explicit declaration; see below), and
`DisableRequestCompression`. The SDK itself reads no environment variables.

**Request bodies over 1 KiB are gzip-compressed by default** — batch
publishes and consent writes both. A batch body is the same envelope keys
repeated per event, so it compresses hard: a 100-event batch measures 41.7 KB
down to 2.4 KB on the wire (17x), at ~36 microseconds and 2 allocations per
batch. WHERE that cost lands depends on the API: an `Enqueue`d batch is
published by the background worker so the caller pays nothing, while a
synchronous `Track` publishes on the CALLER's goroutine — so a single event
whose JSON exceeds the 1 KiB threshold (a large props payload) pays the
compression there. Most `Track` events are a few hundred bytes and never
cross it. Smaller
bodies are sent uncompressed, because gzip's 18 bytes of framing make a
single-event batch bigger rather than smaller.

Two things follow that matter when you integrate:

- **The ingest body cap applies to the UNCOMPRESSED body.** Compression buys
  throughput, not headroom — size batches against the decompressed JSON
  exactly as before.
- **You do not need to coordinate the rollout.** If the ingest deployment
  cannot read the coding it answers `400` with detail code
  `unsupported_content_encoding`, and the client latches compression off for
  the rest of the process and re-sends the same batch uncompressed. The cost
  of pointing a new SDK at an older server is one round-trip, not lost data.
  Set `DisableRequestCompression: true` to skip even that.

## Consent model — READ THIS FIRST, IT IS INVERTED

In this release, either consent setter accepts one optional
`shardpilot.ConsentNotice{NoticeVersion, NoticeLocale, PolicyVersion}`. Omit it
when unknown; all three fields are required when supplied. Version ids are
1–64 ASCII bytes of `[A-Za-z0-9._+/-]`; locale uses RFC 5646 syntax within 2–35
ASCII bytes and rejects case-insensitive duplicate variants and extension
singletons (RFC 5646 sections 2.2.5 and 2.2.6). Extension values and private-use subtags may repeat;
other locale validity requirements remain server-side. The SDK performs no
registry lookup or case normalization. Values are copied into each receipt for
retry/reload. For durable reload, wholly absent notice fields are legacy; present empty/null,
partial, ill-typed or invalid tuples are malformed. Denials send without them;
malformed grants never dispatch. Observe `consent_notice_invalid` through
`Stats.LastConsentError` and the log, with persistence failures taking precedence.
The existing unwitnessed/Unknown protection persists across restart; re-issue a
valid grant explicitly. Maintenance removes the rejected grant only after durable
rejection evidence exists, otherwise the corrupt bytes stay as evidence. No last
server-confirmed state history is added.

Never pass notice text. Invalid metadata refuses a grant with
`ErrInvalidConsentNotice` (`consent_notice_invalid`); a denial still applies,
omits the whole tuple and returns that warning with other applicable warnings.
The forced-minor-preserving no-op still creates no receipt. Existing calls
without the extra argument keep their behavior.

**SCOPE — read this before the bullets.** This section documents the
DEFAULT posture, with `Config.ConsentFloor` nil, which is unchanged from
`v0.5.0-alpha`. `v0.6.0-alpha` added `Config.ConsentFloor`, an opt-in that
switches this SDK to the consent-first behaviour the client SDKs
(Defold/Unity/Unreal) ship — and it changes MOST of what follows: intake
under unknown consent, whether a decision survives a restart, how receipts
are queued, retried and ordered, and whether admission waits on a receipt.
It does NOT change which consent states are reachable — the forced-minor
decision is available in either mode.

**This guide does not describe the floor's contract.** It is a large
surface with its own failure modes, and its authoritative documentation is
the `Config.ConsentFloor` godoc — read that, not this section, if you
enable it. What follows applies with the floor off.

**With the floor off, this SDK's consent posture is deliberately the
OPPOSITE of the consent-first client SDKs.** Those SDKs transmit nothing
while consent is unknown. This server-side SDK does the inverse:

- **`unknown` (initial state) = the event pipeline is fully OPEN.** The SDK
  transmits events immediately, with no consent recorded. The integrating
  server is the data controller here: **you must gate event submission
  upstream** — only hand events to this SDK for actors you are entitled to
  track. Do not port client-SDK assumptions ("unknown means nothing is
  sent") into a Go backend integration; here that assumption silently
  becomes "everything is sent".
- **`denied` = hard stop.** `SetConsent(false)` immediately makes `Track` /
  `Enqueue` return `ErrConsentDenied`, clears the pending queue (cleared
  events count as `Dropped`), and aborts any batch publish already in flight
  on the network. An ordinary grant re-opens only after prior purge debt clears
  and only when no forced-minor restriction remains.
- **Both setters return `(ConsentResult, error)`.** Nil error means local
  application; `result.Warnings` reports unfinished consent-record, receipt or
  purge work (`consent_persist_failed`, `consent_outbox_persist_failed`,
  `spool_purge_failed`). Refused calls return an error without changing the
  decision; `ErrConsentShutdown` also matches `ErrClosed`. An invalid actor
  permits local denial with warning `consent_actor_invalid` and no receipt, but
  its grant is refused. A successful local result is not server acceptance.
- **Forced-minor restrictions persist with `SpoolDir` in either mode.**
  Ordinary denial succeeds as a no-op: the getter remains
  `denied_forced_minor`, existing durability work remains owed, and no new
  receipt is minted. Ordinary grants remain refused after purge recovery or
  restart. Other default-mode states are memory-only; store the decision and
  re-apply it at startup. The opt-in consent floor restores all persisted states.
- **Consent receipts are fire-and-forget.** A `SetConsent` call also
  transmits the decision to ShardPilot in the background — but only when an
  admissible consent actor is configured: a client source uses
  `Config.AnonymousID` (kind `anon`); a server or backend source uses
  `Config.UserID` (kind `user_verified`), else `Config.AnonymousID` (kind
  `anon`). With neither set the decision is local-only; a client source with
  only `Config.UserID` refuses grants and keeps denials local. Receipts are sent by a single
  per-client sender in call order, buffered at most **16 pending decisions**
  (overflow discards the oldest; the newest decision wins server-side).
  Failures are only logged. `Close` waits (bounded by its context) for
  pending receipt sends.
- **There is NO receipts-before-batch guarantee.** `SetConsent(true)` does
  not synchronize admission: events flushed before the background consent
  write lands on the server are still treated as consent-unknown there. On a
  workspace with strict consent enforcement, the server then terminally
  suppresses each such event as `suppressed_no_consent` **inside the HTTP
  202** — the publish "succeeds" while delivering nothing, and no error is
  returned. The only ways to see this are the `Config.OnBatchResult`
  callback and the `Snapshot().ByStatus` breakdown
  (`EventStatusSuppressedNoConsent`). When admission must be guaranteed from
  the first event, record the grant server-side out-of-band (via a
  consent-write-capable service credential) before publishing. The receipt
  covers only the configured actor; events that override the actor per event
  (`Event.UserID` / `Event.AnonymousID`) need consent recorded for each such
  actor through that same service path.
- **Forced-minor denial is explicitly recorded through**
  `SetConsentDecision(ConsentDecisionDeniedForcedMinor)`. Both setters preserve
  that restriction once it exists; the boolean denial cannot relabel it.

## Sending analytics events

### Optional Gameplay Layer (`pkg/gameplay`)

When instrumenting a Go game server, wrap a `SourceBackend` core client with
`gp := gameplay.New(client)`. On shutdown call `gp.Close(ctx)` in place of
`client.Close(ctx)`, with a context that has a deadline: it repeats failed
deliveries until then. Every call
takes the player ID as its first argument, and callers own the returned
`*gameplay.Progression` handles (for example, eight handles for an eight-player
match). Existing typed helpers (`TrackPurchase`, `EnqueuePurchase`,
`TrackEconomyTx`, `EnqueueEconomyTx`, `Track`, `Enqueue`) keep their exact wire
bytes unchanged.

```go
import (
    "github.com/shardpilot/shardpilot-go"
    "github.com/shardpilot/shardpilot-go/pkg/gameplay"
)

gp := gameplay.New(client)

// StartProgression never returns nil; check p.Valid() / p.Err().
// kind must match ^[a-z_]{1,40}$ (no digits).
match := gp.StartProgression(playerID, "match", "arena_eight", &gameplay.StartOptions{
    Mode: "ranked",
    UUID: matchUUID, // optional non-nil RFC UUID; auto-generated UUIDv7 if omitted
})

// Server resources emit economy_tx v2 immediately (whole-number amount >= 1, no count).
// match_reward and tower_upgrade require a progression and set both progression_id and match_id.
err = gp.Earn(playerID, "gems", 5, "match_reward", &gameplay.ResourceOptions{
    BalanceAfter: gameplay.Float64(45),
    Progression:  match,
})

// Single terminal method with explicit Result (no default):
// ResultSuccess, ResultFailure, ResultDraw, ResultAbandoned, or ResultEnded.
// Call match.Reopen() to continue the same attempt (pauses elapsed time while closed).
err = match.Finish(gameplay.ResultSuccess, &gameplay.FinishOptions{
    Score: gameplay.Float64(8),
    Props: map[string]any{"placement": 1}, // keys starting with "sp_" are reserved
})
if errors.Is(err, shardpilot.ErrQueueFull) {
    // Refused calls change nothing: the match is still open, call Finish again later.
}
```

```go
// Typed verb for the backend-lane purchase event: builds the canonical
// event (amount / currency / product required; transaction_id, sku, quantity,
// store optional) and refuses on a client whose Source is not backend.
// EnqueuePurchase is the queued form.
err = client.TrackPurchase(ctx, shardpilot.Purchase{
    EventID:       receiptID, // idempotency key: reuse it on a redelivery or retry
    UserID:        userID,
    Product:       "starter_pack",
    Amount:        9.99,
    Currency:      "USD",
    TransactionID: storeTxID,
    Store:         "google_play",
})
```

The raw form is an alternative to the typed call, not a second call: each
`Track` is an event of its own with its own `event_id`, and the facts layer
counts each one.

```go
// Synchronous raw form: publishes now, returns the transport error.
err = client.Track(ctx, shardpilot.Event{
    ID:     receiptID,
    Name:   "purchase", // must be legal for your configured Source
    UserID: userID,
    Props: map[string]any{
        "amount":   9.99,
        "currency": "USD",
        "product":  "starter_pack",
    },
})

// Typed verb for the backend-lane economy_tx event (direction, currency_type,
// reason, positive integer amount; match_id when the reason is match-scoped).
err = client.EnqueueEconomyTx(shardpilot.EconomyTx{
    EventID: ledgerEntryID, // idempotency key, as for Purchase.EventID
    UserID: userID, Direction: shardpilot.EconomySink, CurrencyType: "gems",
    Reason: "shop_purchase", Amount: 120,
})

// Asynchronous raw form: bounded in-memory queue, background flush worker.
err = client.Enqueue(shardpilot.Event{Name: "economy_tx", UserID: userID, Props: props})
// err is ErrQueueFull when the buffer (BufferSize) is full — the event was dropped.

_ = client.Flush(ctx) // force-drain the queue now
```

Facts that keep integrations correct:

- **Event names are schema-checked per source.** Pick canonical events whose
  schema allows your configured `Source`; e.g. `purchase` / `economy_tx` are
  backend-source events, while session/screen events are client-source-only.
  An unregistered `event_name` is refused with code `schema_not_found` and is
  not stored: as that event's `rejected` status when another event of the
  batch is registered, or as an HTTP `400` for the whole batch when none is.
- **`SessionID` is required for non-`backend` sources.** This SDK does not
  manage sessions; with `SourceClient`/`SourceServer` you must set
  `Event.SessionID` (and a monotonic `Event.SessionSequence`) yourself, or
  the batch is rejected.
- **Event IDs and timestamps are stamped once at intake** (`Event.ID`
  auto-generated when empty), so a retried batch is de-duplicated by the
  server instead of double-counted. A batch never carries one ID twice: a
  repeat of an event the client still holds is answered as accepted, not sent,
  and counted in `Stats.Duplicates`.
- **A permanent (non-retryable 4xx) failure drops the whole batch** — e.g.
  one invalid event takes down its batch.
- **Only queued publishes are retried.** The background flush worker retains
  a batch that failed retryably (429/5xx or transport error) and retries it,
  honoring the server's `Retry-After` hint; a retryable failure **without** a
  hint paces itself with full-jitter exponential backoff on its OWN clock,
  independent of `FlushInterval` (every failure — the first included — waits
  at least 1s, with the ceiling doubling from the third consecutive failure
  up to 60s, reset on success). With
  `SpoolDir` set such batches also spool to disk as crash insurance (see
  "Offline behavior / spool"). Synchronous `Track` does **not** retry and
  never spools: it publishes once and returns the error, so `Track` callers
  own their own retry/error policy (`HTTPStatusError.RetryAfter` carries the
  server's hint to honor).
- **Schema-revision declaration is off by default.** A writer released with its
  schema may set `Config.SchemaRevision` to that schema's revision. Only an
  explicit value sends `X-ShardPilot-Schema-Revision`, on the batch route only;
  empty or whitespace-only values send no header. There is no compiled-in
  default digest or separate disable switch. Follow the migration table when
  moving from an earlier release.
- Non-2xx responses surface as `*shardpilot.HTTPStatusError` with the
  server's machine-readable `ErrorCode` (e.g. `unauthorized`,
  `validation_error`, `rate_limited`), per-field `Details`, and `RetryAfter`.

## Remote config

Available since `v0.5.0-alpha` — **explicit fetch only**. Set `RemoteConfigEnabled: true` and configure
`AppURL` (a dedicated config origin, never the ingest URL) plus
`PublishableKey` (a publishable `sp_ingest_` client key — remote config is **never**
authenticated with `Config.ServiceToken`; a Mode-B JWT cannot fetch config), and
usually `RemoteConfigCachePath` (durable last-known-good cache file) plus a
persisted `Config.AnonymousID` — it supplies the fetch's `client_id` only
while consent is granted. Configuring it remains required: without one every
fetch fails `client_id_unavailable`.

```go
res, err := client.FetchRemoteConfig(ctx) // one GET, ETag-revalidated
speed := client.RemoteConfigNumber("scroll_speed", 1.0)
```

- **The SDK never refreshes on its own** — no polling, no experiment
  assignment, no client-side rule evaluation. Call `FetchRemoteConfig(ctx)`
  when the service wants fresh values.
- **Typed getters never fail**: `RemoteConfigString` / `RemoteConfigNumber`
  / `RemoteConfigBool` return the caller's default on a missing key AND on a
  type mismatch; `RemoteConfigValue` / `RemoteConfigVersion` are comma-ok;
  `RemoteConfigValues` snapshots the whole map. All read the in-memory
  snapshot only — never the network, never an error — and serve cached
  values before (and without) any fetch when their persisted scope matches
  startup consent. Anonymous requests use an empty client ID in the cache
  scope; identified and anonymous requests never share records or validators.
  Responses keep their dispatch scope across consent changes. The single
  cache file may be replaced by a successful fetch in the other scope.
- **Transient failures serve the cache**: offline, `408`, `429`, `5xx`, or a
  malformed/oversized body returns the cached snapshot as a success with
  `FromCache=true` and a `Reason` code (or fails with that code when no
  usable cache exists). **`401`/`403` fail closed** — the cache is never
  served for that fetch (a revoked key must not keep supplying
  configuration), though the cached record survives for later fetches under
  a valid credential. Any other status (`404`, `3xx`, other `4xx`) is a
  permanent error; redirects are not followed on this route.
- **Retry policy (`v0.10.0`):** only a positive `429`/`5xx` server hint creates
  a window, separately per consent scope, without local backoff or a floor.
  Both delta-seconds and HTTP-date retain the 24-hour cap. A terminal scope
  remains closed across explicit transient refetches and fenced responses
  until an installed valid fresh/304 response or a new client/session.
  A success in the other scope does not reopen it, and a departed-scope
  response cannot install or arm a window. `408` stays transient;
  caller cancellation still returns its context error without state changes.
- **Available in every consent state**: all requests use
  `/config/v1/{workspace_key}/{environment_key}`. Granted consent carries
  a safe anonymous ID in `X-ShardPilot-Anonymous-Id`; it never enters the URL.
  After configuration trimming, control bytes or DEL select the identifier-free
  cache scope; valid UTF-8 is preserved. Unknown, denied and forced-minor denied omit
  the identity header, host user ID and targeting attributes. Publishable-key
  authorization remains present. Denial leaves the getter snapshot available
  until a later successful fetch replaces it. `RemoteConfigCachePath` works
  without `SpoolDir` and never enables consent persistence.
- **Targeting attributes are dark and opt-in** — and, unlike the
  fetch itself, granted-only: `RemoteConfigAttributesEnabled: true` plus
  `SetRemoteConfigAttributes(map[string]string)` makes fetches carry the
  experiment attribute vocabulary (`geo`, `app_version`, `device_type`,
  `install_date`, `user_segment`, `custom_attribute_<name>`; ≤512-byte
  values, 64-attribute cap, sorted; out-of-vocabulary keys dropped, never
  sent) as query parameters for server-side delivery rules. Attributes ride
  ONLY while consent is granted — unknown or denied consent (forced-minor
  included) fetches identifier-free and attribute-less and serves the
  untargeted defaults. Default `false`: requests carry no attributes and the
  setter is inert. The client-ID path remains consent-gated independently.

## Crash reporting (`pkg/crash`)

Separate client, separate credential (`CrashKey` with `crash:write`):

```go
import "github.com/shardpilot/shardpilot-go/pkg/crash"

crashClient, err := crash.NewClient(crash.ClientOptions{
    CrashURL:  os.Getenv("SHARDPILOT_CRASH_URL"), // base URL, no path
    CrashKey:  os.Getenv("SHARDPILOT_CRASH_KEY"),
    App:       crash.AppInfo{Key: "<YOUR-APP-KEY>", Version: "1.0.0"}, // required for auto-capture
    CrashComponent: "<COMPONENT-SLUG>", // e.g. which service in a multi-repo product
    OnResult:  func(r crash.Result) { /* see verification */ },
})
```

- `Emit(ctx, event)` — non-fatal report. The default keeps every valid
  report, including the first report per client. Pass an explicit custom
  `Sampler` to opt into sampling; a sampled-out call returns `nil` without
  a request or `OnResult` callback.
- `EmitFatal(ctx, event)` — fatal report, never sampled, always transmitted.
- `defer crashClient.Recover(ctx)` at each goroutine / request-handler
  boundary — captures a panic as a fatal crash with pre-symbolicated Go
  frames, sends it synchronously (best-effort, detached from the caller's
  cancellation), then **re-panics** so normal crash behavior is preserved.
- `CapturePanic(ctx, recovered)` — reports an already-recovered panic value
  without re-panicking.
- `RecordBreadcrumb(name)` — ring buffer attached to subsequent events.
- Events are PII-scrubbed and sanitized before send; retries default to 2
  attempts with backoff, honoring `Retry-After`.
- `Event.AnonymousID` / `Event.SessionID` — optional pseudonymous actor keys,
  omitted from the payload when unset. Setting an anonymous id is what lets a
  crash be counted against an active-user denominator, honour a per-subject
  diagnostics opt-out, and be reached by a per-subject erasure. Use the SAME
  anonymous id the analytics client uses, or the two will not join. The value
  is hashed server-side; the raw id is not stored on the occurrence.
  `ClientOptions.AnonymousID`/`SessionID` set a client-wide default (per-event
  wins, like `Source`), but **leave the client-wide value unset in a normal
  backend service**: one process serves many players, so a process-wide
  identity attributes every crash to one synthetic actor. Set the per-event
  field from the request being served. A raw ACCOUNT id is not carried at all —
  crash ingest is API-key authenticated, so a client-asserted account id is
  unverified and never becomes the actor key. A malformed value drops the
  field, never the report.
- **Two auto-capture opt-ins, both DARK by default** (while off the
  auto-captured wire shape is byte-identical, and manual `Emit`/`EmitFatal`
  events are never touched by either). Enable them only with this SDK's
  client-side consent gate and durable spool in place:
  - `ClientOptions.DebugIDFillEnabled` attaches the RUNNING BINARY's identity as
    the event's single `modules[]` entry — base name plus a debug id read from
    the binary (ELF GNU build-id as lowercase hex, the identity `dump_syms`
    emits, falling back to the lowercase-hex SHA-256 of the Go build id). It is
    what joins a crash to symbols uploaded under that id. Resolved once at
    `NewClient`; on a non-ELF platform, an unreadable binary or one with no
    usable id the fill is skipped and capture proceeds unchanged (reported
    through `ClientOptions.Logger` when one is configured).
  - `ClientOptions.AllGoroutineCaptureEnabled` snapshots every goroutine at
    panic time as additional pre-symbolicated `threads[]`, each named by
    goroutine id with its scheduler state. Bounded: 64 threads, 256 total
    frames, at most 16 frames per non-crashing goroutine.
- The crash `IngestURL` must be HTTPS outside localhost/loopback — unlike
  the analytics client, there is **no** private-network HTTP option here.

**There is no client-side consent gating in `pkg/crash`** — no opt-out
switch, no consent check before send (crash reporting operates as a
server-posture legitimate-interest plane; gate upstream if your product
needs an opt-out). Consent is enforced **server-side**: when the actor's
consent is withheld, the ingest returns 2xx but does not store the crash,
and that surfaces as `Result.Suppressed == true` in the `OnResult` callback
(also logged). A 2xx alone is not delivery confirmation.

## Offline behavior / spool

**Default: none.** With `SpoolDir` unset the analytics queue is in-memory
only (bounded by `BufferSize`): events still buffered when the process dies
are lost, events dropped on queue overflow (`ErrQueueFull`) are lost, and
nothing replays across restarts.

**Opt-in bounded disk spool** (`Config.SpoolDir`): queued batches that fail
retryably (`429`/`5xx`/network) are persisted and resend before fresh events
on later flushes — including after a restart — as byte-identical envelopes
the server de-duplicates by `event_id`. Terminal outcomes never spool, and
synchronous `Track` failures never spool. Facts:

- **Caps and drops**: 2000 events / 1 MiB by default (oldest evicted first),
  plus a seven-day local intake-age cap and a 15-minute retry window after
  an ambiguous delivery. Definite offline failures do not start that window;
  host event timestamps cannot extend either clock. Old records without local
  clock metadata expire. Deduplication is best effort; every event dropped undelivered
  (capacity, expiry, terminal outcome, consent) fires
  `Config.OnSpoolDeadLetter`. `Stats.Spooled` counts only durably written
  events.
- **Resends settle by the response's per-event verdicts**: only confirmed
  deliveries count as resent — a per-event `rejected` or consent-suppressed
  outcome dead-letters with the matching class (a `202` alone is not
  delivery confirmation).
- **Disk participation is strictly consent-grant-gated — the
  open-under-`unknown` live posture does NOT extend to disk.** Spool writes
  and startup loads require a **persisted** `SetConsent(true)` grant scoped
  (via digest) to the configured (workspace, environment, `UserID`,
  `AnonymousID`) actor. Under any other state — including the initial
  `unknown` — nothing touches disk: would-have-spooled batches surface via
  `OnSpoolDeadLetter` with the consent class while the normal in-memory
  retry continues, and a persisted record in any non-granted or other-actor
  state is purged. An event whose per-event `Event.UserID` /
  `Event.AnonymousID` override differs from the configured actor never
  spools — it dead-letters instead.
- **One client per `SpoolDir`** is the supported topology (concurrent
  sibling writers are merge-tolerated as a safety net, surfaced via
  `Stats.SpoolForeignMerged`, not a feature).
- **Crash reports still have no offline replay** — a crash report that
  cannot be sent at capture time is lost.

Call `Flush(ctx)` at checkpoints and `Close(ctx)` on shutdown to bound the
loss window. If at-least-once delivery matters end to end, keep your own
durable record upstream of the SDK.

## Verify your integration

`client.Rejections()` exposes copied per-event rejection
history without a hook; `Snapshot().Rejected` remains cumulative and
`Snapshot().LastError` identifies the latest recorded failure or rejection.
Parsed `202` responses still return nil from `Track` and `Flush`. The ring
survives `Close` for inspection but is not persisted; a new client starts empty.
A configured `OnBatchResult` owns diagnostics, otherwise `Logger` receives
each rejection, otherwise the standard logger emits bounded warnings. Rejections
and counters are available inside `OnSpoolDeadLetter`; rejection warnings and
`OnBatchResult` run after spool settlement finishes. See
[Batch verdicts](https://github.com/shardpilot/shardpilot-go#batch-verdicts).

Run against your dev/staging deployment credentials, then check each item:

1. **Wire the result surfaces before testing.** Set `Config.OnBatchResult`
   (analytics) and `ClientOptions.OnResult` (crash) to log what the server
   actually reported — errors alone cannot show suppression.

   ```go
   cfg.OnBatchResult = func(r shardpilot.BatchResult) {
       log.Printf("batch: accepted=%d rejected=%d duplicates=%d", r.Accepted, r.Rejected, r.Duplicates)
       for _, e := range r.Events {
           log.Printf("event %s: %s %s %s", e.EventID, e.Status, e.Code, e.Message)
       }
   }
   ```

2. **Analytics round trip.** `Track` one test event valid for your `Source`
   and confirm: the returned error is `nil`, and `OnBatchResult` reports the
   event with `Status` `shardpilot.EventStatusAccepted` (`"accepted"`). Use a
   registered event name: an unregistered one is not stored. Sent alone it
   fails the whole batch with an HTTP `400`, so `Track` returns an error;
   beside a registered event it comes back as
   `shardpilot.EventStatusRejected` with `Code` `schema_not_found`. The
   `observed` status is retired and the SDK has no constant for it.
   Cross-check `client.Snapshot()`: `Published` incremented and
   `Snapshot().ByStatus` counting your event's status.
3. **Consent suppression check.** If `OnBatchResult` shows
   `shardpilot.EventStatusSuppressedNoConsent` (`"suppressed_no_consent"`),
   the actor's consent is withheld server-side and the 202 was NOT
   delivery. That has two distinct causes — determine which before acting:
   either **no decision is recorded** and the workspace enforces strict
   consent, or the actor has an **explicitly recorded denial** (which
   suppresses regardless of workspace mode). If the actor genuinely
   consented, record the grant server-side (see the consent section) and
   re-test until the status is `accepted`. If the denial is real, the
   suppression is correct behavior — leave it in place; never overwrite an
   opt-out just to make a verification pass.
4. **Failure visibility.** Point `ServiceToken` at an invalid value once and
   confirm `Track` returns a `*shardpilot.HTTPStatusError` whose `ErrorCode`
   is `unauthorized`/`forbidden` — proves your error handling surfaces real
   causes. Restore the real token.
5. **Crash round trip.** Use `Emit` with default options for a synthetic
   non-fatal event, or `EmitFatal` for a synthetic fatal event. Confirm the error is `nil` and
   `OnResult` received a `crash.Result` with a non-empty `CrashID` and
   `Suppressed == false`. If `Suppressed` is `true`, the server accepted but
   did not store it (actor consent withheld server-side).
6. **Panic capture.** In a throwaway binary, `defer crashClient.Recover(ctx)`
   around a deliberate panic; confirm the process still crashes (re-panic)
   and the report shows up with your `App.Key`/`Source` and Go frames.
7. **Shutdown.** Confirm your service calls `Close(ctx)` with a timeout on
   shutdown, and that `Close` returns `nil` (pending events + consent
   receipts flushed within the deadline).
8. **SDK identity on the wire.** Every request the SDK makes carries
   `X-ShardPilot-SDK: go/<version>`, the release the SDK was cut from. If
   you capture traffic or front the SDK with a proxy, confirm the header is
   present and names the version you pinned; it is a constant in the SDK and
   never comes from your configuration.

## Known limitations (source reading 2026-10-02 for `v0.7.2-alpha`)

**Same scope as the consent section: these describe the DEFAULT posture,
with `Config.ConsentFloor` nil.** Several of the consent-related bullets
below do not hold with the floor enabled — its contract is the
`Config.ConsentFloor` godoc, not this list.

Rechecked all nine existing limitations against SDK source at `44284e59`
on 2026-10-02, including the six changed non-test Go files since
`v0.7.1-alpha`. They still hold: `v0.7.2-alpha` adds experiment age-withdrawal,
fact-key history and pending age-declaration handling without changing the
default delivery, consent, remote-config or crash limits below; the final
two bullets make the experiment storage and in-flight withdrawal boundaries
explicit. `Config.ConsentFloor` applies to the analytics client, not
`pkg/crash`. Server permission requirements and deployment enablement are
qualified below: this source review does not establish the deployed server's
state.

Stated plainly so integrations are designed around them, not surprised by
them:

- **Durable delivery is opt-in and partial.** The queue is in-memory.
  `SpoolDir` can persist retryably failed worker batches, caller-abandoned
  flushes, and the shutdown remnant left by `Close`, subject to its consent,
  actor, retention, capacity and successful-write gates. Appending requires
  a live grant and its persisted record. Abrupt process death loses events
  that have not reached disk; crash reports have no offline replay.
- **Default-mode restart recovery is limited to forced-minor denial.** With
  `SpoolDir`, a scoped `denied_forced_minor` record restores that restriction.
  Other default-mode live consent states are not restored; re-apply those on
  startup yourself. The opt-in consent floor restores other persisted states.
- **Consent receipts have no delivery guarantee**: fire-and-forget, 16-entry
  pending buffer with oldest-dropped overflow, failures only logged, no
  per-receipt success signal, and no ordering guarantee relative to event
  batches (`SetConsent(true)` does not wait for server acknowledgement
  before allowing events).
- **Grant permissions are a server contract.** The `SetConsent` godoc
  requires a consent-write-capable service credential for grants and limits
  Mode-A publishable keys to denials. The SDK posts using the source-appropriate ingest credential;
  server enforcement is not verified by this SDK source review. Confirm
  that contract for your deployment before relying on receipt acceptance.
- **Forced-minor denial uses the typed setter.** Once present, either setter
  preserves it: ordinary denial is a no-op and ordinary grant is refused.
- **Ordinary remote config is explicit-fetch-only** — no background refresh,
  and every fetch requires configured `Config.AnonymousID`, sent as
  `X-ShardPilot-Anonymous-Id` only while granted. The SDK
  consumes the returned values rather than evaluating delivery rules.
  Since `v0.6.0-alpha`, `Config.ExperimentsEnabled` and
  `Config.RemoteConfigAttributesEnabled` are available and default `false`.
  The experiment consumer has a separate background revalidation loop;
  the attribute flag alone uses the ordinary remote-config route.
  Experiment deployment enablement is not verified here: the SDK handles
  401/403 as authorization failures, but source inspection cannot establish
  which response your workspace will return. Confirm server enablement and
  credential scopes before enabling the experiment consumer.
- **Whole-batch loss on a permanent HTTP 4xx** — when the endpoint rejects
  the batch with such a status, the worker drops it without recovering valid
  members. This does not describe a successful 202 response's per-event
  rejections, which are retained in `Rejections()` and exposed through
  `OnBatchResult`, or a locally unserializable event, which is isolated from
  its batchmates. HTTP 429 remains retryable.
- **Custom non-fatal sampling is opt-in.** The default keeps every valid
  report. A custom sampler can drop an `Emit` with `nil` and no `OnResult`;
  successful ingest also returns `nil` but invokes `OnResult` when configured.
  `EmitFatal` bypasses sampling.
- **No built-in client-side crash consent gate** — `pkg/crash` does not use
  the analytics consent state. `Result.Suppressed` reports the server's
  response; the server's actual suppression policy is not verified here.
- **One client per `SpoolDir`, across all processes.** Experiment subjects,
  assignments and fact-key history share files, but withdrawal and re-mint
  coordination belongs to one client instance. A second client can retain an
  old subject or assignment, keep facts another client withdrew, or lose
  fact-key history its own queued facts still need. The spool's merge-on-save
  safety net does not make a shared directory a supported topology.
- **Age withdrawal cannot recall an experiment fact already handed to the
  transport.** It may already have been delivered. The client removes the
  matching subject/experiment's owed, queued and spooled facts and prevents
  their retry or re-spooling; this is not a server-side erasure guarantee.
