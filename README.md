# ShardPilot for Go

Send analytics events from a Go backend to ShardPilot. The SDK uses only the
Go standard library and also supports crash reports and Remote Config.

## Installation

Use Go 1.25 or newer in a Go module. `v0.12.0` is the latest tag.

```sh
go get github.com/shardpilot/shardpilot-go@v0.12.0
```

## Send your first event

1. Choose a test app and environment. In the tracking plan, register
   `server_action` for the backend source with a string property named `action`,
   or use an existing backend event with its required properties.
2. Set `SHARDPILOT_INGEST_URL`, `SHARDPILOT_WORKSPACE_KEY`,
   `SHARDPILOT_APP_KEY` and `SHARDPILOT_ENVIRONMENT_KEY` from the setup
   wizard. Supply `SHARDPILOT_SERVICE_TOKEN` through your backend's secret
   store. Keep the service token out of client builds and logs.
3. Pass the player's recorded analytics choice to this function. Use
   `false` for an unknown or refused choice. This check happens before
   creating a client because the default backend configuration allows
   events while consent is unknown.

```go
package telemetry

import (
	"context"
	"os"

	"github.com/shardpilot/shardpilot-go"
)

func SendShardPilotEvent(ctx context.Context, eventName, userID string, props map[string]any, analyticsAllowed bool) error {
	if !analyticsAllowed {
		return shardpilot.ErrConsentDenied
	}

	client, err := shardpilot.NewClient(shardpilot.Config{
		IngestURL:      os.Getenv("SHARDPILOT_INGEST_URL"),
		ServiceToken:   os.Getenv("SHARDPILOT_SERVICE_TOKEN"),
		WorkspaceKey:   os.Getenv("SHARDPILOT_WORKSPACE_KEY"),
		AppKey:         os.Getenv("SHARDPILOT_APP_KEY"),
		EnvironmentKey: os.Getenv("SHARDPILOT_ENVIRONMENT_KEY"),
		AppVersion:     "1.0.0",
		Source:         shardpilot.SourceBackend,
	})
	if err != nil {
		return err
	}
	defer client.Close(ctx)

	if err := client.Track(ctx, shardpilot.Event{
		Name:   eventName,
		UserID: userID,
		Props:  props,
	}); err != nil {
		return err
	}
	return client.Flush(ctx)
}
```

Call the function from your backend with a live context and the choice
from your consent store. Import your local `telemetry` package and the
standard library's `errors` package alongside the SDK. Treat a skipped
event as an expected outcome and propagate configuration or network errors.

```go
err := telemetry.SendShardPilotEvent(ctx, "server_action", "tester-1",
	map[string]any{"action": "play"}, analyticsAllowed)
if errors.Is(err, shardpilot.ErrConsentDenied) {
	return nil // No event was sent.
}
return err
```

This example closes the client after the check. In a long-running service,
reuse a client, check the choice for each player before tracking, and flush
and close on shutdown. See [privacy and consent](REFERENCE.md#privacy--consent)
for the SDK's consent settings and withdrawal behavior.

## Check delivery end-to-end

Open **Data → DebugView** in the same app and environment. Look for
`server_action` with `action` set to `play` and check the event verdict.

## Batch verdicts

If nothing appears, check these in order.

- **No request** — Check the returned error. This example stops on
  `ErrConsentDenied`. Use a test account that has chosen to share analytics.
  Keep the context alive until the flush finishes.
- **Authentication refused** — Check that the service token belongs to the
  selected workspace, app and environment. A publishable key cannot replace
  a backend token.
- **HTTP 202 but no event** — The batch response can include individual
  rejections. Check the [event verdicts](REFERENCE.md#batch-verdicts), the
  registered source, the exact event name and the required property types.

## Experiments (dark, opt-in)

See [experiment setup](REFERENCE.md#experiments-dark-opt-in) for assignment
and exposure tracking.

## More examples and reference

- [SDK reference](REFERENCE.md) covers configuration, retry and storage,
  Remote Config, crash reporting, and upgrade notes.
- For a server-verified purchase, use the [typed purchase example](REFERENCE.md#quick-start-analytics)
  with a stable event ID. The [backend](examples/basic) and [crash reporting](examples/crash)
  examples are runnable.
- [Release notes](CHANGELOG.md) · [Security](SECURITY.md) · [License](LICENSE)
