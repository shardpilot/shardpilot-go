# Forward feedback from a trusted backend

Use `FeedbackSender` only when your feedback endpoint and dedicated
`feedback:write` API key are enabled. Keep that single-scope credential
on the server. Never embed it in a game or return it to a player.

## Before sending

Check that the player has granted consent and that it still applies.
Authenticate the caller and validate the submitted fields on your backend.
Reject extra fields and free text. Choose the destination and all three
IDs from your own configuration. The game cannot select them.

Use the complete HTTPS endpoint without a query or fragment. Bind the key
to that workspace, app and environment. Pass the original lowercase UUIDv7
operation ID supplied by the client. Issue a new ID for a new observation
only.

```go
sender := shardpilot.FeedbackSender{
    Endpoint:      endpoint,
    WorkspaceID:   workspaceID,
    AppID:         appID,
    EnvironmentID: environmentID,
}
item := shardpilot.Feedback{
    OperationID:    operationID,
    ThemeLabel:     "usability",
    SentimentLabel: "mixed",
}
status, err := sender.Send(ctx, apiKey, item)
```

| Field | Allowed values |
| --- | --- |
| Required `ThemeLabel` | `performance`, `reliability`, `usability`, `accessibility`, `content`, `billing`, `other` |
| Optional `SentimentLabel` | `positive`, `neutral`, `negative`, `mixed`, `unknown` |
| Optional `SeverityLabel` | `low`, `medium`, `high`, `critical`, `unknown` |

## Handle the result

A nil error means the receipt matched the selection and categories.
Status 201 means created and 200 means a matching replay. Check the error
even on a 2xx response. Status zero means no HTTP response was available.

The sender performs one request with a ten-second deadline, shortened by
an earlier context or client timeout. It does not follow redirects. A
timeout leaves the outcome unknown. If consent still applies, retry with
the same operation ID, selection and labels. Changing a label on a retry
can cause a conflict. Correct permanent errors before sending again.

## Verify locally

Run `go test -count=1 -run '^TestFeedbackForwarding$' .` from the module
root. This uses an in-memory HTTP transport and needs no live credential.
