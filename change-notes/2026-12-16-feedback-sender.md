# Forwarding feedback from a trusted server

For README.md, configure `FeedbackSender` with the complete HTTPS endpoint
and the workspace, app and environment IDs from trusted server settings.
Keep the single-scope `feedback:write` API key on the server. Use this only when the endpoint
and key are enabled. Check player consent before forwarding.

Pass a `Feedback` value to `sender.Send(ctx, apiKey, item)`. Keep the original
UUIDv7 operation ID, theme and optional sentiment and severity labels on
retry. A nil error acknowledges creation (201) or replay (200). A timeout
leaves the outcome unknown. The sender does not follow redirects or retry.

For AGENTS.md, preserve the closed category set, server-owned scope, stable
operation ID, and refusal of unrelated success pages.
