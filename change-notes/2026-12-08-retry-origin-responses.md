# Retry responses without a ShardPilot error code

In the README's batching and consent outbox descriptions, document that HTTP
`404` and `421` without a ShardPilot error code use the existing retry schedule
and delivery limits. Retries reuse the event IDs and consent receipt keys from
the original attempts. A `404` or `421` with a ShardPilot error code is terminal.

The contributor test commands remain the same.
