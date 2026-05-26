# Gaggle UI

This branch starts the Gaggle UI as a small, zero-dependency dashboard prototype in
`examples/gaggle-dashboard.html`. It connects to Goose's existing WebSocket Controller and
uses the same commands that are already available to automation clients:

- `configjson` for current configuration and run mode.
- `metricsjson` for live aggregate metrics.
- `start`, `stop`, `shutdown`, `host`, `users`, and `runtime` for basic control.

## Design goals

The UI should be useful during a live load test, not only after a run finishes. It takes
inspiration from Locust's immediate control loop, k6/Grafana's real-time trend focus, and
Gatling's emphasis on readable latency and failure breakdowns.

The primary screens are:

1. **Overview**: current RPS, request count, failure rate, average latency, P95 latency, users,
   and live trend charts.
2. **Requests**: sortable endpoint-level request statistics with throughput, latency, and
   failure columns.
3. **Failures**: a focused view of failing endpoints and status-code distributions.
4. **Workers**: reserved for distributed health once the Manager exposes worker registration,
   heartbeat, and per-worker status through the controller API.
5. **Events**: controller command responses and connection state.

## Current limitations

The current prototype intentionally uses the existing WebSocket Controller rather than adding a
new server stack. This keeps the branch easy to review, but it means the first iteration is a
polling client over request/response commands.

The next protocol slice should expose a dashboard-friendly state endpoint or stream with:

- Manager lifecycle stage.
- Expected, connected, running, completed, and failed worker counts.
- Per-worker id, assigned user count, connection state, last status, and last metric timestamp.
- Current aggregate metric deltas so the UI does not need to infer RPS from repeated snapshots.

That API should remain aggregate-first. The Manager should not retain raw per-worker metric
history just to support the UI.

## Trying the prototype

Run Goose with the WebSocket Controller enabled, then open `examples/gaggle-dashboard.html` in a
browser and connect to the configured WebSocket endpoint, usually `ws://127.0.0.1:5117` for local
testing.

For a distributed run, connect the dashboard to the Manager process. The dashboard will show
aggregate Manager metrics; worker-level health will appear after the Gaggle controller state API
is added.
