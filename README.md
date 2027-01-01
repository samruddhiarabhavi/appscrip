# FleetOps
Python 3.10+, no dependencies.

    python app.py                  # http://127.0.0.1:8000
    python sim.py                  # second terminal
    python -m unittest test_app

Settings (environment): DB, HOST, PORT, DEVICE_SECRET, WEBHOOK_URL, MAX_PENDING.
To try failures: stop `app.py` for a minute and restart it; set WEBHOOK_URL=http://127.0.0.1:9 to break notifications.

## Architecture
```mermaid
flowchart LR
 D[Devices with buffer] -- HTTP batches --> I[Ingest and validation]
 I --> Q[(SQLite: event inbox)]
 Q --> W[Rule worker] --> N[(Incidents and outbox)]
 T[Silence timer] --> N
 N --> S[Notifier with retry] --> X[Webhook]
 Q --> U[SSE snapshots] --> B[Dashboard]
 N --> U
 B -- ack, resolve, rules --> N
```

## Protocol
POST /events with headers X-Device-Id and X-Device-Token (HMAC of the id), body a list of up to 500
`{event_id, type, ts, payload}`. 202 means stored: delete from the buffer. 429, 5xx or no reply: keep and resend
with the same event_id. 400 means the batch can never succeed. Invalid items are recorded and skipped.

## Guarantees and decisions
- At-least-once delivery, deduplicated on (device, event_id). Rule effects commit with the processed flag, so a crash cannot half-apply them.
- One active incident per rule and device, enforced by a unique index.
- Order: rules look at single events, so arrival order is safe. An event timestamped before an incident was resolved attaches to it.
- Silence uses server receive time, so wrong device clocks cannot fake liveness. A restart gives a grace period.
- Notifications are at-least-once through an outbox, with backoff, 10 attempts and an Idempotency-Key.
- A processing error is retried 5 times, then counted as a dead event.
- Why was there no incident? GET /decisions?event_id=..., and GET /rejected.

## Alternatives and trade-offs
- HTTP over MQTT: simple acknowledgements and easy to test; MQTT suits constrained devices and commands to devices.
- SQLite over Postgres plus a broker: one process, durable, no setup; but a single writer and single node.
- SSE with full snapshots each second: reconnection needs no replay logic; bandwidth grows with operators.

## Limitations
No operator login or roles (binds to localhost), no TLS, one shared device secret, no rule edit or delete,
no retention, simulator buffer is lost if it exits, no replay button for dead events or failed notices,
rules do not apply to past events, notifications go to one webhook (no per-operator routing), online means seen within 15 s.

## Deployment, monitoring and scaling
Pilot: one VM or container with a persistent disk, a TLS reverse proxy with operator SSO, backups (Litestream).
Alert from /health, backlog age, dead and unsent counts, 429 rate and disk space, using an external monitor.
Growth: Postgres, stateless ingest nodes, a queue partitioned by device id, separate workers
(FOR UPDATE SKIP LOCKED), per-device secrets, and pushed deltas in place of snapshots.
"# appscrip" 
