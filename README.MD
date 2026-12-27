# webhook

A multi-tenant webhook delivery service in Go. Accepts events over HTTP and delivers
them to customer-registered endpoints with at-least-once semantics, retries with
backoff, signed payloads, and a dead letter queue.

**Status: in progress.** Milestones 0 through 3 are complete — infrastructure, the
ingest API, the transactional outbox, the Kafka relay, and the dispatcher fan-out.
See [Roadmap](#roadmap) for what's built and what isn't.

---

## Why this exists

Reliable webhook delivery is deceptively hard. The naive version — write to the
database, then POST to the customer — fails in ways that are invisible until they
matter: the process dies between the write and the send, a customer's endpoint hangs
and starves the worker pool, a retry storm hits an endpoint that's already struggling,
or the same event arrives twice and nobody notices because nothing was measuring it.

I've run a change-data-capture pipeline in production that had several of these
properties and no instrumentation to tell us which ones were biting. This project is
that system rebuilt deliberately, with the delivery guarantees made explicit and the
failure modes measured rather than assumed.

---

## Architecture

```
                    ┌──────────────┐
  POST /v1/events   │  ingest-api  │  ── one tx ──▶  events + outbox   (Postgres)
  ─────────────────▶│              │
                    └──────────────┘

                    ┌──────────────┐
                    │    relay     │  polls outbox (FOR UPDATE SKIP LOCKED)
                    │              │  ──▶ Kafka topic: events.v1
                    └──────────────┘

                    ┌──────────────┐
                    │  dispatcher  │  Kafka consumer group
                    │              │  fan out event ──▶ one delivery per endpoint
                    └──────────────┘

                    ┌──────────────┐
                    │   delivery   │  bounded worker pool
                    │   workers    │  ──▶ HTTP POST to customer URL
                    │              │  ──▶ record attempt, retry, or DLQ
                    └──────────────┘
```

The transactional outbox is the core of it: the event and its outbound message are
written in a single Postgres transaction, so there is no window where the event exists
but the message was never published. The relay picks up unpublished rows and pushes
them to Kafka separately.

The dispatcher consumes that topic and fans each event out into one `deliveries` row
per subscribed endpoint. A `UNIQUE (event_id, endpoint_id)` constraint makes the
fan-out idempotent, so a redelivered message — from a consumer rebalance or the relay's
at-least-once publishing — adds nothing.

---

## Stack

| | |
|---|---|
| Language | Go (standard library `net/http`, no web framework) |
| Database | PostgreSQL via `database/sql` + `pgx/v5` — no ORM |
| Streaming | Apache Kafka in KRaft mode |
| Migrations | `golang-migrate`, run explicitly rather than at startup |
| Observability | Prometheus (planned, M6) |

Design choices and the reasoning behind them are logged in
[`DECISIONS.MD`](DECISIONS.MD).

---

## Running locally

Requires Docker and Go 1.22+.

```bash
# start Postgres and Kafka
docker compose -f infrastructure/infrastructure.yaml up -d

# configure
cp .env.example .env

# apply schema
migrate -path migrations -database "$DATABASE_URL" up

# create Kafka topics (idempotent, safe to re-run)
./infrastructure/scripts/create_topics.sh

# run
go run ./cmd/server
```

Two health endpoints, deliberately separate:

```bash
curl localhost:8080/health   # liveness  — 200 if the process is alive
curl localhost:8080/ready    # readiness — 503 if Postgres is unreachable
```

---

## Deploying to the home server

[`infrastructure/deploy.yml`](infrastructure/deploy.yml) installs Docker, copies the
last commit, applies migrations and starts everything. Safe to re-run. Uncommitted
changes are not deployed. The server needs Ubuntu 22.04+, SSH and Tailscale.

```bash
ansible-playbook -i ubuntu-home-server, -u <ubuntu-user> -K infrastructure/deploy.yml
```

Ports are shared on the tailnet only. Do not expose them publicly: Grafana has no
login and the API has no authentication.

---

## Observability

The compose file also starts Prometheus, Tempo and Grafana.

| | URL |
|---|---|
| Grafana (dashboard: Webhook Service) | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| Raw metrics | http://localhost:8081/metrics |

Set `OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318` in `.env` to send traces
to Tempo. To follow one event end to end, search Tempo for `{ span.event.id = 123 }`:
it returns the ingest request, the publish and fan-out, and every delivery attempt.
On the latency charts, the dots are exemplars; click one to open that trace.

### Load test

```bash
psql "$DATABASE_URL" -f infrastructure/scripts/seed_loadtest.sql   # 15 endpoints, one scenario each
go run ./cmd/sink                                                  # fake customer endpoints on :9000
go run ./cmd/loadgen -n 50000 -c 50 -apps 1,2,4
```

The sink's paths are scenarios: `/ok`, `/mixed` (200, 204, 500, 503, 404,
dropped connections, slow, timeouts), `/slow`, `/down` (trips the circuit
breaker), `/gone` (410, dead on the first attempt). See `cmd/sink/main.go`.

---

## Roadmap

- [x] **M0** — Infrastructure, config, connection pooling, health/readiness, migrations
- [x] **M1** — Ingest API with idempotency keys, transactional outbox write
- [x] **M2** — Relay: outbox poller using `FOR UPDATE SKIP LOCKED`, publish to Kafka
- [x] **M3** — Dispatcher: Kafka consumer, idempotent fan-out to endpoints
- [x] **M4** — Delivery workers: bounded pool, HMAC signing, timeouts, graceful shutdown
- [x] **M5** — Retries with exponential backoff and jitter, DLQ, replay endpoint
- [x] **M6** — Prometheus metrics: delivery latency, attempts by status, consumer lag
- [ ] **M8** — Load testing and measured throughput/latency numbers

---

## Not in scope

Stated explicitly rather than left as an oversight: no UI, no customer-facing auth
beyond a static API key, no per-endpoint rate limiting, no multi-region, no schema
registry, and no ordered delivery guarantee across endpoints.