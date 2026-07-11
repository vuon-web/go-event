# Contributing to go-event

Thanks for considering a contribution. This project is early-stage — small,
focused PRs are the easiest to review and merge.

## Dev setup

Requires Go 1.25+ and Docker (for the live NATS/Redis examples).

```bash
git clone https://github.com/vuon-web/go-event.git
cd go-event
go build ./...
```

## Running tests

Unit tests don't need a broker:

```bash
make test      # or: go test ./...
```

To exercise a real broker end to end, bring up the local dev infrastructure
and run either example. NATS and Redis are separate compose profiles (see
the README's [Local development](README.md#local-development) table) —
start whichever one you're testing:

```bash
docker compose -f docker/docker-compose.yml up -d   # NATS (default profile)
cd examples/quickstart
NATS_URL="nats://127.0.0.1:4222" NATS_USER=survey NATS_PASSWORD=survey123 go run main.go

# or, the Redis Streams equivalent:
make -C docker redis-up                              # Sentinel + primary + 2 replicas
cd examples/redisstream-quickstart
REDIS_SENTINEL_ADDRS="127.0.0.1:26379,127.0.0.1:26380,127.0.0.1:26381" \
  REDIS_PASSWORD=redis123 go run main.go
```

Both publish an event whose handler always fails, so you should see it retry
a few times and then land on the `.DLQ` subject — that's the retry/DLQ path
working correctly, not a bug.

To exercise Redis failover specifically: run the Redis example, then in
another terminal `docker stop redis-primary` and watch
`make -C docker redis-sentinel-status` — a replica gets promoted within a
few seconds (short `down-after-milliseconds`/`failover-timeout` on purpose,
see `docker/redis/sentinel-1.conf`), and `pkg/transport/redisstream`
reconnects to the new primary on its own (`redis.NewFailoverClient`), no
restart needed. `docker start redis-primary` afterward rejoins it as a
replica.

Debugging something cluster-level (stream/consumer state, redelivery,
JetStream health)? `make -C docker monitoring-up` brings up Prometheus +
Grafana with NATS dashboards already wired in — see the README's
[Monitoring](README.md#monitoring-prometheus--grafana) section.

## Code conventions

- `make fmt` / `gofmt -l .` — code must be gofmt-clean; CI checks this.
- `make vet` — `go vet ./...` must be clean.
- `make lint` — runs golangci-lint (install it locally to match CI: see
  <https://golangci-lint.run/welcome/install/>); CI runs this on every PR.
- `make cover-check` — `pkg/event`, `pkg/config`, `pkg/middleware`,
  `pkg/serializer`, and `pkg/retry` combined must stay at ≥90% statement
  coverage; CI enforces this on every PR. New code in those packages needs
  tests to match. `pkg/transport/*` and `examples/*` are deliberately
  excluded from this gate — they only exercise meaningfully against a live
  broker (see "Running tests" above), not a coverage number. Pure logic
  inside a transport package (subject/field encoding, option defaults, ...)
  should still get plain unit tests, same as `pkg/transport/nats` and
  `pkg/transport/redisstream` already do — just not counted toward the gate.
- Keep `pkg/broker` interfaces-only. No broker SDK import belongs there —
  only in `pkg/transport/<name>`.

## Adding a new broker adapter

`pkg/transport/nats` and `pkg/transport/redisstream` are the two reference
implementations, and they make different choices worth reading before
starting a third (Kafka, RabbitMQ, ...) — a new adapter follows the same
overall shape:

1. New package `pkg/transport/<name>`, implementing `broker.Broker`
   (`pkg/broker/broker.go`): `Publish`, `Subscribe`, `Request`,
   `HealthCheck`, `Close`. If the backend has no request-reply primitive,
   return `broker.ErrRequestNotSupported` from `Request` rather than bolting
   on an unrelated mechanism (this is what `pkg/transport/redisstream` does
   — Redis Streams has no request-reply, and nothing in `pkg/event` calls
   `Request` yet).
2. `Subscribe`'s callback receives a `*broker.Message` with `Ack`/`Nack`
   closures — `Nack(cause, delay)` is where your adapter decides *how* to
   make a message reappear:
   - **Native redelivery**, if the backend supports it — NATS JetStream's
     `Nak`/`NakWithDelay`.
   - **Ack + republish**, if it doesn't — XACK the original and XADD/produce
     a fresh copy with delivery count stamped into the message itself, the
     way `pkg/transport/redisstream` does it (see the doc comment on its
     `nack` function for the publish-before-ack ordering that keeps this
     durable across a crash). This is also the template for a future Kafka
     adapter, which has the same "no native redeliver" constraint.

   Either way, `pkg/event.Consumer` enforces the actual `retry.Policy` and
   dead-letters uniformly on top — don't reimplement retry/DLQ logic inside
   the adapter itself. If your backend's delivery-tracking has a gap PEL-
   style reclaim/ack semantics don't close on their own (e.g. a crashed
   consumer orphaning an unacked entry), consider a background safety-net
   sweep like `pkg/transport/redisstream`'s `reclaimLoop` — it's not part of
   the primary retry path, just a durability backstop.
3. Self-register in an `init()` (see `pkg/transport/nats/register.go` or
   `pkg/transport/redisstream/register.go`):
   ```go
   func init() {
       config.Register(config.DriverKafka, func(ctx context.Context, cfg config.Config) (broker.Broker, error) {
           return New(ctx, cfg, optionsFromExtra(cfg.Extra))
       })
   }
   ```
4. Add a runnable example (see `examples/quickstart` and
   `examples/redisstream-quickstart`, which are deliberately near-identical
   to each other) to prove publish → retry → DLQ works against a real
   instance of that broker, the same way both existing adapters were
   verified.

## Pull requests

- Keep PRs focused on one change; unrelated cleanups belong in a separate PR.
- Explain the *why* in the PR description, not just the what.
- CI (build, vet, gofmt check, unit tests) must pass before merge.

## Reporting bugs / requesting features

Use the issue templates. For security issues, see
[SECURITY.md](SECURITY.md) instead of opening a public issue.
