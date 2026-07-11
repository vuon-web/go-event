# go-event

[![CI](https://github.com/vuon-web/go-event/actions/workflows/ci.yml/badge.svg)](https://github.com/vuon-web/go-event/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/vuon-web/go-event.svg)](https://pkg.go.dev/github.com/vuon-web/go-event)
[![Go Report Card](https://goreportcard.com/badge/github.com/vuon-web/go-event)](https://goreportcard.com/report/github.com/vuon-web/go-event)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A broker-agnostic event-driven framework for Go. Business code publishes and
subscribes to typed domain events — it never imports a broker SDK, and never
implements its own retry/dead-letter logic.

```go
import "github.com/vuon-web/go-event/pkg/event" // not "github.com/nats-io/nats.go"
```

## Why

- **Business code depends on one package: `pkg/event`.** Not NATS, not
  Kafka, not any broker SDK.
- **Switching brokers is a config change**, not a rewrite. `pkg/transport/*`
  adapters self-register into a driver registry; swap `config.Driver` and
  which transport package you blank-import.
- **Retry + dead-lettering are built in, uniformly**, regardless of which
  broker is underneath — a broker adapter can't opt out of it, because it
  isn't the adapter's code to skip.
- **Typed events, not raw subject strings** — `const SurveyCreated
  event.Type = "survey.created"`, checked at compile time.

## Architecture

```
business code
     │  imports only pkg/event
     ▼
pkg/event      Event, Type, Handler, Publisher/Subscriber interfaces,
               + Client/Consumer: serialization, retry+DLQ, middleware
     │  imports pkg/broker, pkg/retry, pkg/serializer, pkg/middleware
     ▼
pkg/broker     Broker interface only (Publisher+Subscriber+Requester+
               HealthChecker+Close) — no implementation
     ▲
     │  implements
pkg/transport/nats   only package that imports github.com/nats-io/nats.go
```

`pkg/config` turns a `Config` (driver + connection info) into a
`broker.Broker` via a small `database/sql`-style registry — each transport
package self-registers in `init()`, so adding a new broker is "write
`pkg/transport/<name>`, blank-import it," with zero changes to `pkg/event` or
business code.

## Supported brokers

| Broker              | Status      |
| -------------------- | ----------- |
| NATS JetStream       | ✅ available |
| Redis Streams        | ✅ available |
| Kafka                | planned     |
| RabbitMQ             | planned     |
| Amazon SQS           | planned     |
| Google Cloud Pub/Sub | planned     |

See [`docs/event.prompt.md`](docs/event.prompt.md) for the full project
vision and roadmap.

## Install

```bash
go get github.com/vuon-web/go-event
```

## Quickstart

```go
const SurveyCreated event.Type = "survey.created"

type SurveyCreatedPayload struct {
    SurveyID string `json:"survey_id"`
    Title    string `json:"title"`
}

// Blank-imported for its init() side effect: registers "nats" as a
// config.Driver. Switching to Kafka later means swapping this one import.
import _ "github.com/vuon-web/go-event/pkg/transport/nats"

cfg := config.Config{
    Driver: config.DriverNATS,
    URL:    "nats://127.0.0.1:4222",
    Source: "my-service",
}
broker, _ := config.Open(ctx, cfg)
defer broker.Close()

ser := serializer.JSON()
client := event.NewClient(broker, ser, cfg.Source)
consumer := event.NewConsumer(broker, ser, retry.Exponential(500*time.Millisecond, 5),
    middleware.Recovery(), middleware.Logging(nil))

// Publish a domain event — no broker subject, no manual marshaling.
client.Publish(ctx, SurveyCreated, SurveyCreatedPayload{SurveyID: "s-1", Title: "CSAT"})

// Subscribe within a consumer group. A returned error triggers retry, then
// dead-lettering to "survey.created.DLQ" once the policy's MaxAttempts is
// exhausted — automatically, for every broker.
consumer.Subscribe(ctx, SurveyCreated, "my-service-workers", event.HandlerFunc(
    func(ctx context.Context, evt *event.Event) error {
        payload, err := event.Bind[SurveyCreatedPayload](evt, ser)
        if err != nil {
            return err
        }
        return handleSurvey(payload)
    },
))
```

See [`examples/quickstart`](examples/quickstart) for a complete, runnable
program (it deliberately fails a handler a few times so you can watch retry
and dead-lettering happen).

## Local development

Local dev infrastructure is split into three independent
[compose profiles](https://docs.docker.com/compose/how-tos/profiles/) — start
whichever subsystem you're actually working on rather than everything at
once:

| Profile | What it brings up | Command |
| --- | --- | --- |
| *(none — default)* | 3-node NATS JetStream cluster | `docker compose -f docker/docker-compose.yml up -d` (or `make -C docker up`) |
| `redis` | Redis Sentinel-managed primary + 2 replicas + 3 sentinels | `make -C docker redis-up` |
| `monitoring` | Prometheus + Grafana + a NATS exporter per node | `make -C docker monitoring-up` |

Run either example — both do the same thing (publish an event whose handler
always fails, watch it retry then land on `.DLQ`), the only difference is
which broker they're configured for:

```bash
cd examples/quickstart
NATS_URL="nats://127.0.0.1:4222" NATS_USER=survey NATS_PASSWORD=survey123 go run main.go

cd examples/redisstream-quickstart
REDIS_SENTINEL_ADDRS="127.0.0.1:26379,127.0.0.1:26380,127.0.0.1:26381" \
  REDIS_PASSWORD=redis123 go run main.go
```

The Redis example connects through Sentinel (not a fixed host:port), so it
discovers whichever node is currently primary and reconnects automatically
if a failover happens — `make -C docker redis-sentinel-status` shows what
each sentinel currently believes the primary is, and `docker stop
redis-primary` is a quick way to watch a real failover happen.

`docker/Makefile` has convenience targets for inspecting the NATS cluster
(`make streams`, `make report`, `make top`, ...) and the Redis topology
(`make redis-cli`, `make redis-sentinel-status`, ...) — see that file for
the full list. See [`CONTRIBUTING.md`](CONTRIBUTING.md) for running the unit
test suite, linting, and how to add a new broker adapter.

### Monitoring (Prometheus + Grafana)

```bash
make -C docker monitoring-up
```

This brings up one `prometheus-nats-exporter` sidecar per NATS node,
Prometheus (`http://localhost:9090`), and Grafana (`http://localhost:3000`,
`admin`/`admin` — dev-only credentials, see the banner in
`docker/nats/accounts.conf` for the same pattern) pre-provisioned with a
Prometheus datasource and the official NATS Server + JetStream dashboards.
`make monitoring-down` tears it down.

## License

[MIT](LICENSE)
