# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/) once it
reaches 1.0.

## [Unreleased]

### Added

- `pkg/event`: business-facing `Event`, `Type`, `Handler`/`HandlerFunc`,
  `Publisher`/`Subscriber` interfaces, `Client` (publish), `Consumer`
  (subscribe with uniform retry + dead-lettering), `Bind[T]` payload helper.
- `pkg/broker`: broker abstraction (`Broker`, `Message`, `Publisher`,
  `Subscriber`, `Requester`, `HealthChecker`) — interfaces only.
- `pkg/transport/nats`: NATS JetStream implementation of `broker.Broker`,
  with durable pull consumers for Kafka/Redis-Streams-style consumer-group
  semantics.
- `pkg/retry`: `Fixed`, `Linear`, `Exponential`, `ExponentialJitter` retry
  policies.
- `pkg/serializer`: `Serializer` interface with a JSON implementation.
- `pkg/middleware`: HTTP-middleware-style chain, plus `Recovery()` and
  `Logging()`.
- `pkg/config`: `Config` + driver registry (`Register`/`Open`) so switching
  brokers is a configuration change, not a code change.
- `examples/quickstart`: end-to-end example publishing an event whose
  handler always fails, demonstrating retry and dead-lettering against a
  live NATS JetStream cluster.
- Local dev NATS JetStream cluster under `docker/` (3-node cluster +
  `nats-box` CLI container, `docker/Makefile` for common `nats` CLI
  operations).
- Opt-in local monitoring stack (`docker compose --profile monitoring up`,
  or `make -C docker monitoring-up`): a `prometheus-nats-exporter` sidecar
  per NATS node, Prometheus, and Grafana pre-provisioned with a Prometheus
  datasource and the official NATS Server + JetStream dashboards.
- `make cover-check`: gates `pkg/event`, `pkg/config`, `pkg/middleware`,
  `pkg/serializer`, and `pkg/retry` at ≥90% combined statement coverage,
  enforced in CI on every PR.
- `pkg/transport/redisstream`: Redis Streams implementation of
  `broker.Broker`, the second broker adapter. Uses an ack+republish retry
  strategy (delivery count self-tracked in a stream field) for precise
  per-attempt delay support, plus a background `XAUTOCLAIM` safety-net sweep
  purely for crash recovery of orphaned pending entries. `Request` returns
  the new `broker.ErrRequestNotSupported` sentinel, since Redis Streams has
  no request-reply primitive.
- `examples/redisstream-quickstart`: the Redis Streams twin of
  `examples/quickstart` — same demo, only the driver/import differ,
  demonstrating that switching brokers requires zero business-code changes.
- `pkg/transport/redisstream` gained Sentinel-aware connections
  (`redis.NewFailoverClient`, via `cfg.Extra["sentinel_master"]`): the
  client discovers the current primary through Sentinel and reconnects
  automatically after a failover, instead of pointing at one fixed
  `host:port`. Standalone mode (`redis.ParseURL` + `redis.NewClient`) still
  works when `sentinel_master` isn't set.
- Local dev `docker-compose.yml` reorganized into three independent
  profiles so subsystems can be started separately: NATS stays the
  profile-less default; Redis is now a Sentinel-managed HA topology
  (`redis-primary` + `redis-replica-1`/`2` + `sentinel-1`/`2`/`3`, quorum 2
  of 3, short failover timeouts for a demonstrable local failover) behind
  a new `redis` profile, replacing the old always-on standalone `redis`
  service; `monitoring` is unchanged. `docker/Makefile` gained
  `redis-up`/`redis-down`/`redis-logs`/`redis-sentinel-status`.
- `examples/redisstream-quickstart` now connects through Sentinel
  (`REDIS_SENTINEL_ADDRS`/`REDIS_MASTER_NAME`) instead of a fixed
  `REDIS_URL`.
