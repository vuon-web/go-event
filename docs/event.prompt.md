# Project: go-event

## Vision

`go-event` is a production-grade Event-Driven Framework for Go.

It is **NOT** a wrapper around NATS.

The framework provides a broker-agnostic API so business applications never depend directly on NATS, Kafka, RabbitMQ, Google Pub/Sub, SQS, or any other message broker.

The primary goal is to build a reusable package that can be installed by multiple Go microservices.

```go
go get github.com/<org>/go-event
```

---

# Design Principles

## Business First

Business code should never import broker SDKs.

❌ Bad

```go
import "github.com/nats-io/nats.go"
```

✅ Good

```go
import "github.com/<org>/go-event/event"
```

Business only knows Events.

---

## Hexagonal Architecture

```
                 Business

                     │

             Event Framework

                     │

          Publisher / Subscriber

                     │

              Broker Interface

        ┌────────────┴────────────┐

        │                         │

     NATS Adapter            Kafka Adapter
```

Broker implementations are adapters.

Business depends only on interfaces.

---

## Zero Vendor Lock-in

Changing broker should require **zero business changes**.

Only infrastructure configuration should change.

---

## Domain-Driven API

Business publishes Domain Events instead of broker messages.

❌

```go
broker.Publish("survey.created", payload)
```

✅

```go
publisher.Publish(ctx, SurveyCreated, payload)
```

---

# Repository Structure

```
go-event/

├── cmd/
│   ├── eventctl/
│   └── examples/
│
├── docs/
│
├── examples/
│
├── pkg/
│
│   ├── event/
│   │
│   ├── broker/
│   │
│   ├── transport/
│   │      ├── nats/
│   │      ├── kafka/
│   │      ├── rabbitmq/
│   │      ├── gcppubsub/
│   │      └── sqs/
│   │
│   ├── middleware/
│   │
│   ├── serializer/
│   │
│   ├── retry/
│   │
│   ├── telemetry/
│   │
│   ├── stream/
│   │
│   ├── config/
│   │
│   └── errors/
│
├── internal/
│
└── test/
```

---

# Package Responsibilities

## pkg/event

Core Domain.

Contains:

- Event
- EventType
- Metadata
- Publisher interface
- Subscriber interface
- Handler interface

This package MUST NOT import any broker SDK.

---

## pkg/broker

Defines broker abstraction.

Contains interfaces only.

Example:

```go
type Broker interface {
    Publisher
    Subscriber
    Requester
    HealthChecker
    Close() error
}
```

No implementation.

---

## pkg/transport

Contains broker implementations.

```
transport/

    nats/

    kafka/

    rabbitmq/

    sqs/

    gcppubsub/
```

Only these packages import broker SDKs.

---

## pkg/middleware

Message middleware.

Examples

- Logging
- Metrics
- Tracing
- Retry
- Recovery
- Validation
- Idempotency

Middleware should work similarly to HTTP middleware.

---

## pkg/retry

Retry policies.

Implementations

- Fixed
- Linear
- Exponential
- Exponential + Jitter

---

## pkg/serializer

Serialization abstraction.

```go
type Serializer interface {
    Marshal(any) ([]byte, error)
    Unmarshal([]byte, any) error
}
```

Implementations

- JSON
- Protobuf
- MsgPack
- Avro

---

## pkg/telemetry

Observability.

Supports

- OpenTelemetry
- Prometheus
- Structured Logging

Business should receive tracing automatically.

---

## pkg/stream

Infrastructure as Code for brokers.

Instead of creating streams manually or inside applications.

Example:

```yaml
streams:

- name: SURVEY

  subjects:
    - survey.>

  replicas: 3

  retention: limits

  max_age: 168h
```

The framework should compare current state with desired state and apply changes.

Terraform-like behavior.

---

## pkg/config

Broker configuration.

Example

```yaml
event:

  broker:

    driver: nats

    url: nats://localhost:4222

    username: survey

    password: ****
```

Changing driver should require no code changes.

---

# Event Model

Every published event should contain an envelope.

```
Event

├── ID
├── Type
├── Version
├── Timestamp
├── Source
├── TenantID
├── TraceID
├── CorrelationID
├── Metadata
└── Payload
```

Business only provides Payload.

Framework fills remaining fields automatically.

---

# Event Types

Avoid raw strings.

❌

```go
"survey.created"
```

Prefer

```go
const SurveyCreated event.Type = "survey.created"
```

Compile-time safety.

---

# Goals

The framework should eventually support

- NATS JetStream
- Kafka
- RabbitMQ
- Google Pub/Sub
- Amazon SQS

without changing business code.

---

# Future Features

- Dead Letter Queue
- Retry Policies
- Delayed Delivery
- Scheduled Events
- Event Versioning
- Outbox Pattern
- Idempotency
- Inbox Pattern
- Saga Support
- CQRS Helpers
- AsyncAPI Generator
- OpenTelemetry
- Prometheus
- Benchmark Suite
- Integration Tests
- Testcontainers

---

# Non Goals

The project is NOT

- a NATS wrapper
- a Kafka wrapper
- a messaging SDK

It is an Event-Driven Framework built around Domain Events.

Business should never know which broker is running underneath.
