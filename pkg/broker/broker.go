// Package broker defines the broker abstraction. It contains interfaces
// only — no implementation. Concrete brokers live under pkg/transport/*,
// which are the only packages allowed to import a broker SDK.
package broker

import (
	"context"
	"errors"
	"time"
)

// ErrRequestNotSupported is returned by Requester.Request implementations
// backed by a broker with no request-reply primitive (e.g. Redis Streams).
// It's a shared sentinel so every such adapter reports the same, checkable
// error rather than each inventing its own.
var ErrRequestNotSupported = errors.New("broker: request-reply not supported by this backend")

// Message is the transport-level envelope a Broker delivers on receive.
// pkg/event reconstructs its richer Event from this.
type Message struct {
	Subject string
	Payload []byte
	Headers map[string]string

	// DeliveryCount is how many times this message has been delivered,
	// including the current attempt (1 on first delivery). Populated from
	// whatever the backend tracks natively, or self-managed by the broker
	// implementation if the backend has no such concept.
	DeliveryCount int

	// Ack confirms successful processing. Exactly one of Ack/Nack must be
	// called per message, exactly once.
	Ack func() error

	// Nack signals a failed attempt. delay is a hint for redelivery timing;
	// honored on a best-effort basis depending on what the backend supports.
	Nack func(cause error, delay time.Duration) error
}

// Publisher sends raw payloads to a subject.
type Publisher interface {
	Publish(ctx context.Context, subject string, payload []byte, headers map[string]string) error
}

// Subscriber delivers messages from a subject/consumer-group to a callback.
type Subscriber interface {
	// Subscribe blocks until ctx is cancelled or an unrecoverable transport
	// error occurs. fn is invoked once per message; fn must eventually call
	// msg.Ack or msg.Nack exactly once, but may do so asynchronously.
	Subscribe(ctx context.Context, subject, group string, fn func(ctx context.Context, msg *Message)) error
}

// Requester performs a synchronous request/reply exchange, where the
// underlying backend supports one (e.g. core NATS request-reply).
type Requester interface {
	Request(ctx context.Context, subject string, payload []byte, headers map[string]string, timeout time.Duration) (*Message, error)
}

// HealthChecker reports whether a Broker's connection to its backend is
// usable.
type HealthChecker interface {
	HealthCheck(ctx context.Context) error
}

// Broker bundles every capability a transport adapter provides. Each
// backend (NATS, Kafka, Redis Streams, ...) implements this once, in its own
// pkg/transport subpackage.
type Broker interface {
	Publisher
	Subscriber
	Requester
	HealthChecker
	Close() error
}
