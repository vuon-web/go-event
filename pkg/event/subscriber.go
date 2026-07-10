package event

import "context"

// Subscriber consumes domain events of a given type within a consumer
// group. Business code depends only on this interface.
type Subscriber interface {
	// Subscribe blocks until ctx is cancelled. Every process calling
	// Subscribe with the same (eventType, group) competes for events — the
	// same "consumer group" semantics as Kafka/Redis Streams, regardless of
	// which broker is actually configured underneath.
	Subscribe(ctx context.Context, eventType Type, group string, handler Handler) error
}
