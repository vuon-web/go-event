package event

import "context"

// Publisher publishes domain events. Business code depends only on this
// interface, never on a broker SDK.
type Publisher interface {
	Publish(ctx context.Context, eventType Type, payload any, opts ...Option) error
}
