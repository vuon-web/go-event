package event

import "context"

// Handler processes one Event. Returning nil acks the event; returning an
// error triggers Consumer's retry/DLQ policy.
type Handler interface {
	Handle(ctx context.Context, evt *Event) error
}

// HandlerFunc adapts a plain function to Handler, mirroring http.HandlerFunc.
type HandlerFunc func(ctx context.Context, evt *Event) error

func (f HandlerFunc) Handle(ctx context.Context, evt *Event) error { return f(ctx, evt) }

// Middleware wraps a Handler with cross-cutting behavior (logging, panic
// recovery, metrics, ...) — the same shape as HTTP middleware. See
// pkg/middleware for ready-made ones.
type Middleware func(next Handler) Handler
