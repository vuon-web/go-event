// Package middleware provides HTTP-middleware-style wrappers around
// event.Handler for cross-cutting concerns (logging, panic recovery, ...).
package middleware

import "github.com/vuon-web/go-event/pkg/event"

// Chain composes middlewares into one, applied outermost-first.
func Chain(mws ...event.Middleware) event.Middleware {
	return func(final event.Handler) event.Handler {
		h := final
		for i := len(mws) - 1; i >= 0; i-- {
			h = mws[i](h)
		}
		return h
	}
}
