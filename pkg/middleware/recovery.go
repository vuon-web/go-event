package middleware

import (
	"context"
	"fmt"

	"github.com/vuon-web/go-event/pkg/event"
)

// Recovery catches panics from the wrapped Handler and converts them into an
// error, so a single bad message can't take down the consume loop.
func Recovery() event.Middleware {
	return func(next event.Handler) event.Handler {
		return event.HandlerFunc(func(ctx context.Context, evt *event.Event) (err error) {
			defer func() {
				if r := recover(); r != nil {
					err = fmt.Errorf("event: handler panicked: %v", r)
				}
			}()
			return next.Handle(ctx, evt)
		})
	}
}
