package middleware

import (
	"context"
	"log/slog"

	"github.com/vuon-web/go-event/pkg/event"
)

// Logging logs each handling attempt: debug on success, error on failure,
// including the event type, ID, and delivery count.
func Logging(logger *slog.Logger) event.Middleware {
	if logger == nil {
		logger = slog.Default()
	}
	return func(next event.Handler) event.Handler {
		return event.HandlerFunc(func(ctx context.Context, evt *event.Event) error {
			err := next.Handle(ctx, evt)
			attrs := []any{
				"event_type", string(evt.Type),
				"event_id", evt.ID,
				"attempt", evt.DeliveryCount,
			}
			if err != nil {
				logger.ErrorContext(ctx, "event: handler failed", append(attrs, "error", err)...)
			} else {
				logger.DebugContext(ctx, "event: handled", attrs...)
			}
			return err
		})
	}
}
