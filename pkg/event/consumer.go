package event

import (
	"context"
	"fmt"
	"time"

	"github.com/vuon-web/go-event/pkg/broker"
	"github.com/vuon-web/go-event/pkg/retry"
	"github.com/vuon-web/go-event/pkg/serializer"
)

// dlqPublishFailureBackoff is the redelivery delay used when publishing to
// the DLQ itself fails, so a persistent DLQ outage backs off instead of
// hot-looping.
const dlqPublishFailureBackoff = 5 * time.Second

// Consumer is the default Subscriber implementation: it reconstructs the
// Event envelope from a broker.Message, applies middleware, invokes the
// handler, and enforces retry.Policy uniformly — including dead-lettering —
// regardless of which broker is underneath. No broker adapter implements
// its own retry/DLQ logic; this is the one place it lives.
type Consumer struct {
	b      broker.Broker
	ser    serializer.Serializer
	policy retry.Policy
	mw     Middleware
}

// NewConsumer builds a Consumer. middlewares are applied outermost-first,
// the same order typical HTTP middleware chains use.
func NewConsumer(b broker.Broker, ser serializer.Serializer, policy retry.Policy, middlewares ...Middleware) *Consumer {
	return &Consumer{b: b, ser: ser, policy: policy, mw: chain(middlewares)}
}

func chain(mws []Middleware) Middleware {
	return func(final Handler) Handler {
		h := final
		for i := len(mws) - 1; i >= 0; i-- {
			h = mws[i](h)
		}
		return h
	}
}

func (c *Consumer) Subscribe(ctx context.Context, eventType Type, group string, handler Handler) error {
	handler = c.mw(handler)

	return c.b.Subscribe(ctx, string(eventType), group, func(ctx context.Context, msg *broker.Message) {
		evt := decodeHeaders(msg.Headers)
		evt.Payload = msg.Payload
		evt.DeliveryCount = msg.DeliveryCount
		if evt.Type == "" {
			evt.Type = eventType
		}

		err := handler.Handle(ctx, &evt)
		if err == nil {
			_ = msg.Ack()
			return
		}

		if msg.DeliveryCount >= c.policy.MaxAttempts() {
			c.deadLetter(ctx, msg, &evt, err)
			return
		}

		_ = msg.Nack(err, c.policy.Delay(msg.DeliveryCount))
	})
}

func (c *Consumer) deadLetter(ctx context.Context, msg *broker.Message, evt *Event, cause error) {
	// Routed through Metadata (not ad-hoc headers) so a DLQ subscriber can
	// read these back through the normal Event API via decodeHeaders.
	if evt.Metadata == nil {
		evt.Metadata = Metadata{}
	}
	evt.Metadata["dlq_reason"] = cause.Error()
	evt.Metadata["dlq_attempts"] = fmt.Sprintf("%d", msg.DeliveryCount)
	evt.Metadata["dlq_failed_at"] = time.Now().UTC().Format(time.RFC3339Nano)
	headers := encodeHeaders(evt)

	dlqSubject := msg.Subject + ".DLQ"
	if pubErr := c.b.Publish(ctx, dlqSubject, msg.Payload, headers); pubErr != nil {
		// Couldn't reach the DLQ — don't ack, let the broker redeliver so we
		// get another chance rather than silently dropping the message. A
		// fixed backstop delay (rather than immediate redelivery) keeps a
		// persistent DLQ outage from turning into a tight, unthrottled retry
		// loop against the broker.
		_ = msg.Nack(fmt.Errorf("dlq publish failed: %w (original cause: %v)", pubErr, cause), dlqPublishFailureBackoff)
		return
	}
	_ = msg.Ack()
}
