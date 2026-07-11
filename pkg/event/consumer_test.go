package event

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vuon-web/go-event/pkg/retry"
	"github.com/vuon-web/go-event/pkg/serializer"
)

func TestConsumerAcksOnSuccess(t *testing.T) {
	fb := newFakeBroker()
	consumer := NewConsumer(fb, serializer.JSON(), retry.Fixed(time.Second, 3))

	require.NoError(t, consumer.Subscribe(context.Background(), Type("survey.created"), "workers",
		HandlerFunc(func(ctx context.Context, evt *Event) error { return nil })))

	rec := fb.deliver(context.Background(), "survey.created", []byte(`{}`), nil, 1)

	assert.True(t, rec.acked)
	assert.False(t, rec.nacked)
	assert.Empty(t, fb.published, "should not publish to the DLQ on success")
}

func TestConsumerNacksWithPolicyDelayBeforeMaxAttempts(t *testing.T) {
	fb := newFakeBroker()
	policy := retry.Fixed(500*time.Millisecond, 3)
	consumer := NewConsumer(fb, serializer.JSON(), policy)

	handlerErr := errors.New("handler failed")
	require.NoError(t, consumer.Subscribe(context.Background(), Type("survey.created"), "workers",
		HandlerFunc(func(ctx context.Context, evt *Event) error { return handlerErr })))

	rec := fb.deliver(context.Background(), "survey.created", []byte(`{}`), nil, 2) // 2 of 3 attempts used

	assert.False(t, rec.acked)
	assert.True(t, rec.nacked)
	assert.ErrorIs(t, rec.nackErr, handlerErr)
	assert.Equal(t, policy.Delay(2), rec.nackDelay)
	assert.Empty(t, fb.published, "should not dead-letter before MaxAttempts is reached")
}

func TestConsumerDeadLettersAtMaxAttempts(t *testing.T) {
	fb := newFakeBroker()
	consumer := NewConsumer(fb, serializer.JSON(), retry.Fixed(time.Second, 3))

	handlerErr := errors.New("handler failed")
	require.NoError(t, consumer.Subscribe(context.Background(), Type("survey.created"), "workers",
		HandlerFunc(func(ctx context.Context, evt *Event) error { return handlerErr })))

	rec := fb.deliver(context.Background(), "survey.created", []byte(`{"survey_id":"s-1"}`), nil, 3) // == MaxAttempts

	assert.True(t, rec.acked, "the original message should be acked once it's been dead-lettered")
	assert.False(t, rec.nacked)

	require.Len(t, fb.published, 1)
	dlq := fb.published[0]
	assert.Equal(t, "survey.created.DLQ", dlq.Subject)
	assert.Equal(t, []byte(`{"survey_id":"s-1"}`), dlq.Payload)

	evt := decodeHeaders(dlq.Headers)
	assert.Equal(t, "handler failed", evt.Metadata["dlq_reason"])
	assert.Equal(t, "3", evt.Metadata["dlq_attempts"])
	assert.NotEmpty(t, evt.Metadata["dlq_failed_at"])
}

func TestConsumerNacksWithBackoffWhenDLQPublishFails(t *testing.T) {
	fb := newFakeBroker()
	fb.failPublish = map[string]error{"survey.created.DLQ": errors.New("dlq unavailable")}
	consumer := NewConsumer(fb, serializer.JSON(), retry.Fixed(time.Second, 1))

	require.NoError(t, consumer.Subscribe(context.Background(), Type("survey.created"), "workers",
		HandlerFunc(func(ctx context.Context, evt *Event) error { return errors.New("handler failed") })))

	rec := fb.deliver(context.Background(), "survey.created", []byte(`{}`), nil, 1)

	assert.False(t, rec.acked, "must not ack when the DLQ publish itself failed")
	assert.True(t, rec.nacked)
	assert.Equal(t, dlqPublishFailureBackoff, rec.nackDelay,
		"a persistent DLQ outage must back off, not hot-loop redelivery")
}

func TestConsumerMiddlewareAppliesInOrder(t *testing.T) {
	fb := newFakeBroker()

	var order []string
	mark := func(name string) Middleware {
		return func(next Handler) Handler {
			return HandlerFunc(func(ctx context.Context, evt *Event) error {
				order = append(order, name)
				return next.Handle(ctx, evt)
			})
		}
	}

	consumer := NewConsumer(fb, serializer.JSON(), retry.Fixed(time.Second, 3), mark("a"), mark("b"))
	require.NoError(t, consumer.Subscribe(context.Background(), Type("survey.created"), "workers",
		HandlerFunc(func(ctx context.Context, evt *Event) error {
			order = append(order, "handler")
			return nil
		})))

	fb.deliver(context.Background(), "survey.created", []byte(`{}`), nil, 1)
	assert.Equal(t, []string{"a", "b", "handler"}, order)
}

func TestConsumerEventTypeFallsBackToSubscribedType(t *testing.T) {
	fb := newFakeBroker()
	consumer := NewConsumer(fb, serializer.JSON(), retry.Fixed(time.Second, 3))

	var gotType Type
	require.NoError(t, consumer.Subscribe(context.Background(), Type("survey.created"), "workers",
		HandlerFunc(func(ctx context.Context, evt *Event) error {
			gotType = evt.Type
			return nil
		})))

	// No headers at all, so decodeHeaders leaves Type unset.
	fb.deliver(context.Background(), "survey.created", []byte(`{}`), nil, 1)
	assert.Equal(t, Type("survey.created"), gotType)
}
