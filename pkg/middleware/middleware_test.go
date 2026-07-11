package middleware

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vuon-web/go-event/pkg/event"
)

func TestChainAppliesOutermostFirst(t *testing.T) {
	var order []string
	mark := func(name string) event.Middleware {
		return func(next event.Handler) event.Handler {
			return event.HandlerFunc(func(ctx context.Context, evt *event.Event) error {
				order = append(order, name+":before")
				err := next.Handle(ctx, evt)
				order = append(order, name+":after")
				return err
			})
		}
	}

	base := event.HandlerFunc(func(ctx context.Context, evt *event.Event) error {
		order = append(order, "base")
		return nil
	})

	h := Chain(mark("a"), mark("b"))(base)
	require.NoError(t, h.Handle(context.Background(), &event.Event{}))

	assert.Equal(t, []string{"a:before", "b:before", "base", "b:after", "a:after"}, order)
}

func TestChainEmpty(t *testing.T) {
	called := false
	base := event.HandlerFunc(func(ctx context.Context, evt *event.Event) error {
		called = true
		return nil
	})

	h := Chain()(base)
	require.NoError(t, h.Handle(context.Background(), &event.Event{}))
	assert.True(t, called)
}
