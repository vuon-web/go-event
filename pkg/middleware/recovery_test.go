package middleware

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vuon-web/go-event/pkg/event"
)

func TestRecoveryCatchesPanic(t *testing.T) {
	h := Recovery()(event.HandlerFunc(func(ctx context.Context, evt *event.Event) error {
		panic("boom")
	}))

	err := h.Handle(context.Background(), &event.Event{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "boom")
}

func TestRecoveryPassesThroughError(t *testing.T) {
	wantErr := errors.New("handler failed")
	h := Recovery()(event.HandlerFunc(func(ctx context.Context, evt *event.Event) error {
		return wantErr
	}))

	assert.ErrorIs(t, h.Handle(context.Background(), &event.Event{}), wantErr)
}

func TestRecoveryPassesThroughSuccess(t *testing.T) {
	h := Recovery()(event.HandlerFunc(func(ctx context.Context, evt *event.Event) error {
		return nil
	}))

	assert.NoError(t, h.Handle(context.Background(), &event.Event{}))
}
