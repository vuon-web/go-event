package middleware

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/vuon-web/go-event/pkg/event"
)

func TestLoggingPassesThroughResultAndLogsContext(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))

	wantErr := errors.New("boom")
	h := Logging(logger)(event.HandlerFunc(func(ctx context.Context, evt *event.Event) error {
		return wantErr
	}))

	err := h.Handle(context.Background(), &event.Event{Type: "survey.created", ID: "evt-1", DeliveryCount: 2})
	assert.ErrorIs(t, err, wantErr)
	assert.Contains(t, buf.String(), "survey.created")
	assert.Contains(t, buf.String(), "evt-1")
}

func TestLoggingPassesThroughSuccess(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	h := Logging(logger)(event.HandlerFunc(func(ctx context.Context, evt *event.Event) error {
		return nil
	}))

	assert.NoError(t, h.Handle(context.Background(), &event.Event{Type: "survey.created"}))
	assert.Contains(t, buf.String(), "survey.created")
}

func TestLoggingNilLoggerDefaultsToSlogDefault(t *testing.T) {
	h := Logging(nil)(event.HandlerFunc(func(ctx context.Context, evt *event.Event) error {
		return nil
	}))

	assert.NoError(t, h.Handle(context.Background(), &event.Event{}))
}
