package config

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vuon-web/go-event/pkg/broker"
)

// stubBroker is a minimal broker.Broker used only to prove Open returns
// whatever a registered Factory constructs.
type stubBroker struct{ name string }

func (stubBroker) Publish(context.Context, string, []byte, map[string]string) error { return nil }
func (stubBroker) Subscribe(context.Context, string, string, func(context.Context, *broker.Message)) error {
	return nil
}
func (stubBroker) Request(context.Context, string, []byte, map[string]string, time.Duration) (*broker.Message, error) {
	return nil, nil
}
func (stubBroker) HealthCheck(context.Context) error { return nil }
func (stubBroker) Close() error                      { return nil }

func TestOpenUnknownDriver(t *testing.T) {
	_, err := Open(context.Background(), Config{Driver: Driver("does-not-exist")})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "does-not-exist")
}

func TestRegisterAndOpen(t *testing.T) {
	// Unique per-test driver name: registry is shared package state.
	driver := Driver("stub-register-and-open")
	want := stubBroker{name: "the-one-registered"}

	Register(driver, func(ctx context.Context, cfg Config) (broker.Broker, error) {
		return want, nil
	})

	got, err := Open(context.Background(), Config{Driver: driver})
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

func TestOpenPropagatesFactoryError(t *testing.T) {
	driver := Driver("stub-factory-error")
	wantErr := errors.New("connect failed")

	Register(driver, func(ctx context.Context, cfg Config) (broker.Broker, error) {
		return nil, wantErr
	})

	_, err := Open(context.Background(), Config{Driver: driver})
	assert.ErrorIs(t, err, wantErr)
}
