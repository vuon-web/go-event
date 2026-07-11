// Command redisstream-quickstart is the Redis Streams twin of
// examples/quickstart: same SurveyCreated type, same payload, same handler
// that always fails so it retries and then lands on the DLQ. The only
// difference from the NATS version is the config.Driver and which
// pkg/transport package is blank-imported — proving that switching brokers
// really is just that, no business-code changes.
//
// It connects through Redis Sentinel (cfg.Extra["sentinel_master"]), not a
// fixed host:port, so it discovers the current primary and reconnects
// automatically if docker/docker-compose.yml's Sentinel-managed topology
// fails over. See docker/Makefile's redis-up/redis-sentinel-status targets.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/vuon-web/go-event/pkg/config"
	"github.com/vuon-web/go-event/pkg/event"
	"github.com/vuon-web/go-event/pkg/middleware"
	"github.com/vuon-web/go-event/pkg/retry"
	"github.com/vuon-web/go-event/pkg/serializer"

	// Blank-imported for its init() side effect: registers "redis" as a
	// config.Driver. This is the only import that differs from
	// examples/quickstart.
	_ "github.com/vuon-web/go-event/pkg/transport/redisstream"
)

// SurveyCreated is a typed event constant — business code never publishes
// or subscribes with a raw string subject.
const SurveyCreated event.Type = "survey.created"

type SurveyCreatedPayload struct {
	SurveyID string `json:"survey_id"`
	Title    string `json:"title"`
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg := config.Config{
		Driver:   config.DriverRedis,
		URL:      envOr("REDIS_SENTINEL_ADDRS", "127.0.0.1:26379,127.0.0.1:26380,127.0.0.1:26381"),
		Password: envOr("REDIS_PASSWORD", "redis123"),
		Source:   "redisstream-quickstart",
		Extra: map[string]any{
			"sentinel_master":   envOr("REDIS_MASTER_NAME", "mymaster"),
			"sentinel_password": envOr("REDIS_SENTINEL_PASSWORD", "redis123"),
		},
	}

	b, err := config.Open(ctx, cfg)
	if err != nil {
		logger.Error("open broker", "error", err)
		os.Exit(1)
	}
	defer func() { _ = b.Close() }()

	ser := serializer.JSON()
	// 3 attempts total, half a second apart, then dead-letter.
	policy := retry.Fixed(500*time.Millisecond, 3)

	client := event.NewClient(b, ser, cfg.Source)
	consumer := event.NewConsumer(b, ser, policy, middleware.Recovery(), middleware.Logging(logger))
	dlqConsumer := event.NewConsumer(b, ser, retry.Fixed(0, 1), middleware.Recovery(), middleware.Logging(logger))

	dlqReceived := make(chan struct{}, 1)

	subCtx, cancelSub := context.WithCancel(ctx)
	defer cancelSub()

	go func() {
		err := consumer.Subscribe(subCtx, SurveyCreated, "quickstart-worker", event.HandlerFunc(handleSurveyCreated(logger, ser)))
		if err != nil && subCtx.Err() == nil {
			logger.Error("subscribe failed", "error", err)
		}
	}()

	dlqType := event.Type(string(SurveyCreated) + ".DLQ")
	go func() {
		err := dlqConsumer.Subscribe(subCtx, dlqType, "quickstart-dlq-watcher", event.HandlerFunc(func(ctx context.Context, evt *event.Event) error {
			logger.Warn("dead-lettered",
				"event_id", evt.ID,
				"reason", evt.Metadata["dlq_reason"],
				"attempts", evt.Metadata["dlq_attempts"],
			)
			select {
			case dlqReceived <- struct{}{}:
			default:
			}
			return nil
		}))
		if err != nil && subCtx.Err() == nil {
			logger.Error("dlq subscribe failed", "error", err)
		}
	}()

	// Give the consumer groups a moment to register before publishing.
	time.Sleep(500 * time.Millisecond)

	err = client.Publish(ctx, SurveyCreated, SurveyCreatedPayload{SurveyID: "s-1", Title: "Customer satisfaction"})
	if err != nil {
		logger.Error("publish failed", "error", err)
		os.Exit(1)
	}
	logger.Info("published survey.created")

	select {
	case <-dlqReceived:
		logger.Info("redisstream-quickstart complete: message retried and landed on the DLQ as expected")
	case <-time.After(10 * time.Second):
		logger.Error("timed out waiting for DLQ message")
		os.Exit(1)
	case <-ctx.Done():
	}
}

func handleSurveyCreated(logger *slog.Logger, ser serializer.Serializer) event.HandlerFunc {
	return func(ctx context.Context, evt *event.Event) error {
		payload, err := event.Bind[SurveyCreatedPayload](evt, ser)
		if err != nil {
			return fmt.Errorf("decode payload: %w", err)
		}
		logger.Info("handling survey.created", "attempt", evt.DeliveryCount, "survey_id", payload.SurveyID)
		return errors.New("simulated handler failure")
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
