// Package redisstream implements broker.Broker on top of Redis Streams. It
// is the only package in go-event allowed to import
// github.com/redis/go-redis/v9.
package redisstream

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/vuon-web/go-event/pkg/broker"
	"github.com/vuon-web/go-event/pkg/config"
)

// Options holds Redis Streams-specific tuning that has no cross-backend
// equivalent in config.Config.
type Options struct {
	// BatchSize caps how many entries XREADGROUP/XAUTOCLAIM fetch per call.
	BatchSize int64
	// BlockInterval is how long XREADGROUP blocks waiting for new entries.
	BlockInterval time.Duration
	// ReclaimInterval is how often the crash-recovery safety net sweeps the
	// consumer group's pending entries.
	ReclaimInterval time.Duration
	// ReclaimMinIdle is how long an entry must sit unacknowledged before the
	// safety net reclaims it. Should comfortably exceed normal handler
	// processing time, so it only catches genuinely orphaned entries (a
	// crashed consumer) rather than messages still being worked on.
	ReclaimMinIdle time.Duration
	// MaxLen approximately caps each stream's length (MAXLEN ~) so
	// ack+republish retries don't grow it unboundedly.
	MaxLen int64
	// CommandTimeout bounds individual Ack/Nack Redis calls.
	CommandTimeout time.Duration
}

func optionsFromExtra(extra map[string]any) Options {
	opts := Options{
		BatchSize:       10,
		BlockInterval:   5 * time.Second,
		ReclaimInterval: 30 * time.Second,
		ReclaimMinIdle:  2 * time.Minute,
		MaxLen:          100_000,
		CommandTimeout:  5 * time.Second,
	}
	if v, ok := extra["batch_size"].(int64); ok && v > 0 {
		opts.BatchSize = v
	}
	if v, ok := extra["block_interval"].(time.Duration); ok && v > 0 {
		opts.BlockInterval = v
	}
	if v, ok := extra["reclaim_interval"].(time.Duration); ok && v > 0 {
		opts.ReclaimInterval = v
	}
	if v, ok := extra["reclaim_min_idle"].(time.Duration); ok && v > 0 {
		opts.ReclaimMinIdle = v
	}
	if v, ok := extra["max_len"].(int64); ok && v > 0 {
		opts.MaxLen = v
	}
	return opts
}

func (o Options) withDefaults() Options {
	if o.BatchSize <= 0 {
		o.BatchSize = 10
	}
	if o.BlockInterval <= 0 {
		o.BlockInterval = 5 * time.Second
	}
	if o.ReclaimInterval <= 0 {
		o.ReclaimInterval = 30 * time.Second
	}
	if o.ReclaimMinIdle <= 0 {
		o.ReclaimMinIdle = 2 * time.Minute
	}
	if o.MaxLen <= 0 {
		o.MaxLen = 100_000
	}
	if o.CommandTimeout <= 0 {
		o.CommandTimeout = 5 * time.Second
	}
	return o
}

// Broker implements broker.Broker on top of Redis Streams.
type Broker struct {
	rdb  *redis.Client
	opts Options
}

// New connects to the Redis server(s) described by cfg and returns a
// broker.Broker backed by Streams.
//
// Standalone mode (default): cfg.URL is a redis://[user:password@]host:port[/db]
// URL; cfg.Username/cfg.Password override whatever the URL carries, if set.
//
// Sentinel mode: set cfg.Extra["sentinel_master"] to the monitored master's
// name (e.g. "mymaster"). cfg.URL then becomes a comma-separated list of
// Sentinel host:port addresses instead of a redis:// URL — the same
// convention pkg/transport/nats already uses for a comma-separated cluster
// list. cfg.Username/cfg.Password authenticate to the primary/replicas as
// before; cfg.Extra["sentinel_username"]/["sentinel_password"] authenticate
// to the Sentinels themselves, if they require it.
func New(ctx context.Context, cfg config.Config, opts Options) (*Broker, error) {
	rdb, err := newClient(cfg)
	if err != nil {
		return nil, err
	}

	opts = opts.withDefaults()

	if err := rdb.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("redisstream: connect: %w", err)
	}

	return &Broker{rdb: rdb, opts: opts}, nil
}

// newClient builds the underlying Redis client per cfg, choosing between a
// standalone connection and a Sentinel-managed failover connection. Both
// paths return the same *redis.Client type — go-redis unifies them — so
// nothing downstream of this function needs to know which one was used.
func newClient(cfg config.Config) (*redis.Client, error) {
	if masterName, ok := cfg.Extra["sentinel_master"].(string); ok && masterName != "" {
		return newFailoverClient(cfg, masterName), nil
	}

	redisOpts, err := redis.ParseURL(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("redisstream: parse url: %w", err)
	}
	if cfg.Username != "" {
		redisOpts.Username = cfg.Username
	}
	if cfg.Password != "" {
		redisOpts.Password = cfg.Password
	}
	if cfg.ConnectTimeout > 0 {
		redisOpts.DialTimeout = cfg.ConnectTimeout
	}
	return redis.NewClient(redisOpts), nil
}

// newFailoverClient builds a Sentinel-aware client: it discovers the
// current primary through the Sentinel seed addresses in cfg.URL and
// reconnects automatically after a failover, rather than pointing at one
// fixed host:port.
func newFailoverClient(cfg config.Config, masterName string) *redis.Client {
	sentinelUsername, _ := cfg.Extra["sentinel_username"].(string)
	sentinelPassword, _ := cfg.Extra["sentinel_password"].(string)

	failoverOpts := &redis.FailoverOptions{
		MasterName:       masterName,
		SentinelAddrs:    splitAddrs(cfg.URL),
		Username:         cfg.Username,
		Password:         cfg.Password,
		SentinelUsername: sentinelUsername,
		SentinelPassword: sentinelPassword,
	}
	if cfg.ConnectTimeout > 0 {
		failoverOpts.DialTimeout = cfg.ConnectTimeout
	}
	return redis.NewFailoverClient(failoverOpts)
}

// splitAddrs parses a comma-separated "host:port,host:port,..." list,
// trimming whitespace and dropping empty entries.
func splitAddrs(s string) []string {
	parts := strings.Split(s, ",")
	addrs := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			addrs = append(addrs, p)
		}
	}
	return addrs
}

func (b *Broker) Close() error {
	return b.rdb.Close()
}

func (b *Broker) HealthCheck(ctx context.Context) error {
	return b.rdb.Ping(ctx).Err()
}

// Request is not implemented: Redis Streams has no request-reply primitive
// analogous to NATS core requests.
func (b *Broker) Request(ctx context.Context, subject string, payload []byte, headers map[string]string, timeout time.Duration) (*broker.Message, error) {
	return nil, broker.ErrRequestNotSupported
}

func (b *Broker) Publish(ctx context.Context, subject string, payload []byte, headers map[string]string) error {
	if err := b.publish(ctx, subject, payload, headers, 1); err != nil {
		return fmt.Errorf("redisstream: publish: %w", err)
	}
	return nil
}

func (b *Broker) publish(ctx context.Context, subject string, payload []byte, headers map[string]string, deliveryCount int) error {
	return b.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: subject,
		MaxLen: b.opts.MaxLen,
		Approx: true,
		Values: encodeFields(payload, headers, deliveryCount),
	}).Err()
}

// ensureGroup idempotently creates subject's consumer group, ignoring the
// error Redis returns when it already exists.
func (b *Broker) ensureGroup(ctx context.Context, subject, group string) error {
	err := b.rdb.XGroupCreateMkStream(ctx, subject, group, "$").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

// Subscribe creates (if needed) a consumer group named group on subject and
// runs two loops until ctx is cancelled: one reading new entries via
// XREADGROUP, and a periodic XAUTOCLAIM safety net that reclaims entries
// orphaned by a crashed consumer. Every process calling Subscribe with the
// same (subject, group) competes for entries via distinct consumer names —
// Redis's equivalent of a Kafka/NATS JetStream consumer group.
func (b *Broker) Subscribe(ctx context.Context, subject, group string, fn func(ctx context.Context, msg *broker.Message)) error {
	if err := b.ensureGroup(ctx, subject, group); err != nil {
		return fmt.Errorf("redisstream: ensure group: %w", err)
	}

	consumer := newConsumerName()

	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	wg.Add(2)
	go func() {
		defer wg.Done()
		errCh <- b.readLoop(ctx, subject, group, consumer, fn)
	}()
	go func() {
		defer wg.Done()
		errCh <- b.reclaimLoop(ctx, subject, group, consumer, fn)
	}()

	wg.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil && !errors.Is(err, context.Canceled) {
			return err
		}
	}
	return ctx.Err()
}

func (b *Broker) readLoop(ctx context.Context, subject, group, consumer string, fn func(context.Context, *broker.Message)) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		streams, err := b.rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    group,
			Consumer: consumer,
			Streams:  []string{subject, ">"},
			Count:    b.opts.BatchSize,
			Block:    b.opts.BlockInterval,
		}).Result()
		if err != nil {
			if errors.Is(err, redis.Nil) {
				continue // block timed out with no new entries
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("redisstream: xreadgroup: %w", err)
		}

		for _, stream := range streams {
			for _, m := range stream.Messages {
				fn(ctx, b.toBrokerMessage(subject, group, m))
			}
		}
	}
}

func (b *Broker) reclaimLoop(ctx context.Context, subject, group, consumer string, fn func(context.Context, *broker.Message)) error {
	ticker := time.NewTicker(b.opts.ReclaimInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			// A failed sweep is best-effort background work; it shouldn't
			// tear down the subscription. The next tick tries again.
			_ = b.reclaimOnce(ctx, subject, group, consumer, fn)
		}
	}
}

func (b *Broker) reclaimOnce(ctx context.Context, subject, group, consumer string, fn func(context.Context, *broker.Message)) error {
	start := "0-0"
	for {
		messages, next, err := b.rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream:   subject,
			Group:    group,
			MinIdle:  b.opts.ReclaimMinIdle,
			Start:    start,
			Count:    b.opts.BatchSize,
			Consumer: consumer,
		}).Result()
		if err != nil {
			return err
		}
		for _, m := range messages {
			fn(ctx, b.toBrokerMessage(subject, group, m))
		}
		if next == "0-0" || len(messages) == 0 {
			return nil
		}
		start = next
	}
}

func (b *Broker) toBrokerMessage(subject, group string, m redis.XMessage) *broker.Message {
	payload, headers, deliveryCount := decodeFields(m.Values)

	return &broker.Message{
		Subject:       subject,
		Payload:       payload,
		Headers:       headers,
		DeliveryCount: deliveryCount,
		Ack: func() error {
			ctx, cancel := context.WithTimeout(context.Background(), b.opts.CommandTimeout)
			defer cancel()
			return b.rdb.XAck(ctx, subject, group, m.ID).Err()
		},
		Nack: func(cause error, delay time.Duration) error {
			return b.nack(subject, group, m.ID, payload, headers, deliveryCount, delay)
		},
	}
}

// nack implements the "ack + republish" retry strategy: it XADDs a fresh
// copy of the message with an incremented delivery count *before* XACKing
// the original PEL entry. That ordering matters — if the process crashes
// between the two calls, the original entry is still pending and will be
// picked up by the crash-recovery safety net instead of being lost.
//
// delay is honored on a best-effort basis: a positive delay defers the
// republish via a background timer (against context.Background(), not the
// Subscribe ctx, so cancelling the subscription doesn't drop an in-flight
// delayed retry) rather than blocking the read loop for that duration.
func (b *Broker) nack(subject, group, id string, payload []byte, headers map[string]string, deliveryCount int, delay time.Duration) error {
	republish := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), b.opts.CommandTimeout)
		defer cancel()

		if err := b.publish(ctx, subject, payload, headers, deliveryCount+1); err != nil {
			return fmt.Errorf("redisstream: republish: %w", err)
		}
		if err := b.rdb.XAck(ctx, subject, group, id).Err(); err != nil {
			return fmt.Errorf("redisstream: ack original after republish: %w", err)
		}
		return nil
	}

	if delay <= 0 {
		return republish()
	}

	time.AfterFunc(delay, func() { _ = republish() })
	return nil
}

func newConsumerName() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), uuid.NewString()[:8])
}

// Stream entry field names. "payload" and "delivery_count" are reserved;
// broker.Message.Headers are flattened with the "h:" prefix so they can't
// collide with either.
const (
	fieldPayload       = "payload"
	fieldDeliveryCount = "delivery_count"
	headerFieldPrefix  = "h:"
)

// stringField extracts a stream field value as a string, accepting either
// the string go-redis reads back from Redis or the []byte encodeFields
// writes the payload field as before it's sent.
func stringField(v interface{}) (string, bool) {
	switch t := v.(type) {
	case string:
		return t, true
	case []byte:
		return string(t), true
	default:
		return "", false
	}
}

func encodeFields(payload []byte, headers map[string]string, deliveryCount int) map[string]interface{} {
	fields := make(map[string]interface{}, len(headers)+2)
	fields[fieldPayload] = payload
	fields[fieldDeliveryCount] = strconv.Itoa(deliveryCount)
	for k, v := range headers {
		fields[headerFieldPrefix+k] = v
	}
	return fields
}

// decodeFields is the inverse of encodeFields. In practice values always
// arrive as Go string here — go-redis decodes stream field values back as
// string regardless of what type they were written as (confirmed against
// stringInterfaceMapParser in the client source) — but stringField also
// accepts []byte defensively, since that's the type encodeFields itself
// writes the payload field as before it goes over the wire.
func decodeFields(values map[string]interface{}) (payload []byte, headers map[string]string, deliveryCount int) {
	deliveryCount = 1
	for k, v := range values {
		s, _ := stringField(v)
		switch {
		case k == fieldPayload:
			payload = []byte(s)
		case k == fieldDeliveryCount:
			if n, err := strconv.Atoi(s); err == nil && n > 0 {
				deliveryCount = n
			}
		case strings.HasPrefix(k, headerFieldPrefix):
			if headers == nil {
				headers = map[string]string{}
			}
			headers[strings.TrimPrefix(k, headerFieldPrefix)] = s
		}
	}
	return payload, headers, deliveryCount
}
