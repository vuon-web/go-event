// Package nats implements broker.Broker on top of NATS JetStream. It is the
// only package in go-event allowed to import github.com/nats-io/nats.go.
package nats

import (
	"context"
	"fmt"
	"strings"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/vuon-web/go-event/pkg/broker"
	"github.com/vuon-web/go-event/pkg/config"
)

// Options holds NATS/JetStream-specific tuning that has no cross-backend
// equivalent in config.Config.
type Options struct {
	// Replicas is the JetStream stream replication factor. Match your
	// cluster size (e.g. 3 for a 3-node cluster) for durability.
	Replicas int
	// MaxAge is how long JetStream retains messages regardless of ack
	// state. Zero means unlimited.
	MaxAge time.Duration
	// AckWait is how long JetStream waits for an Ack before considering a
	// delivery timed out and eligible for redelivery.
	AckWait time.Duration
}

func optionsFromExtra(extra map[string]any) Options {
	opts := Options{Replicas: 1, AckWait: 30 * time.Second}
	if v, ok := extra["replicas"].(int); ok && v > 0 {
		opts.Replicas = v
	}
	if v, ok := extra["max_age"].(time.Duration); ok {
		opts.MaxAge = v
	}
	if v, ok := extra["ack_wait"].(time.Duration); ok && v > 0 {
		opts.AckWait = v
	}
	return opts
}

// Broker implements broker.Broker on top of NATS JetStream.
type Broker struct {
	nc   *natsgo.Conn
	js   jetstream.JetStream
	opts Options
}

// New connects to the NATS server(s) described by cfg and returns a
// broker.Broker backed by JetStream.
func New(ctx context.Context, cfg config.Config, opts Options) (*Broker, error) {
	if opts.Replicas <= 0 {
		opts.Replicas = 1
	}
	if opts.AckWait <= 0 {
		opts.AckWait = 30 * time.Second
	}

	natsOpts := []natsgo.Option{
		natsgo.Name("go-event"),
		// A clustered server advertises its peers' addresses (via INFO's
		// connect_urls) for client failover. Those are frequently unreachable
		// from wherever the client actually runs — e.g. a cluster running in
		// Docker advertises its internal bridge-network IPs, which aren't
		// reachable from the host. Reconnect should stick to the URLs cfg.URL
		// explicitly gave us instead of silently trying to dial addresses the
		// caller never configured.
		natsgo.IgnoreDiscoveredServers(),
	}
	if cfg.Username != "" {
		natsOpts = append(natsOpts, natsgo.UserInfo(cfg.Username, cfg.Password))
	}
	if cfg.Token != "" {
		natsOpts = append(natsOpts, natsgo.Token(cfg.Token))
	}
	if cfg.ConnectTimeout > 0 {
		natsOpts = append(natsOpts, natsgo.Timeout(cfg.ConnectTimeout))
	}
	if cfg.MaxReconnects != 0 {
		natsOpts = append(natsOpts, natsgo.MaxReconnects(cfg.MaxReconnects))
	} else {
		natsOpts = append(natsOpts, natsgo.MaxReconnects(-1))
	}

	nc, err := natsgo.Connect(cfg.URL, natsOpts...)
	if err != nil {
		return nil, fmt.Errorf("nats: connect: %w", err)
	}

	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("nats: jetstream: %w", err)
	}

	return &Broker{nc: nc, js: js, opts: opts}, nil
}

func (b *Broker) Close() error {
	return b.nc.Drain()
}

func (b *Broker) HealthCheck(ctx context.Context) error {
	if status := b.nc.Status(); status != natsgo.CONNECTED {
		return fmt.Errorf("nats: not connected (status=%s)", status)
	}
	return nil
}

// streamName derives a valid, deterministic JetStream stream name from a
// subject (stream names can't contain '.', '*', '>').
func streamName(subject string) string {
	return strings.NewReplacer(".", "_", "*", "_", ">", "_").Replace(subject)
}

// rootSubject strips a trailing ".DLQ" so a topic and its DLQ variant always
// normalize to the same stream. Without this, ensureStream(subject) and
// ensureStream(subject+".DLQ") — called concurrently by a topic subscriber
// and its DLQ subscriber — would race to create two *different* stream
// configs (one scoped to the topic, one scoped to the DLQ subject) whose
// subjects overlap, and whichever loses the race gets a "subjects overlap"
// error from JetStream. Normalizing first means both sides always request
// the identical stream config, so the race is harmless: JetStream just
// creates it once and no-ops the second identical request.
func rootSubject(subject string) string {
	return strings.TrimSuffix(subject, ".DLQ")
}

// ensureStream idempotently creates or updates the JetStream stream backing
// subject's root topic, with subjects covering both the root and its
// "<root>.DLQ" child, so dead-lettering never needs separate stream
// configuration.
func (b *Broker) ensureStream(ctx context.Context, subject string) (jetstream.Stream, error) {
	root := rootSubject(subject)
	return b.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:      streamName(root),
		Subjects:  []string{root, root + ".>"},
		Retention: jetstream.LimitsPolicy,
		Storage:   jetstream.FileStorage,
		Replicas:  b.opts.Replicas,
		MaxAge:    b.opts.MaxAge,
	})
}

func (b *Broker) Publish(ctx context.Context, subject string, payload []byte, headers map[string]string) error {
	if _, err := b.ensureStream(ctx, subject); err != nil {
		return fmt.Errorf("nats: ensure stream: %w", err)
	}
	msg := &natsgo.Msg{Subject: subject, Data: payload, Header: natsgo.Header{}}
	for k, v := range headers {
		msg.Header.Set(k, v)
	}
	if _, err := b.js.PublishMsg(ctx, msg); err != nil {
		return fmt.Errorf("nats: publish: %w", err)
	}
	return nil
}

// Subscribe creates a durable JetStream pull consumer named group, filtered
// to subject. Every process calling Subscribe with the same (subject,
// group) competes for messages off the same durable consumer — JetStream's
// equivalent of a Kafka/Redis Streams consumer group.
func (b *Broker) Subscribe(ctx context.Context, subject, group string, fn func(ctx context.Context, msg *broker.Message)) error {
	stream, err := b.ensureStream(ctx, subject)
	if err != nil {
		return fmt.Errorf("nats: ensure stream: %w", err)
	}

	consumer, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:       group,
		FilterSubject: subject,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       b.opts.AckWait,
		// Unbounded: event.Consumer enforces the real retry.Policy and Acks
		// once it dead-letters, so JetStream's own MaxDeliver should never
		// need to kick in first.
		MaxDeliver: -1,
	})
	if err != nil {
		return fmt.Errorf("nats: consumer: %w", err)
	}

	consCtx, err := consumer.Consume(func(m jetstream.Msg) {
		fn(ctx, toBrokerMessage(subject, m))
	})
	if err != nil {
		return fmt.Errorf("nats: consume: %w", err)
	}
	defer consCtx.Stop()

	<-ctx.Done()
	return ctx.Err()
}

func toBrokerMessage(subject string, m jetstream.Msg) *broker.Message {
	meta, _ := m.Metadata()

	headers := make(map[string]string, len(m.Headers()))
	for k, vs := range m.Headers() {
		if len(vs) > 0 {
			headers[k] = vs[0]
		}
	}

	delivered := 1
	if meta != nil {
		delivered = int(meta.NumDelivered)
	}

	return &broker.Message{
		Subject:       subject,
		Payload:       m.Data(),
		Headers:       headers,
		DeliveryCount: delivered,
		Ack:           func() error { return m.Ack() },
		Nack: func(cause error, delay time.Duration) error {
			if delay > 0 {
				return m.NakWithDelay(delay)
			}
			return m.Nak()
		},
	}
}

func (b *Broker) Request(ctx context.Context, subject string, payload []byte, headers map[string]string, timeout time.Duration) (*broker.Message, error) {
	msg := &natsgo.Msg{Subject: subject, Data: payload, Header: natsgo.Header{}}
	for k, v := range headers {
		msg.Header.Set(k, v)
	}

	reqCtx := ctx
	if timeout > 0 {
		var cancel context.CancelFunc
		reqCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	reply, err := b.nc.RequestMsgWithContext(reqCtx, msg)
	if err != nil {
		return nil, fmt.Errorf("nats: request: %w", err)
	}

	respHeaders := make(map[string]string, len(reply.Header))
	for k, vs := range reply.Header {
		if len(vs) > 0 {
			respHeaders[k] = vs[0]
		}
	}
	return &broker.Message{
		Subject: reply.Subject,
		Payload: reply.Data,
		Headers: respHeaders,
		Ack:     func() error { return nil },
		Nack:    func(error, time.Duration) error { return nil },
	}, nil
}
