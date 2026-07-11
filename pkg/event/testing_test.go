package event

import (
	"context"
	"time"

	"github.com/vuon-web/go-event/pkg/broker"
)

type publishedMessage struct {
	Subject string
	Payload []byte
	Headers map[string]string
}

// ackRecord captures how fakeBroker.deliver's synthesized broker.Message was
// resolved by Consumer.
type ackRecord struct {
	acked     bool
	nacked    bool
	nackErr   error
	nackDelay time.Duration
}

// fakeBroker is a minimal in-memory broker.Broker used to drive
// pkg/event's Client/Consumer deterministically, without a real broker.
type fakeBroker struct {
	published   []publishedMessage
	handlers    map[string]func(ctx context.Context, msg *broker.Message)
	failPublish map[string]error
}

func newFakeBroker() *fakeBroker {
	return &fakeBroker{handlers: map[string]func(ctx context.Context, msg *broker.Message){}}
}

func (f *fakeBroker) Publish(ctx context.Context, subject string, payload []byte, headers map[string]string) error {
	f.published = append(f.published, publishedMessage{Subject: subject, Payload: payload, Headers: headers})
	if err, ok := f.failPublish[subject]; ok {
		return err
	}
	return nil
}

func (f *fakeBroker) Subscribe(ctx context.Context, subject, group string, fn func(ctx context.Context, msg *broker.Message)) error {
	f.handlers[subject] = fn
	return nil
}

func (f *fakeBroker) Request(ctx context.Context, subject string, payload []byte, headers map[string]string, timeout time.Duration) (*broker.Message, error) {
	return nil, nil
}

func (f *fakeBroker) HealthCheck(ctx context.Context) error { return nil }

func (f *fakeBroker) Close() error { return nil }

// deliver synchronously invokes whatever handler Subscribe registered for
// subject, simulating the broker delivering one message, and returns how
// the resulting broker.Message's Ack/Nack was resolved.
func (f *fakeBroker) deliver(ctx context.Context, subject string, payload []byte, headers map[string]string, deliveryCount int) *ackRecord {
	fn, ok := f.handlers[subject]
	if !ok {
		panic("fakeBroker: no handler registered for subject " + subject)
	}

	rec := &ackRecord{}
	msg := &broker.Message{
		Subject:       subject,
		Payload:       payload,
		Headers:       headers,
		DeliveryCount: deliveryCount,
		Ack: func() error {
			rec.acked = true
			return nil
		},
		Nack: func(cause error, delay time.Duration) error {
			rec.nacked = true
			rec.nackErr = cause
			rec.nackDelay = delay
			return nil
		},
	}
	fn(ctx, msg)
	return rec
}

var _ broker.Broker = (*fakeBroker)(nil)
