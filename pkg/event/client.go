package event

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/vuon-web/go-event/pkg/broker"
	"github.com/vuon-web/go-event/pkg/serializer"
)

// Client is the default Publisher implementation: it fills in the Event
// envelope, serializes Payload, and hands the result to a broker.Broker.
type Client struct {
	b      broker.Broker
	ser    serializer.Serializer
	source string
}

// NewClient builds a Client. source identifies this service in every
// published event's envelope (Event.Source).
func NewClient(b broker.Broker, ser serializer.Serializer, source string) *Client {
	return &Client{b: b, ser: ser, source: source}
}

func (c *Client) Publish(ctx context.Context, eventType Type, payload any, opts ...Option) error {
	data, err := c.ser.Marshal(payload)
	if err != nil {
		return err
	}

	evt := Event{
		ID:        uuid.NewString(),
		Type:      eventType,
		Version:   "1",
		Timestamp: time.Now(),
		Source:    c.source,
	}
	for _, opt := range opts {
		opt(&evt)
	}
	if evt.CorrelationID == "" {
		evt.CorrelationID = evt.ID
	}

	return c.b.Publish(ctx, string(eventType), data, encodeHeaders(&evt))
}
