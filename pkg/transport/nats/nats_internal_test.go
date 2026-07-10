package nats

import (
	"context"
	"errors"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStreamName(t *testing.T) {
	cases := map[string]string{
		"survey.created":     "survey_created",
		"survey.created.DLQ": "survey_created_DLQ",
	}
	for subject, want := range cases {
		assert.Equal(t, want, streamName(subject), "streamName(%q)", subject)
	}
}

func TestRootSubject(t *testing.T) {
	cases := map[string]string{
		"survey.created":              "survey.created",
		"survey.created.DLQ":          "survey.created",
		"survey.created.DLQNotSuffix": "survey.created.DLQNotSuffix",
	}
	for subject, want := range cases {
		assert.Equal(t, want, rootSubject(subject), "rootSubject(%q)", subject)
	}
}

// fakeMsg implements jetstream.Msg for exercising toBrokerMessage without a
// live NATS server.
type fakeMsg struct {
	data    []byte
	headers natsgo.Header
	meta    *jetstream.MsgMetadata
	metaErr error

	acked        bool
	nakked       bool
	nakWithDelay bool
	nakDelay     time.Duration
}

func (m *fakeMsg) Metadata() (*jetstream.MsgMetadata, error) { return m.meta, m.metaErr }
func (m *fakeMsg) Data() []byte                              { return m.data }
func (m *fakeMsg) Headers() natsgo.Header                    { return m.headers }
func (m *fakeMsg) Subject() string                           { return "" }
func (m *fakeMsg) Reply() string                             { return "" }
func (m *fakeMsg) Ack() error                                { m.acked = true; return nil }
func (m *fakeMsg) DoubleAck(context.Context) error           { return nil }
func (m *fakeMsg) Nak() error                                { m.nakked = true; return nil }
func (m *fakeMsg) NakWithDelay(d time.Duration) error {
	m.nakked = true
	m.nakWithDelay = true
	m.nakDelay = d
	return nil
}
func (m *fakeMsg) InProgress() error           { return nil }
func (m *fakeMsg) Term() error                 { return nil }
func (m *fakeMsg) TermWithReason(string) error { return nil }

var _ jetstream.Msg = (*fakeMsg)(nil)

func TestToBrokerMessage(t *testing.T) {
	msg := &fakeMsg{
		data: []byte(`{"foo":"bar"}`),
		headers: natsgo.Header{
			"x-event-id": []string{"evt-1"},
			"empty":      []string{},
		},
		meta: &jetstream.MsgMetadata{NumDelivered: 3},
	}

	bm := toBrokerMessage("survey.created", msg)

	assert.Equal(t, "survey.created", bm.Subject)
	assert.Equal(t, []byte(`{"foo":"bar"}`), bm.Payload)
	assert.Equal(t, "evt-1", bm.Headers["x-event-id"])
	_, hasEmpty := bm.Headers["empty"]
	assert.False(t, hasEmpty, "a header with no values should be dropped")
	assert.Equal(t, 3, bm.DeliveryCount)

	require.NoError(t, bm.Ack())
	assert.True(t, msg.acked)

	require.NoError(t, bm.Nack(errors.New("boom"), 0))
	assert.True(t, msg.nakked)
	assert.False(t, msg.nakWithDelay, "zero delay should call Nak, not NakWithDelay")
}

func TestToBrokerMessageNackWithDelay(t *testing.T) {
	msg := &fakeMsg{meta: &jetstream.MsgMetadata{NumDelivered: 1}}
	bm := toBrokerMessage("survey.created", msg)

	require.NoError(t, bm.Nack(errors.New("boom"), 2*time.Second))
	assert.True(t, msg.nakWithDelay)
	assert.Equal(t, 2*time.Second, msg.nakDelay)
}

func TestToBrokerMessageMetadataUnavailable(t *testing.T) {
	msg := &fakeMsg{metaErr: errors.New("not a jetstream message")}
	bm := toBrokerMessage("survey.created", msg)

	assert.Equal(t, 1, bm.DeliveryCount, "should default to 1 when metadata is unavailable")
}
