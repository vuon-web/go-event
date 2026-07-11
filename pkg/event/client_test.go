package event

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vuon-web/go-event/pkg/serializer"
)

type publishTestPayload struct {
	SurveyID string `json:"survey_id"`
}

func TestClientPublish(t *testing.T) {
	fb := newFakeBroker()
	ser := serializer.JSON()
	client := NewClient(fb, ser, "test-service")

	err := client.Publish(context.Background(), Type("survey.created"), publishTestPayload{SurveyID: "s-1"})
	require.NoError(t, err)
	require.Len(t, fb.published, 1)

	msg := fb.published[0]
	assert.Equal(t, "survey.created", msg.Subject)

	var got publishTestPayload
	require.NoError(t, ser.Unmarshal(msg.Payload, &got))
	assert.Equal(t, publishTestPayload{SurveyID: "s-1"}, got)

	evt := decodeHeaders(msg.Headers)
	assert.NotEmpty(t, evt.ID)
	assert.Equal(t, Type("survey.created"), evt.Type)
	assert.Equal(t, "1", evt.Version)
	assert.Equal(t, "test-service", evt.Source)
	assert.WithinDuration(t, time.Now(), evt.Timestamp, 5*time.Second)
	assert.Equal(t, evt.ID, evt.CorrelationID, "CorrelationID should default to ID when not set via Option")
}

func TestClientPublishOptionsOverrideDefaults(t *testing.T) {
	fb := newFakeBroker()
	ser := serializer.JSON()
	client := NewClient(fb, ser, "test-service")

	err := client.Publish(context.Background(), Type("survey.created"), publishTestPayload{SurveyID: "s-1"},
		WithTenantID("tenant-a"),
		WithTraceID("trace-1"),
		WithCorrelationID("corr-1"),
		WithMetadata(Metadata{"foo": "bar"}),
		WithVersion("2"),
	)
	require.NoError(t, err)

	evt := decodeHeaders(fb.published[0].Headers)
	assert.Equal(t, "tenant-a", evt.TenantID)
	assert.Equal(t, "trace-1", evt.TraceID)
	assert.Equal(t, "corr-1", evt.CorrelationID)
	assert.Equal(t, "bar", evt.Metadata["foo"])
	assert.Equal(t, "2", evt.Version)
}

func TestClientPublishMarshalError(t *testing.T) {
	fb := newFakeBroker()
	ser := serializer.JSON()
	client := NewClient(fb, ser, "test-service")

	// Channels aren't JSON-marshalable, so this should fail before ever
	// reaching the broker.
	err := client.Publish(context.Background(), Type("survey.created"), make(chan int))
	assert.Error(t, err)
	assert.Empty(t, fb.published)
}
