package serializer

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type samplePayload struct {
	SurveyID string `json:"survey_id"`
	Count    int    `json:"count"`
}

func TestJSONRoundTrip(t *testing.T) {
	ser := JSON()

	data, err := ser.Marshal(samplePayload{SurveyID: "s-1", Count: 3})
	require.NoError(t, err)
	assert.JSONEq(t, `{"survey_id":"s-1","count":3}`, string(data))

	var got samplePayload
	require.NoError(t, ser.Unmarshal(data, &got))
	assert.Equal(t, samplePayload{SurveyID: "s-1", Count: 3}, got)
}

func TestJSONUnmarshalError(t *testing.T) {
	ser := JSON()

	var got samplePayload
	err := ser.Unmarshal([]byte("not json"), &got)
	assert.Error(t, err)
}

func TestJSONName(t *testing.T) {
	assert.Equal(t, "json", JSON().Name())
}
