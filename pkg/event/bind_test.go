package event

import (
	"testing"

	"github.com/vuon-web/go-event/pkg/serializer"
)

type testPayload struct {
	SurveyID string `json:"survey_id"`
}

func TestBind(t *testing.T) {
	ser := serializer.JSON()
	data, err := ser.Marshal(testPayload{SurveyID: "s-1"})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	evt := &Event{Payload: data}

	got, err := Bind[testPayload](evt, ser)
	if err != nil {
		t.Fatalf("Bind: %v", err)
	}
	if got.SurveyID != "s-1" {
		t.Errorf("SurveyID = %q, want %q", got.SurveyID, "s-1")
	}
}

func TestBindInvalidPayload(t *testing.T) {
	ser := serializer.JSON()
	evt := &Event{Payload: []byte("not json")}

	if _, err := Bind[testPayload](evt, ser); err == nil {
		t.Fatal("Bind: want error for invalid payload, got nil")
	}
}
