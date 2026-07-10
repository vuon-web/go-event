package event

import (
	"testing"
	"time"
)

func TestHeaderRoundTrip(t *testing.T) {
	original := Event{
		ID:            "evt-1",
		Type:          Type("survey.created"),
		Version:       "1",
		Timestamp:     time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC),
		Source:        "quickstart",
		TenantID:      "tenant-a",
		TraceID:       "trace-1",
		CorrelationID: "corr-1",
		Metadata:      Metadata{"foo": "bar", "baz": "qux"},
	}

	headers := encodeHeaders(&original)
	decoded := decodeHeaders(headers)

	if decoded.ID != original.ID {
		t.Errorf("ID = %q, want %q", decoded.ID, original.ID)
	}
	if decoded.Type != original.Type {
		t.Errorf("Type = %q, want %q", decoded.Type, original.Type)
	}
	if decoded.Version != original.Version {
		t.Errorf("Version = %q, want %q", decoded.Version, original.Version)
	}
	if !decoded.Timestamp.Equal(original.Timestamp) {
		t.Errorf("Timestamp = %v, want %v", decoded.Timestamp, original.Timestamp)
	}
	if decoded.Source != original.Source {
		t.Errorf("Source = %q, want %q", decoded.Source, original.Source)
	}
	if decoded.TenantID != original.TenantID {
		t.Errorf("TenantID = %q, want %q", decoded.TenantID, original.TenantID)
	}
	if decoded.TraceID != original.TraceID {
		t.Errorf("TraceID = %q, want %q", decoded.TraceID, original.TraceID)
	}
	if decoded.CorrelationID != original.CorrelationID {
		t.Errorf("CorrelationID = %q, want %q", decoded.CorrelationID, original.CorrelationID)
	}
	for k, v := range original.Metadata {
		if decoded.Metadata[k] != v {
			t.Errorf("Metadata[%q] = %q, want %q", k, decoded.Metadata[k], v)
		}
	}
}

func TestDecodeHeadersEmpty(t *testing.T) {
	decoded := decodeHeaders(nil)
	if !decoded.Timestamp.IsZero() {
		t.Errorf("Timestamp = %v, want zero value for missing header", decoded.Timestamp)
	}
	if decoded.Metadata != nil {
		t.Errorf("Metadata = %v, want nil when no metadata headers present", decoded.Metadata)
	}
}
