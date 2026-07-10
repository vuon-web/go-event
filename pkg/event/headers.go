package event

import (
	"strings"
	"time"
)

// Envelope fields travel as broker message headers, prefixed x-event-*, so
// the wire payload stays pure domain data (debuggable directly against the
// broker) while the envelope round-trips independently of it.
const (
	headerEventID            = "x-event-id"
	headerEventType          = "x-event-type"
	headerEventVersion       = "x-event-version"
	headerEventTimestamp     = "x-event-timestamp"
	headerEventSource        = "x-event-source"
	headerEventTenantID      = "x-event-tenant-id"
	headerEventTraceID       = "x-event-trace-id"
	headerEventCorrelationID = "x-event-correlation-id"
	metadataHeaderPrefix     = "x-event-meta-"
)

func encodeHeaders(evt *Event) map[string]string {
	h := map[string]string{
		headerEventID:            evt.ID,
		headerEventType:          string(evt.Type),
		headerEventVersion:       evt.Version,
		headerEventTimestamp:     evt.Timestamp.UTC().Format(time.RFC3339Nano),
		headerEventSource:        evt.Source,
		headerEventTenantID:      evt.TenantID,
		headerEventTraceID:       evt.TraceID,
		headerEventCorrelationID: evt.CorrelationID,
	}
	for k, v := range evt.Metadata {
		h[metadataHeaderPrefix+k] = v
	}
	return h
}

func decodeHeaders(headers map[string]string) Event {
	evt := Event{
		ID:            headers[headerEventID],
		Type:          Type(headers[headerEventType]),
		Version:       headers[headerEventVersion],
		Source:        headers[headerEventSource],
		TenantID:      headers[headerEventTenantID],
		TraceID:       headers[headerEventTraceID],
		CorrelationID: headers[headerEventCorrelationID],
	}
	if ts := headers[headerEventTimestamp]; ts != "" {
		if t, err := time.Parse(time.RFC3339Nano, ts); err == nil {
			evt.Timestamp = t
		}
	}
	for k, v := range headers {
		if rest, ok := strings.CutPrefix(k, metadataHeaderPrefix); ok {
			if evt.Metadata == nil {
				evt.Metadata = Metadata{}
			}
			evt.Metadata[rest] = v
		}
	}
	return evt
}
