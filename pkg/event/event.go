// Package event is the business-facing core of go-event. Business code
// should only ever import this package — never a broker SDK or even
// pkg/broker directly.
package event

import "time"

// Type identifies a domain event, e.g.:
//
//	const SurveyCreated event.Type = "survey.created"
//
// Business code should always publish/subscribe using a typed constant,
// never a raw string.
type Type string

// Metadata is arbitrary application-defined key/value data attached to an
// event, distinct from the well-known envelope fields below.
type Metadata map[string]string

// Event is the envelope every published/received domain event carries.
// Business code only ever provides Payload (via Publisher.Publish); every
// other field is filled in by Client on publish, or reconstructed by
// Consumer on receive.
type Event struct {
	ID            string
	Type          Type
	Version       string
	Timestamp     time.Time
	Source        string
	TenantID      string
	TraceID       string
	CorrelationID string
	Metadata      Metadata

	// Payload is the serialized domain payload. Use Bind to decode it into a
	// concrete type.
	Payload []byte

	// DeliveryCount is how many times this event has been delivered,
	// including the current attempt. Consumer checks this against a
	// retry.Policy to decide retry vs dead-letter.
	DeliveryCount int
}
