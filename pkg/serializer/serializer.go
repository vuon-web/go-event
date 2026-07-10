// Package serializer defines the payload (de)serialization abstraction used
// by pkg/event when converting between domain values and wire bytes.
package serializer

// Serializer converts between a Go value and its wire representation.
type Serializer interface {
	Marshal(v any) ([]byte, error)
	Unmarshal(data []byte, v any) error

	// Name identifies the wire format, e.g. for a "x-event-content-type"
	// header so consumers on a mixed-serializer topic can pick the right one.
	Name() string
}
