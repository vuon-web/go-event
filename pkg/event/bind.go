package event

import "github.com/vuon-web/go-event/pkg/serializer"

// Bind decodes evt.Payload into T using ser — a one-line convenience over
// calling ser.Unmarshal directly inside a handler.
func Bind[T any](evt *Event, ser serializer.Serializer) (T, error) {
	var v T
	err := ser.Unmarshal(evt.Payload, &v)
	return v, err
}
