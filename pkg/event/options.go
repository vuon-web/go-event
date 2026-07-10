package event

// Option customizes a single Publish call's envelope fields.
type Option func(*Event)

func WithVersion(v string) Option { return func(e *Event) { e.Version = v } }

func WithTenantID(id string) Option { return func(e *Event) { e.TenantID = id } }

func WithTraceID(id string) Option { return func(e *Event) { e.TraceID = id } }

func WithCorrelationID(id string) Option { return func(e *Event) { e.CorrelationID = id } }

func WithMetadata(md Metadata) Option {
	return func(e *Event) {
		if e.Metadata == nil {
			e.Metadata = Metadata{}
		}
		for k, v := range md {
			e.Metadata[k] = v
		}
	}
}
