package serializer

import "encoding/json"

type jsonSerializer struct{}

// JSON is the default Serializer, backed by encoding/json.
func JSON() Serializer { return jsonSerializer{} }

func (jsonSerializer) Marshal(v any) ([]byte, error)      { return json.Marshal(v) }
func (jsonSerializer) Unmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }
func (jsonSerializer) Name() string                       { return "json" }
