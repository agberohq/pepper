package envelope

import "github.com/agberohq/pepper/internal/config"

type Data map[string]any

func (e Data) MsgType() string   { v, _ := e[config.KeyMsgType].(string); return v }
func (e Data) CorrID() string    { v, _ := e[config.KeyCorrID].(string); return v }
func (e Data) OriginID() string  { v, _ := e[config.KeyOriginID].(string); return v }
func (e Data) Payload() []byte   { v, _ := e[config.KeyPayload].([]byte); return v }
func (e Data) WorkerID() string  { v, _ := e[config.KeyWorkerID].(string); return v }
func (e Data) Cap() string       { v, _ := e[config.KeyCap].(string); return v }
func (e Data) CapVer() string    { v, _ := e[config.KeyCapVer].(string); return v }
func (e Data) Code() string      { v, _ := e[config.KeyCode].(string); return v }
func (e Data) Message() string   { v, _ := e[config.KeyMessage].(string); return v }
func (e Data) DeadlineMs() int64 { v, _ := e[config.KeyDeadlineMs].(float64); return int64(v) }
func (e Data) Hop() uint8        { return toUint8(e[config.KeyHop]) }
func (e Data) Group() string     { v, _ := e[config.KeyGroup].(string); return v }
func (e Data) Dispatch() string  { v, _ := e[config.KeyDispatch].(string); return v }

// Meta returns the envelope's meta map.
// msgpack decodes nested dicts as map[any]any, not map[string]any, so we
// normalise both variants here to avoid silent type-assertion failures.
func (e Data) Meta() map[string]any {
	v := e[config.KeyMeta]
	if m, ok := v.(map[string]any); ok {
		return m
	}
	if m, ok := v.(map[any]any); ok {
		out := make(map[string]any, len(m))
		for k, val := range m {
			if ks, ok := k.(string); ok {
				out[ks] = val
			}
		}
		return out
	}
	return nil
}

func (e Data) Groups() []string { return toStringSlice(e[config.KeyGroups]) }
func (e Data) Blobs() []string {
	m := e.Meta()
	if m == nil {
		return nil
	}
	return toStringSlice(m[config.KeyBlobs])
}
func (e Data) ForwardTo() string { v, _ := e[config.KeyForwardTo].(string); return v }
func (e Data) GatherAt() string  { v, _ := e[config.KeyGatherAt].(string); return v }
func (e Data) Int64(key string) int64 {
	switch val := e[key].(type) {
	case int64:
		return val
	case float64:
		return int64(val)
	case uint64:
		return int64(val)
	}
	return 0
}

func toUint8(v any) uint8 {
	switch val := v.(type) {
	case uint8:
		return val
	case int64:
		return uint8(val)
	case float64:
		return uint8(val)
	}
	return 0
}

func toStringSlice(v any) []string {
	if v == nil {
		return nil
	}
	raw, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(raw))
	for _, r := range raw {
		if s, ok := r.(string); ok {
			out = append(out, s)
		}
	}
	return out
}
