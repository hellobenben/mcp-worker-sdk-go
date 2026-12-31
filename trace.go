package mcpworker

import (
	"encoding/json"
	"strings"
)

// TraceContext carries observation metadata independently of the task inputs.
// Only the host's tracing implementation can establish a trusted remote parent.
type TraceContext struct {
	Traceparent string `json:"traceparent"`
	Tracestate  string `json:"tracestate,omitempty"`
}

// Invalid optional metadata must never poison a claim or a recovery batch.
func (t *ClaimedTask) UnmarshalJSON(raw []byte) error {
	type wire ClaimedTask
	var v struct {
		wire
		Source json.RawMessage `json:"traceContext"`
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		return err
	}
	*t = ClaimedTask(v.wire)
	if len(v.Source) == 0 {
		return nil
	}
	var source TraceContext
	if decodeFields(v.Source, map[string]any{"traceparent": &source.Traceparent, "tracestate": &source.Tracestate}) != nil {
		return nil
	}
	p := source.Traceparent
	if len(p) != 55 || !strings.HasPrefix(p, "00-") || p[35] != '-' || p[52] != '-' || len(source.Tracestate) > 512 || strings.ContainsAny(source.Tracestate, "\r\n") {
		return nil
	}
	t.TraceContext = &source
	return nil
}
