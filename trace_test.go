package mcpworker

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestFrozenContextOutsideFingerprint(t *testing.T) {
	var claim ClaimResponse
	if err := json.Unmarshal(readFixture(t, "claim-response.json"), &claim); err != nil {
		t.Fatal(err)
	}
	item := claim.Items[0]
	if item.TraceContext == nil || item.TraceContext.Tracestate != "example=fixture" {
		t.Fatal("lost carrier")
	}
	before := inputFingerprint(item)
	item.TraceContext = nil
	if before != inputFingerprint(item) {
		t.Fatal("carrier changed evidence identity")
	}
	encoded, _ := json.Marshal(item)
	if strings.Contains(string(encoded), "traceContext") {
		t.Fatal("emitted absent carrier")
	}
	for _, bad := range []string{`{"traceparent":"bad","input":1}`, `{"traceparent":4}`, `{"tracestate":"k=v"}`, `{"traceparent":"a","traceparent":"b"}`} {
		var task ClaimedTask
		if json.Unmarshal([]byte(`{"taskId":"x","traceContext":`+bad+`}`), &task) != nil || task.TaskID != "x" || task.TraceContext != nil {
			t.Fatal("invalid observation changed business task")
		}
	}
}
