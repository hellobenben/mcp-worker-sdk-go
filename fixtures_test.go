package mcpworker

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "worker-v1", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return data
}

func mustTime(t *testing.T, value string) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339, value)
	if err != nil {
		t.Fatalf("parse time %q: %v", value, err)
	}
	return ts
}

func jsonEqual(t *testing.T, want, got []byte) bool {
	t.Helper()
	var a, b any
	if err := json.Unmarshal(want, &a); err != nil {
		t.Fatalf("unmarshal want: %v", err)
	}
	if err := json.Unmarshal(got, &b); err != nil {
		t.Fatalf("unmarshal got: %v", err)
	}
	return reflect.DeepEqual(a, b)
}

func assertJSONEqual(t *testing.T, want, got []byte) {
	t.Helper()
	if !jsonEqual(t, want, got) {
		t.Errorf("JSON mismatch:\nwant: %s\ngot:  %s", want, got)
	}
}

func TestFixturesUnmarshalMarshal(t *testing.T) {
	t.Run("claim-request.json", func(t *testing.T) {
		var v ClaimRequest
		data := readFixture(t, "claim-request.json")
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if v.InstanceID != "worker-a" || v.RequestID != "claim-1" || v.FreeSlots != 4 || v.WaitMs != 20000 {
			t.Errorf("unexpected claim request: %+v", v)
		}
		if len(v.Destinations) != 1 || v.Destinations[0] != (ReadyDestination{Destination: "cinema-http", Revision: 7}) {
			t.Errorf("unexpected destinations: %+v", v.Destinations)
		}
		out, _ := json.Marshal(v)
		assertJSONEqual(t, data, out)
	})

	t.Run("claim-response.json", func(t *testing.T) {
		var v ClaimResponse
		data := readFixture(t, "claim-response.json")
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if len(v.Items) != 1 {
			t.Fatalf("items = %d", len(v.Items))
		}
		item := v.Items[0]
		if item.TaskID != "task-1" || item.Destination != "cinema-http" || item.Generation != 1 || item.LeaseID != "lease-1" {
			t.Errorf("unexpected identity: %+v", item)
		}
		if item.DefinitionRevision != 7 {
			t.Errorf("definitionRevision = %d", item.DefinitionRevision)
		}
		if !item.LeaseExpiresAt.Equal(mustTime(t, "2026-12-25T10:00:30Z")) ||
			!item.QueueExpiresAt.Equal(mustTime(t, "2026-12-25T10:05:00Z")) ||
			!item.ExecutionDeadlineAt.Equal(mustTime(t, "2026-12-25T10:30:00Z")) {
			t.Errorf("unexpected times: %+v", item)
		}
		if item.StartedAt != nil {
			t.Errorf("startedAt should be nil, got %v", item.StartedAt)
		}
		if item.Input.Context.Route != "cinema" || item.Input.Context.GrantID != "g1" || item.Input.Context.Headers["X-User-Id"] != "u1" {
			t.Errorf("unexpected context: %+v", item.Input.Context)
		}
		if item.Input.Tool.Name != "cinema_getUser" || item.Input.Tool.UpstreamName != "getUser" ||
			item.Input.Tool.Method != "GET" || item.Input.Tool.Path != "/users/{id}" ||
			item.Input.Tool.BaseURL != "https://api.example.test" || item.Input.Tool.OperationID != "getUser" {
			t.Errorf("unexpected tool: %+v", item.Input.Tool)
		}
		if !jsonEqual(t, []byte(`{"id":"42"}`), item.Input.Arguments) {
			t.Errorf("arguments = %s", item.Input.Arguments)
		}
		out, _ := json.Marshal(v)
		assertJSONEqual(t, data, out)
	})

	t.Run("complete-request.json", func(t *testing.T) {
		var v CompleteRequest
		data := readFixture(t, "complete-request.json")
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if v.InstanceID != "worker-a" || v.TaskID != "task-1" || v.Generation != 1 || v.LeaseID != "lease-1" || v.RequestID != "complete-1" {
			t.Errorf("unexpected identity: %+v", v)
		}
		if v.Category != "ok" || v.Message != "" {
			t.Errorf("unexpected outcome: %+v", v)
		}
		wantOutput := []byte(`{"content":[{"type":"text","text":"{\"id\":42}"}],"isError":false}`)
		if !jsonEqual(t, wantOutput, v.Output) {
			t.Errorf("output = %s", v.Output)
		}
		out, _ := json.Marshal(v)
		assertJSONEqual(t, data, out)
	})

	t.Run("complete-response.json", func(t *testing.T) {
		var v CompleteResponse
		data := readFixture(t, "complete-response.json")
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if v.TaskID != "task-1" || !v.Confirmed || !v.Released {
			t.Errorf("unexpected response: %+v", v)
		}
		out, _ := json.Marshal(v)
		assertJSONEqual(t, data, out)
	})

	t.Run("config-full.json", func(t *testing.T) {
		var v ConfigSnapshot
		data := readFixture(t, "config-full.json")
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if v.Revision != 7 || v.FullRequired || len(v.Destinations) != 2 {
			t.Fatalf("unexpected snapshot header: %+v", v)
		}
		d := v.Destinations[0]
		if d.Destination != "cinema-http" || d.Revision != 7 || d.Removed || !d.Enabled || d.Protocol != "http" || d.SourceID != "s1" {
			t.Errorf("unexpected destination: %+v", d)
		}
		wantSource := SourceConfig{
			Kind: "openapi", Namespace: "cinema", Name: "Cinema",
			FetchURL: "https://docs.example.test/openapi.json",
			BaseURL:  "https://api.example.test",
		}
		if d.Source != wantSource {
			t.Errorf("source = %+v", d.Source)
		}
		if len(d.Tools) != 1 {
			t.Fatalf("tools = %d", len(d.Tools))
		}
		tool := d.Tools[0]
		if tool.Name != "cinema_getUser" || tool.UpstreamName != "getUser" || tool.Description != "Get one user" ||
			tool.Method != "GET" || tool.Path != "/users/{id}" || tool.BaseURL != "https://api.example.test" || tool.OperationID != "getUser" {
			t.Errorf("tool = %+v", tool)
		}
		if !jsonEqual(t, []byte(`{"type":"object","properties":{"id":{"type":"string"}}}`), tool.InputSchema) {
			t.Errorf("inputSchema = %s", tool.InputSchema)
		}
		if tool.Tags != nil {
			t.Errorf("tags should be nil, got %v", tool.Tags)
		}
		if len(d.Credentials) != 1 {
			t.Fatalf("credentials = %d", len(d.Credentials))
		}
		wantCred := CredentialDelivery{
			ID: "c1", Kind: "bearer", Name: "api-key", InjectAt: "header", InjectKey: "Authorization",
			ValueFrom: "secret", FromHeader: "", Value: "Bearer example-placeholder",
		}
		if d.Credentials[0] != wantCred {
			t.Errorf("credential = %+v", d.Credentials[0])
		}
		if d.Limits != (Limits{MaxBodyBytes: 1048576, RequestTimeoutMs: 30000}) {
			t.Errorf("limits = %+v", d.Limits)
		}
		m := v.Destinations[1]
		if m.Destination != "remote-mcp" || m.Revision != 5 || m.Protocol != "mcp" || m.SourceID != "s2" {
			t.Errorf("second destination = %+v", m)
		}
		if m.Source.Kind != "mcp" || m.Source.Namespace != "remote" || m.Source.Name != "Remote" || m.Source.ServerURL != "https://mcp.example.test/rpc" {
			t.Errorf("second source = %+v", m.Source)
		}
		if len(m.Tools) != 1 || m.Tools[0].Name != "remote_listFilms" || m.Tools[0].UpstreamName != "listFilms" ||
			m.Tools[0].Method != "" || m.Tools[0].Path != "" || m.Tools[0].BaseURL != "" || m.Tools[0].OperationID != "" {
			t.Errorf("second tools = %+v", m.Tools)
		}
		if m.Credentials == nil || len(m.Credentials) != 0 {
			t.Errorf("second credentials = %#v", m.Credentials)
		}
		out, _ := json.Marshal(v)
		assertJSONEqual(t, data, out)
	})

	t.Run("config-incremental.json", func(t *testing.T) {
		var v ConfigSnapshot
		data := readFixture(t, "config-incremental.json")
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if v.Revision != 8 || v.FullRequired || len(v.Destinations) != 1 {
			t.Fatalf("unexpected snapshot: %+v", v)
		}
		d := v.Destinations[0]
		if d.Destination != "cinema-http" || d.Revision != 8 || d.Tools == nil || len(d.Tools) != 0 || d.Credentials == nil || len(d.Credentials) != 0 {
			t.Errorf("unexpected destination: %+v", d)
		}
		out, _ := json.Marshal(v)
		assertJSONEqual(t, data, out)
	})

	t.Run("heartbeat-request.json", func(t *testing.T) {
		var v HeartbeatRequest
		data := readFixture(t, "heartbeat-request.json")
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if v.InstanceID != "worker-a" || len(v.Items) != 1 {
			t.Fatalf("unexpected heartbeat: %+v", v)
		}
		if v.Items[0] != (HeartbeatItem{TaskID: "task-1", Generation: 1, LeaseID: "lease-1", Progress: "upstream"}) {
			t.Errorf("item = %+v", v.Items[0])
		}
		out, _ := json.Marshal(v)
		assertJSONEqual(t, data, out)
	})

	t.Run("heartbeat-response.json", func(t *testing.T) {
		var v HeartbeatResponse
		data := readFixture(t, "heartbeat-response.json")
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if len(v.Results) != 1 {
			t.Fatalf("results = %d", len(v.Results))
		}
		r := v.Results[0]
		if r.TaskID != "task-1" || !r.OK || r.Cancelled || r.Code != "" || r.LeaseExpiresAt == nil ||
			!r.LeaseExpiresAt.Equal(mustTime(t, "2026-12-25T10:00:40Z")) {
			t.Errorf("result = %+v", r)
		}
		out, _ := json.Marshal(v)
		assertJSONEqual(t, data, out)
	})

	t.Run("heartbeat-cancelled-response.json", func(t *testing.T) {
		var v HeartbeatResponse
		data := readFixture(t, "heartbeat-cancelled-response.json")
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if len(v.Results) != 1 || !v.Results[0].OK || !v.Results[0].Cancelled {
			t.Errorf("unexpected response: %+v", v)
		}
		out, _ := json.Marshal(v)
		assertJSONEqual(t, data, out)
	})

	t.Run("operation-claim-request.json", func(t *testing.T) {
		var v OperationClaimRequest
		data := readFixture(t, "operation-claim-request.json")
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if v.InstanceID != "worker-a" || v.RequestID != "op-claim-1" || v.WaitMs != 5000 {
			t.Errorf("unexpected operation claim: %+v", v)
		}
		out, _ := json.Marshal(v)
		assertJSONEqual(t, data, out)
	})

	t.Run("operation-claim-response.json", func(t *testing.T) {
		var v OperationClaimResponse
		data := readFixture(t, "operation-claim-response.json")
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if v.Operation == nil {
			t.Fatal("operation is nil")
		}
		op := v.Operation
		if op.OperationID != "op-1" || op.Kind != "sync" || op.SourceID != "s1" || op.Destination != "cinema-http" ||
			op.SourceRevision != 3 || op.RequestSeq != 2 {
			t.Errorf("unexpected operation: %+v", op)
		}
		if op.Source.Kind != "openapi" || op.Source.Namespace != "cinema" || op.Source.Name != "Cinema" ||
			op.Source.FetchURL != "https://docs.example.test/openapi.json" || op.Source.BaseURL != "https://api.example.test" {
			t.Errorf("source = %+v", op.Source)
		}
		if op.Credentials == nil || len(op.Credentials) != 0 {
			t.Errorf("credentials = %#v", op.Credentials)
		}
		out, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		assertJSONEqual(t, data, out)
	})

	t.Run("operation-claim-response-null.json", func(t *testing.T) {
		var v OperationClaimResponse
		if err := json.Unmarshal([]byte(`{"operation": null}`), &v); err != nil {
			t.Fatal(err)
		}
		if v.Operation != nil {
			t.Errorf("operation should be nil, got %+v", v.Operation)
		}
	})

	t.Run("operation-result.json", func(t *testing.T) {
		var v OperationResult
		data := readFixture(t, "operation-result.json")
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if v.InstanceID != "worker-a" || v.Status != "succeeded" || v.Error != "" || v.Catalog == nil || len(v.Catalog.Tools) != 1 {
			t.Fatalf("unexpected result: %+v", v)
		}
		tool := v.Catalog.Tools[0]
		if tool.Name != "cinema_getUser" || tool.UpstreamName != "getUser" || tool.Description != "Get one user" ||
			tool.Method != "GET" || tool.Path != "/users/{id}" || tool.BaseURL != "https://api.example.test" || tool.OperationID != "getUser" {
			t.Errorf("tool = %+v", tool)
		}
		if !jsonEqual(t, []byte(`{"type":"object"}`), tool.InputSchema) {
			t.Errorf("inputSchema = %s", tool.InputSchema)
		}
		if tool.Tags == nil || len(tool.Tags) != 0 {
			t.Errorf("tags = %#v", tool.Tags)
		}
		// ToolMapping.Tags is tagged omitempty in the authoritative Go API, so an
		// empty non-nil slice from the fixture is not emitted on marshal. Every
		// other field must round-trip exactly.
		out, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		var gotObj, wantObj map[string]any
		_ = json.Unmarshal(out, &gotObj)
		_ = json.Unmarshal(data, &wantObj)
		gotTool := gotObj["catalog"].(map[string]any)["tools"].([]any)[0].(map[string]any)
		wantTool := wantObj["catalog"].(map[string]any)["tools"].([]any)[0].(map[string]any)
		if _, present := gotTool["tags"]; present {
			t.Errorf("empty tags should be omitted by omitempty, got %s", out)
		}
		delete(wantTool, "tags")
		if !reflect.DeepEqual(gotObj, wantObj) {
			t.Errorf("marshaled operation result mismatch:\ngot: %s", out)
		}
	})

	t.Run("ready-request.json", func(t *testing.T) {
		var v ReadyReport
		data := readFixture(t, "ready-request.json")
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if v.InstanceID != "worker-a" || len(v.Destinations) != 1 || v.Destinations[0] != (ReadyDestination{Destination: "cinema-http", Revision: 7}) {
			t.Errorf("unexpected ready report: %+v", v)
		}
		out, _ := json.Marshal(v)
		assertJSONEqual(t, data, out)
	})

	t.Run("ready-response.json", func(t *testing.T) {
		var v ReadyResponse
		data := readFixture(t, "ready-response.json")
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if !v.Accepted || v.Rejected == nil || len(v.Rejected) != 0 {
			t.Errorf("unexpected ready response: %+v", v)
		}
		out, _ := json.Marshal(v)
		assertJSONEqual(t, data, out)
	})

	t.Run("start-request.json", func(t *testing.T) {
		var v StartRequest
		data := readFixture(t, "start-request.json")
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if v != (StartRequest{InstanceID: "worker-a", TaskID: "task-1", Generation: 1, LeaseID: "lease-1", RequestID: "start-1"}) {
			t.Errorf("unexpected start request: %+v", v)
		}
		out, _ := json.Marshal(v)
		assertJSONEqual(t, data, out)
	})

	t.Run("start-response.json", func(t *testing.T) {
		var v StartResponse
		data := readFixture(t, "start-response.json")
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if v.TaskID != "task-1" || v.Generation != 1 || v.Cancelled ||
			!v.StartedAt.Equal(mustTime(t, "2026-12-25T10:00:01Z")) ||
			!v.ExecutionDeadlineAt.Equal(mustTime(t, "2026-12-25T10:30:01Z")) {
			t.Errorf("unexpected start response: %+v", v)
		}
		out, _ := json.Marshal(v)
		assertJSONEqual(t, data, out)
	})

	t.Run("takeover-request.json", func(t *testing.T) {
		var v TakeoverRequest
		data := readFixture(t, "takeover-request.json")
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if v.InstanceID != "worker-b" || v.TaskID != "task-1" || v.RequestID != "takeover-1" {
			t.Errorf("unexpected takeover request: %+v", v)
		}
		if v.Evidence != (TakeoverEvidence{Observed: "started_no_result", WorkerID: "worker-a", Generation: 1}) {
			t.Errorf("evidence = %+v", v.Evidence)
		}
		out, _ := json.Marshal(v)
		assertJSONEqual(t, data, out)
	})

	t.Run("takeover-response.json", func(t *testing.T) {
		var v ClaimedTask
		data := readFixture(t, "takeover-response.json")
		if err := json.Unmarshal(data, &v); err != nil {
			t.Fatal(err)
		}
		if v.TaskID != "task-1" || v.Destination != "cinema-http" || v.Generation != 2 || v.LeaseID != "lease-2" || v.DefinitionRevision != 7 {
			t.Errorf("unexpected claimed task: %+v", v)
		}
		if v.StartedAt == nil || !v.StartedAt.Equal(mustTime(t, "2026-12-25T10:00:01Z")) {
			t.Errorf("startedAt = %v", v.StartedAt)
		}
		if !v.LeaseExpiresAt.Equal(mustTime(t, "2026-12-25T10:01:00Z")) ||
			!v.ExecutionDeadlineAt.Equal(mustTime(t, "2026-12-25T10:30:01Z")) {
			t.Errorf("unexpected times: %+v", v)
		}
		if v.Input.Tool.Name != "cinema_getUser" || v.Input.Context.Route != "cinema" || !jsonEqual(t, []byte(`{"id":"42"}`), v.Input.Arguments) {
			t.Errorf("input = %+v", v.Input)
		}
		out, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		assertJSONEqual(t, data, out)
	})
}

func TestErrorFixtures(t *testing.T) {
	cases := []struct {
		file       string
		status     int
		code       string
		message    string
		requestID  string
		retryable  bool
		httpStatus int
	}{
		{"error-cancelled.json", 409, "cancelled", "task was cancelled", "start-3", false, 409},
		{"error-forbidden.json", 403, "forbidden", "destination is not authorized", "req-2", false, 403},
		{"error-lease-expired.json", 409, "lease_expired", "lease has expired", "start-2", false, 409},
		{"error-request-conflict.json", 409, "request_conflict", "request id was used with different content", "claim-1", false, 409},
		{"error-stale-generation.json", 409, "stale_generation", "generation is stale", "complete-2", false, 409},
		{"error-unauthorized.json", 401, "unauthorized", "worker token required", "req-1", false, 401},
	}
	for _, tc := range cases {
		t.Run(tc.file, func(t *testing.T) {
			data := readFixture(t, tc.file)
			err := parseError(tc.status, data, "")
			if err.Status != tc.status || err.Code != tc.code || err.Message != tc.message || err.RequestID != tc.requestID {
				t.Errorf("parsed error = %+v", err)
			}
			if !IsCode(err, tc.code) {
				t.Errorf("IsCode(%q) = false", tc.code)
			}
			if IsCode(err, "other") {
				t.Errorf("IsCode(other) = true")
			}
			if Retryable(err) != tc.retryable {
				t.Errorf("Retryable = %v, want %v", Retryable(err), tc.retryable)
			}
			if got := err.Error(); got == "" {
				t.Errorf("Error() is empty")
			}
		})
	}
}
