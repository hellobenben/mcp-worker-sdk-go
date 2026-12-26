package mcpworker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type recordedRequest struct {
	method string
	path   string
	query  string
	header http.Header
	body   []byte
}

type stubGateway struct {
	t   *testing.T
	mu  sync.Mutex
	req []recordedRequest
	srv *httptest.Server

	recoveryFn  func(string, []byte) (int, any)
	configFn    func(since int64) (int, any)
	readyFn     func(ReadyReport) (int, any)
	claimFn     func(ClaimRequest) (int, any)
	startFn     func(StartRequest) (int, any)
	heartbeatFn func(HeartbeatRequest) (int, any)
	completeFn  func(CompleteRequest) (int, any)
	opClaimFn   func(OperationClaimRequest) (int, any)
	opResultFn  func(string, OperationResult) (int, any)
}

func newStubGateway(t *testing.T) *stubGateway {
	g := &stubGateway{t: t}
	g.srv = httptest.NewServer(http.HandlerFunc(g.serveHTTP))
	t.Cleanup(g.srv.Close)
	return g
}

func (g *stubGateway) client(t *testing.T) *Client {
	t.Helper()
	c, err := NewClient(Config{BaseURL: g.srv.URL, Token: "test-worker-token", InstanceID: "worker-a", RequestTimeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return c
}

func (g *stubGateway) setConfig(fn func(since int64) (int, any)) {
	g.mu.Lock()
	g.configFn = fn
	g.mu.Unlock()
}
func (g *stubGateway) setReady(fn func(ReadyReport) (int, any)) {
	g.mu.Lock()
	g.readyFn = fn
	g.mu.Unlock()
}
func (g *stubGateway) setClaim(fn func(ClaimRequest) (int, any)) {
	g.mu.Lock()
	g.claimFn = fn
	g.mu.Unlock()
}
func (g *stubGateway) setStart(fn func(StartRequest) (int, any)) {
	g.mu.Lock()
	g.startFn = fn
	g.mu.Unlock()
}
func (g *stubGateway) setHeartbeat(fn func(HeartbeatRequest) (int, any)) {
	g.mu.Lock()
	g.heartbeatFn = fn
	g.mu.Unlock()
}
func (g *stubGateway) setComplete(fn func(CompleteRequest) (int, any)) {
	g.mu.Lock()
	g.completeFn = fn
	g.mu.Unlock()
}
func (g *stubGateway) setOpClaim(fn func(OperationClaimRequest) (int, any)) {
	g.mu.Lock()
	g.opClaimFn = fn
	g.mu.Unlock()
}
func (g *stubGateway) setOpResult(fn func(string, OperationResult) (int, any)) {
	g.mu.Lock()
	g.opResultFn = fn
	g.mu.Unlock()
}

func (g *stubGateway) recorded() []recordedRequest {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]recordedRequest, len(g.req))
	copy(out, g.req)
	return out
}

func (g *stubGateway) requestsFor(suffix string) []recordedRequest {
	var out []recordedRequest
	for _, r := range g.recorded() {
		if r.path == workerPrefixPath+suffix {
			out = append(out, r)
		}
	}
	return out
}

func apiErrorBody(code, message, requestID string) any {
	return map[string]any{"error": map[string]string{"code": code, "message": message, "requestId": requestID}}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if v != nil {
		_ = json.NewEncoder(w).Encode(v)
	}
}

const workerPrefixPath = "/internal/v1/worker"

func (g *stubGateway) serveHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	g.mu.Lock()
	g.req = append(g.req, recordedRequest{method: r.Method, path: r.URL.Path, query: r.URL.RawQuery, header: r.Header.Clone(), body: body})
	configFn, readyFn, claimFn, startFn := g.configFn, g.readyFn, g.claimFn, g.startFn
	heartbeatFn, completeFn, opClaimFn, opResultFn := g.heartbeatFn, g.completeFn, g.opClaimFn, g.opResultFn
	g.mu.Unlock()

	path := strings.TrimPrefix(r.URL.Path, workerPrefixPath)
	switch {
	case (path == "/takeover" || path == "/recoverable") && g.recoveryFn != nil:
		status, v := g.recoveryFn(path, body)
		writeJSON(w, status, v)
	case r.Method == http.MethodGet && path == "/config":
		var since int64
		if s := r.URL.Query().Get("since"); s != "" {
			if err := json.Unmarshal([]byte(s), &since); err != nil {
				writeJSON(w, 400, apiErrorBody("invalid_request", "bad since", ""))
				return
			}
		}
		if configFn != nil {
			status, v := configFn(since)
			writeJSON(w, status, v)
			return
		}
		writeJSON(w, 200, ConfigSnapshot{Revision: 0, Destinations: []DestinationConfig{}})
	case r.Method == http.MethodPost && path == "/ready":
		var req ReadyReport
		_ = json.Unmarshal(body, &req)
		if readyFn != nil {
			status, v := readyFn(req)
			writeJSON(w, status, v)
			return
		}
		writeJSON(w, 200, ReadyResponse{Accepted: true, Rejected: []string{}})
	case r.Method == http.MethodPost && path == "/claim":
		var req ClaimRequest
		_ = json.Unmarshal(body, &req)
		if claimFn != nil {
			status, v := claimFn(req)
			writeJSON(w, status, v)
			return
		}
		writeJSON(w, 200, ClaimResponse{Items: []ClaimedTask{}})
	case r.Method == http.MethodPost && path == "/start":
		var req StartRequest
		_ = json.Unmarshal(body, &req)
		if startFn != nil {
			status, v := startFn(req)
			writeJSON(w, status, v)
			return
		}
		now := time.Now()
		writeJSON(w, 200, StartResponse{TaskID: req.TaskID, Generation: req.Generation, StartedAt: now, ExecutionDeadlineAt: now.Add(time.Hour)})
	case r.Method == http.MethodPost && path == "/heartbeat":
		var req HeartbeatRequest
		_ = json.Unmarshal(body, &req)
		if heartbeatFn != nil {
			status, v := heartbeatFn(req)
			writeJSON(w, status, v)
			return
		}
		exp := time.Now().Add(30 * time.Second)
		results := make([]HeartbeatResult, 0, len(req.Items))
		for _, it := range req.Items {
			results = append(results, HeartbeatResult{TaskID: it.TaskID, OK: true, LeaseExpiresAt: &exp})
		}
		writeJSON(w, 200, HeartbeatResponse{Results: results})
	case r.Method == http.MethodPost && path == "/complete":
		var req CompleteRequest
		_ = json.Unmarshal(body, &req)
		if completeFn != nil {
			status, v := completeFn(req)
			writeJSON(w, status, v)
			return
		}
		writeJSON(w, 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: true})
	case r.Method == http.MethodPost && path == "/operations/claim":
		var req OperationClaimRequest
		_ = json.Unmarshal(body, &req)
		if opClaimFn != nil {
			status, v := opClaimFn(req)
			writeJSON(w, status, v)
			return
		}
		writeJSON(w, 200, OperationClaimResponse{Operation: nil})
	case r.Method == http.MethodPost && strings.HasPrefix(path, "/operations/") && strings.HasSuffix(path, "/result"):
		opID := strings.TrimSuffix(strings.TrimPrefix(path, "/operations/"), "/result")
		var res OperationResult
		_ = json.Unmarshal(body, &res)
		if opResultFn != nil {
			status, v := opResultFn(opID, res)
			writeJSON(w, status, v)
			return
		}
		writeJSON(w, 200, OperationResultResponse{OperationID: opID, Status: res.Status})
	default:
		writeJSON(w, 404, apiErrorBody("not_found", "no such route", ""))
	}
}

func fullConfig(revision int64, dests ...DestinationConfig) ConfigSnapshot {
	return ConfigSnapshot{Revision: revision, Destinations: dests}
}

func destConfig(name string, revision int64) DestinationConfig {
	return DestinationConfig{
		Destination: name,
		Revision:    revision,
		Enabled:     true,
		Protocol:    "http",
		SourceID:    "s-" + name,
		Source: SourceConfig{
			Kind: "openapi", Namespace: name, Name: name,
			FetchURL: "https://docs.example.test/openapi.json",
			BaseURL:  "https://api.example.test",
		},
		Tools: []ToolMapping{{
			Name: "tool_" + name, UpstreamName: "up", Description: "desc",
			InputSchema: json.RawMessage(`{"type":"object"}`), Method: "GET", Path: "/x", BaseURL: "https://api.example.test", OperationID: "op",
		}},
		Credentials: []CredentialDelivery{{
			ID: "c1", Kind: "bearer", Name: "api-key", InjectAt: "header", InjectKey: "Authorization",
			ValueFrom: "secret", Value: "super-secret-credential-value",
		}},
		Limits: Limits{MaxBodyBytes: 1048576, RequestTimeoutMs: 30000},
	}
}

func makeTask(id, destination string, revision int64) ClaimedTask {
	now := time.Now()
	return ClaimedTask{
		TaskID:              id,
		Destination:         destination,
		Generation:          1,
		LeaseID:             "lease-" + id,
		LeaseExpiresAt:      now.Add(30 * time.Second),
		DefinitionRevision:  revision,
		QueueExpiresAt:      now.Add(time.Minute),
		ExecutionDeadlineAt: now.Add(time.Hour),
		Input: TaskInput{
			Arguments: json.RawMessage(`{"id":"42"}`),
			Context:   TaskContext{Route: "cinema", GrantID: "g1", Headers: map[string]string{"X-User-Id": "u1"}},
			Tool:      ToolInput{Name: "tool_" + destination, UpstreamName: "up", Method: "GET", Path: "/x", BaseURL: "https://api.example.test", OperationID: "op"},
		},
	}
}

type testHandler struct {
	mu         sync.Mutex
	applyCalls []ConfigSnapshot
	applyFn    func(ctx context.Context, snap ConfigSnapshot) ([]ReadyDestination, error)
	handleFn   func(ctx context.Context, job Job) Outcome
	discoverFn func(ctx context.Context, op Operation) OperationResult
	handled    []Job
	discovered []Operation
}

func defaultReady(snap ConfigSnapshot) []ReadyDestination {
	var ready []ReadyDestination
	for _, d := range snap.Destinations {
		if d.Removed || !d.Enabled {
			continue
		}
		ready = append(ready, ReadyDestination{Destination: d.Destination, Revision: d.Revision})
	}
	return ready
}

func (h *testHandler) ApplyConfig(ctx context.Context, snap ConfigSnapshot) ([]ReadyDestination, error) {
	h.mu.Lock()
	h.applyCalls = append(h.applyCalls, snap)
	fn := h.applyFn
	h.mu.Unlock()
	if fn != nil {
		return fn(ctx, snap)
	}
	return defaultReady(snap), nil
}

func (h *testHandler) Handle(ctx context.Context, job Job) Outcome {
	h.mu.Lock()
	h.handled = append(h.handled, job)
	fn := h.handleFn
	h.mu.Unlock()
	if fn != nil {
		return fn(ctx, job)
	}
	return Outcome{Category: "ok", Output: json.RawMessage(`{"content":[{"type":"text","text":"ok"}],"isError":false}`)}
}

func (h *testHandler) Discover(ctx context.Context, op Operation) OperationResult {
	h.mu.Lock()
	h.discovered = append(h.discovered, op)
	fn := h.discoverFn
	h.mu.Unlock()
	if fn != nil {
		return fn(ctx, op)
	}
	return OperationResult{Status: "succeeded", Catalog: &OperationCatalog{Tools: []ToolMapping{}}}
}

func (h *testHandler) applySnapshots() []ConfigSnapshot {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]ConfigSnapshot(nil), h.applyCalls...)
}

func (h *testHandler) handledJobs() []Job {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]Job(nil), h.handled...)
}

var fixedNow = time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)

func newTestRuntime(t *testing.T, gw *stubGateway, handler Handler, mutate func(*RuntimeConfig)) (*Runtime, *RuntimeConfig) {
	t.Helper()
	cfg := RuntimeConfig{
		Client:             gw.client(t),
		InstanceID:         "worker-a",
		Concurrency:        2,
		PollWait:           20 * time.Millisecond,
		PollBackoff:        2 * time.Millisecond,
		MaxBackoff:         10 * time.Millisecond,
		LeaseRenewEvery:    5 * time.Millisecond,
		ConfigRefreshEvery: 10 * time.Millisecond,
		ShutdownTimeout:    300 * time.Millisecond,
		Now:                func() time.Time { return fixedNow },
		Random:             func() float64 { return 0.5 },
	}
	if mutate != nil {
		mutate(&cfg)
	}
	r, err := NewRuntime(cfg, handler)
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	return r, &cfg
}

type runtimeRun struct {
	cancel   context.CancelFunc
	done     chan error
	finished bool
	err      error
}

func startRun(t *testing.T, r *Runtime) *runtimeRun {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	rr := &runtimeRun{cancel: cancel, done: make(chan error, 1)}
	go func() { rr.done <- r.Run(ctx) }()
	t.Cleanup(func() {
		rr.cancel()
		if !rr.finished {
			select {
			case rr.err = <-rr.done:
				rr.finished = true
			case <-time.After(5 * time.Second):
				t.Errorf("runtime goroutine did not stop during cleanup")
			}
		}
	})
	return rr
}

func (rr *runtimeRun) wait(t *testing.T, timeout time.Duration) error {
	t.Helper()
	if rr.finished {
		return rr.err
	}
	select {
	case rr.err = <-rr.done:
		rr.finished = true
		return rr.err
	case <-time.After(timeout):
		t.Fatalf("runtime did not return within %v", timeout)
		return nil
	}
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", msg)
}

func waitCh(t *testing.T, timeout time.Duration, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatalf("timed out waiting for: %s", msg)
	}
}

type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logBuffer) Logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.buf.WriteString(fmt.Sprintf(format, args...))
	l.buf.WriteString("\n")
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}
