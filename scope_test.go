package mcpworker

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type traceMarker struct{}
type scopedTransport struct {
	t     *testing.T
	calls sync.Map
}

func (s *scopedTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		body, _ := io.ReadAll(req.Body)
		req.Body.Close()
		req.Body = io.NopCloser(bytes.NewReader(body))
		var in struct {
			TaskID string
			Items  []HeartbeatItem
		}
		_ = json.Unmarshal(body, &in)
		if len(in.Items) == 1 {
			in.TaskID = in.Items[0].TaskID
		}
		got, _ := req.Context().Value(traceMarker{}).(string)
		if in.TaskID != "" && got != in.TaskID {
			s.t.Errorf("%s lost item scope", req.URL.Path)
		}
		if len(in.Items) > 1 && got != "batch" {
			s.t.Error("mixed renewal used a task parent")
		}
		if strings.HasSuffix(req.URL.Path, "/result") && got != "operation" {
			s.t.Error("operation scope")
		}
		if strings.HasSuffix(req.URL.Path, "/complete") && req.Context().Err() != nil {
			s.t.Error("handler cancellation leaked into completion")
		}
		if in.TaskID != "" || len(in.Items) > 0 {
			s.calls.Store(got+req.URL.Path, true)
		}
	}
	return http.DefaultTransport.RoundTrip(req)
}

func TestHostScopes(t *testing.T) {
	gw := newStubGateway(t)
	transport := &scopedTransport{t: t}
	var finished atomic.Int32
	var renew atomic.Bool
	gw.setHeartbeat(func(q HeartbeatRequest) (int, any) {
		if len(q.Items) == 2 {
			renew.Store(true)
		}
		exp := time.Now().Add(time.Minute)
		var resp HeartbeatResponse
		for _, item := range q.Items {
			resp.Results = append(resp.Results, HeartbeatResult{TaskID: item.TaskID, OK: true, LeaseExpiresAt: &exp})
		}
		return 200, resp
	})
	observe := func(ctx context.Context, work Work) (context.Context, func(string)) {
		id := work.ID
		if work.Kind == "operation" {
			id = "operation"
			if work.Source != nil {
				t.Error("inherited operation")
			}
		} else if work.Source == nil || work.Source.Tracestate != "origin="+id {
			t.Error("wrong source")
		}
		bound, cancel := context.WithCancel(context.WithValue(ctx, traceMarker{}, id))
		cancel()
		return bound, func(status string) { finished.Add(1) }
	}
	h := &testHandler{handleFn: func(ctx context.Context, j Job) Outcome {
		if ctx.Err() != nil || ctx.Value(traceMarker{}) != j.TaskID {
			t.Error("handler lost context")
		}
		waitFor(t, 2*time.Second, renew.Load, "mixed renewal")
		return Outcome{Category: categoryOK}
	}, discoverFn: func(ctx context.Context, _ Operation) OperationResult {
		if ctx.Value(traceMarker{}) != "operation" {
			t.Error("discovery scope")
		}
		return OperationResult{Status: "succeeded"}
	}}
	r, _ := newTestRuntime(t, gw, h, func(c *RuntimeConfig) {
		c.Observe = observe
		c.Client.httpClient = &http.Client{Transport: transport}
		c.Renewal = func(ctx context.Context, items []context.Context) (context.Context, func()) {
			if len(items) != 2 || items[0].Value(traceMarker{}) == items[1].Value(traceMarker{}) {
				t.Error("mixed renewal")
			}
			return context.WithValue(ctx, traceMarker{}, "batch"), func() {}
		}
	})
	r.lifeCtx = t.Context()
	r.tasksWG.Add(2)
	for _, id := range []string{"a", "b"} {
		task := makeTask(id, "destination", 7)
		task.TraceContext = &TraceContext{Traceparent: "00-" + strings.Repeat("1", 32) + "-" + strings.Repeat("2", 16) + "-01", Tracestate: "origin=" + id}
		go r.runTask(task, false)
	}
	waitFor(t, time.Second, func() bool { r.mu.Lock(); defer r.mu.Unlock(); return len(r.active) == 2 }, "two active tasks")
	r.heartbeatOnce(t.Context())
	r.tasksWG.Wait()
	r.opsWG.Add(1)
	r.runOperation(Operation{OperationID: "example"})
	if finished.Load() != 3 {
		t.Fatal("terminal events", finished.Load())
	}
	for _, id := range []string{"a", "b"} {
		for _, method := range []string{"/start", "/complete"} {
			if _, ok := transport.calls.Load(id + workerAPIPrefix + method); !ok {
				t.Error("missing task RPC", method)
			}
		}
	}
}
