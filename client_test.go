package mcpworker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type clientCapture struct {
	method string
	path   string
	query  string
	header http.Header
	body   []byte
}

func newClientServer(t *testing.T, respond func(w http.ResponseWriter, r *http.Request, body []byte)) (*Client, *[]clientCapture, *httptest.Server) {
	t.Helper()
	var captures []clientCapture
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		captures = append(captures, clientCapture{
			method: r.Method, path: r.URL.EscapedPath(), query: r.URL.RawQuery, header: r.Header.Clone(), body: body,
		})
		respond(w, r, body)
	}))
	t.Cleanup(srv.Close)
	c, err := NewClient(Config{BaseURL: srv.URL, Token: "test-worker-token", InstanceID: "worker-a"})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return c, &captures, srv
}

func respondFixture(t *testing.T, name string, status int) func(http.ResponseWriter, *http.Request, []byte) {
	t.Helper()
	data := readFixture(t, name)
	return func(w http.ResponseWriter, _ *http.Request, _ []byte) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write(data)
	}
}

func assertCaptureHeaders(t *testing.T, cap clientCapture, wantRequestID string) {
	t.Helper()
	if got := cap.header.Get("Authorization"); got != "Bearer test-worker-token" {
		t.Errorf("Authorization = %q", got)
	}
	gotReqID := cap.header.Get("X-Request-ID")
	if gotReqID == "" {
		t.Errorf("X-Request-ID missing")
	}
	if wantRequestID != "" && gotReqID != wantRequestID {
		t.Errorf("X-Request-ID = %q, want %q", gotReqID, wantRequestID)
	}
	if got := cap.header.Get("Accept"); got != "application/json" {
		t.Errorf("Accept = %q", got)
	}
	if got := cap.header.Get("User-Agent"); got != "mcp-worker-sdk-go/v1" {
		t.Errorf("User-Agent = %q", got)
	}
}

func TestClientOperationsMatchFixtures(t *testing.T) {
	prefix := "/internal/v1/worker"

	t.Run("FetchConfig full", func(t *testing.T) {
		c, captures, _ := newClientServer(t, respondFixture(t, "config-full.json", 200))
		snap, err := c.FetchConfig(context.Background(), 0)
		if err != nil {
			t.Fatal(err)
		}
		if snap.Revision != 7 || len(snap.Destinations) != 2 {
			t.Errorf("snapshot = %+v", snap)
		}
		cap := (*captures)[0]
		if cap.method != http.MethodGet || cap.path != prefix+"/config" || cap.query != "" {
			t.Errorf("request = %s %s?%s", cap.method, cap.path, cap.query)
		}
		assertCaptureHeaders(t, cap, "")
		if len(cap.body) != 0 {
			t.Errorf("GET body = %s", cap.body)
		}
	})

	t.Run("FetchConfig incremental since", func(t *testing.T) {
		c, captures, _ := newClientServer(t, respondFixture(t, "config-incremental.json", 200))
		snap, err := c.FetchConfig(context.Background(), 7)
		if err != nil {
			t.Fatal(err)
		}
		if snap.Revision != 8 || len(snap.Destinations) != 1 {
			t.Errorf("snapshot = %+v", snap)
		}
		cap := (*captures)[0]
		if cap.method != http.MethodGet || cap.path != prefix+"/config" || cap.query != "since=7" {
			t.Errorf("request = %s %s?%s", cap.method, cap.path, cap.query)
		}
	})

	t.Run("ReportReady", func(t *testing.T) {
		c, captures, _ := newClientServer(t, respondFixture(t, "ready-response.json", 200))
		var req ReadyReport
		if err := json.Unmarshal(readFixture(t, "ready-request.json"), &req); err != nil {
			t.Fatal(err)
		}
		resp, err := c.ReportReady(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		if !resp.Accepted || len(resp.Rejected) != 0 {
			t.Errorf("response = %+v", resp)
		}
		cap := (*captures)[0]
		if cap.method != http.MethodPost || cap.path != prefix+"/ready" {
			t.Errorf("request = %s %s", cap.method, cap.path)
		}
		if got := cap.header.Get("Content-Type"); got != "application/json" {
			t.Errorf("Content-Type = %q", got)
		}
		assertCaptureHeaders(t, cap, "")
		assertJSONEqual(t, readFixture(t, "ready-request.json"), cap.body)
	})

	t.Run("Claim", func(t *testing.T) {
		c, captures, _ := newClientServer(t, respondFixture(t, "claim-response.json", 200))
		var req ClaimRequest
		if err := json.Unmarshal(readFixture(t, "claim-request.json"), &req); err != nil {
			t.Fatal(err)
		}
		resp, err := c.Claim(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		if len(resp.Items) != 1 || resp.Items[0].TaskID != "task-1" {
			t.Errorf("response = %+v", resp)
		}
		cap := (*captures)[0]
		if cap.method != http.MethodPost || cap.path != prefix+"/claim" {
			t.Errorf("request = %s %s", cap.method, cap.path)
		}
		assertCaptureHeaders(t, cap, "claim-1")
		assertJSONEqual(t, readFixture(t, "claim-request.json"), cap.body)
	})

	t.Run("Start", func(t *testing.T) {
		c, captures, _ := newClientServer(t, respondFixture(t, "start-response.json", 200))
		var req StartRequest
		if err := json.Unmarshal(readFixture(t, "start-request.json"), &req); err != nil {
			t.Fatal(err)
		}
		resp, err := c.Start(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		if resp.TaskID != "task-1" || resp.Generation != 1 || resp.Cancelled {
			t.Errorf("response = %+v", resp)
		}
		cap := (*captures)[0]
		if cap.method != http.MethodPost || cap.path != prefix+"/start" {
			t.Errorf("request = %s %s", cap.method, cap.path)
		}
		assertCaptureHeaders(t, cap, "start-1")
		assertJSONEqual(t, readFixture(t, "start-request.json"), cap.body)
	})

	t.Run("Heartbeat", func(t *testing.T) {
		c, captures, _ := newClientServer(t, respondFixture(t, "heartbeat-response.json", 200))
		var req HeartbeatRequest
		if err := json.Unmarshal(readFixture(t, "heartbeat-request.json"), &req); err != nil {
			t.Fatal(err)
		}
		resp, err := c.Heartbeat(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		if len(resp.Results) != 1 || !resp.Results[0].OK || resp.Results[0].LeaseExpiresAt == nil {
			t.Errorf("response = %+v", resp)
		}
		cap := (*captures)[0]
		if cap.method != http.MethodPost || cap.path != prefix+"/heartbeat" {
			t.Errorf("request = %s %s", cap.method, cap.path)
		}
		assertCaptureHeaders(t, cap, "")
		assertJSONEqual(t, readFixture(t, "heartbeat-request.json"), cap.body)
	})

	t.Run("Heartbeat cancelled", func(t *testing.T) {
		c, _, _ := newClientServer(t, respondFixture(t, "heartbeat-cancelled-response.json", 200))
		var req HeartbeatRequest
		if err := json.Unmarshal(readFixture(t, "heartbeat-request.json"), &req); err != nil {
			t.Fatal(err)
		}
		resp, err := c.Heartbeat(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		if len(resp.Results) != 1 || !resp.Results[0].Cancelled {
			t.Errorf("response = %+v", resp)
		}
	})

	t.Run("Takeover", func(t *testing.T) {
		c, captures, _ := newClientServer(t, respondFixture(t, "takeover-response.json", 200))
		var req TakeoverRequest
		if err := json.Unmarshal(readFixture(t, "takeover-request.json"), &req); err != nil {
			t.Fatal(err)
		}
		task, err := c.Takeover(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		if task.TaskID != "task-1" || task.Generation != 2 || task.LeaseID != "lease-2" || task.StartedAt == nil {
			t.Errorf("task = %+v", task)
		}
		cap := (*captures)[0]
		if cap.method != http.MethodPost || cap.path != prefix+"/takeover" {
			t.Errorf("request = %s %s", cap.method, cap.path)
		}
		assertCaptureHeaders(t, cap, "takeover-1")
		assertJSONEqual(t, readFixture(t, "takeover-request.json"), cap.body)
	})

	t.Run("Complete", func(t *testing.T) {
		c, captures, _ := newClientServer(t, respondFixture(t, "complete-response.json", 200))
		var req CompleteRequest
		if err := json.Unmarshal(readFixture(t, "complete-request.json"), &req); err != nil {
			t.Fatal(err)
		}
		resp, err := c.Complete(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		if resp.TaskID != "task-1" || !resp.Confirmed || !resp.Released {
			t.Errorf("response = %+v", resp)
		}
		cap := (*captures)[0]
		if cap.method != http.MethodPost || cap.path != prefix+"/complete" {
			t.Errorf("request = %s %s", cap.method, cap.path)
		}
		assertCaptureHeaders(t, cap, "complete-1")
		assertJSONEqual(t, readFixture(t, "complete-request.json"), cap.body)
	})

	t.Run("ClaimOperation", func(t *testing.T) {
		c, captures, _ := newClientServer(t, respondFixture(t, "operation-claim-response.json", 200))
		var req OperationClaimRequest
		if err := json.Unmarshal(readFixture(t, "operation-claim-request.json"), &req); err != nil {
			t.Fatal(err)
		}
		resp, err := c.ClaimOperation(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		if resp.Operation == nil || resp.Operation.OperationID != "op-1" || resp.Operation.Kind != "sync" {
			t.Errorf("response = %+v", resp)
		}
		cap := (*captures)[0]
		if cap.method != http.MethodPost || cap.path != prefix+"/operations/claim" {
			t.Errorf("request = %s %s", cap.method, cap.path)
		}
		assertCaptureHeaders(t, cap, "op-claim-1")
		assertJSONEqual(t, readFixture(t, "operation-claim-request.json"), cap.body)
	})

	t.Run("ClaimOperation null", func(t *testing.T) {
		c, _, _ := newClientServer(t, func(w http.ResponseWriter, _ *http.Request, _ []byte) {
			_, _ = w.Write([]byte(`{"operation":null}`))
		})
		resp, err := c.ClaimOperation(context.Background(), OperationClaimRequest{InstanceID: "worker-a", RequestID: "op-2", WaitMs: 10})
		if err != nil {
			t.Fatal(err)
		}
		if resp.Operation != nil {
			t.Errorf("operation = %+v", resp.Operation)
		}
	})

	t.Run("CompleteOperation", func(t *testing.T) {
		c, captures, _ := newClientServer(t, func(w http.ResponseWriter, _ *http.Request, _ []byte) {
			_, _ = w.Write([]byte(`{"operationId":"op/1 x","status":"succeeded","diff":{"added":1,"updated":2,"removed":0,"syncedAt":"2026-12-25T10:00:01Z"}}`))
		})
		var result OperationResult
		if err := json.Unmarshal(readFixture(t, "operation-result.json"), &result); err != nil {
			t.Fatal(err)
		}
		resp, err := c.CompleteOperation(context.Background(), "op/1 x", result)
		if err != nil {
			t.Fatal(err)
		}
		if resp.OperationID != "op/1 x" || resp.Status != "succeeded" || resp.Diff.Added != 1 || resp.Diff.Updated != 2 || resp.Diff.SyncedAt == nil {
			t.Errorf("response = %+v", resp)
		}
		cap := (*captures)[0]
		if cap.method != http.MethodPost || cap.path != prefix+"/operations/op%2F1%20x/result" {
			t.Errorf("request = %s %s", cap.method, cap.path)
		}
		assertCaptureHeaders(t, cap, "")
		// operation-result.json carries "tags": [] while ToolMapping.Tags is
		// tagged omitempty, so the empty slice is omitted on the wire.
		var wantObj, gotObj map[string]any
		if err := json.Unmarshal(readFixture(t, "operation-result.json"), &wantObj); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(cap.body, &gotObj); err != nil {
			t.Fatalf("body not JSON: %v", err)
		}
		wantTool := wantObj["catalog"].(map[string]any)["tools"].([]any)[0].(map[string]any)
		gotTool := gotObj["catalog"].(map[string]any)["tools"].([]any)[0].(map[string]any)
		if _, present := gotTool["tags"]; present {
			t.Errorf("empty tags should be omitted: %s", cap.body)
		}
		delete(wantTool, "tags")
		if !reflect.DeepEqual(wantObj, gotObj) {
			t.Errorf("CompleteOperation body mismatch:\nwant: %s\ngot:  %s", readFixture(t, "operation-result.json"), cap.body)
		}
	})
}

func TestClientErrors(t *testing.T) {
	t.Run("protocol error parsed from fixture", func(t *testing.T) {
		c, _, _ := newClientServer(t, respondFixture(t, "error-stale-generation.json", 409))
		_, err := c.Complete(context.Background(), CompleteRequest{InstanceID: "worker-a", TaskID: "t", Generation: 1, LeaseID: "l", RequestID: "complete-2", Category: "ok"})
		var apiErr *Error
		if !errors.As(err, &apiErr) {
			t.Fatalf("err = %v (%T), want *Error", err, err)
		}
		if apiErr.Status != 409 || apiErr.Code != "stale_generation" || apiErr.Message != "generation is stale" || apiErr.RequestID != "complete-2" {
			t.Errorf("error = %+v", apiErr)
		}
		if Retryable(err) {
			t.Error("409 should not be retryable")
		}
		if !IsCode(err, "stale_generation") {
			t.Error("IsCode stale_generation = false")
		}
	})

	t.Run("retryable statuses", func(t *testing.T) {
		for _, tc := range []struct {
			status int
			body   string
		}{
			{429, `{"error":{"code":"backoff","message":"retry later","requestId":"r1"}}`},
			{500, `{"error":{"code":"internal","message":"internal error","requestId":"r2"}}`},
			{503, `<html>upstream unavailable</html>`},
		} {
			c, _, _ := newClientServer(t, func(w http.ResponseWriter, _ *http.Request, _ []byte) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			})
			_, err := c.FetchConfig(context.Background(), 0)
			var apiErr *Error
			if !errors.As(err, &apiErr) {
				t.Fatalf("status %d: err = %v", tc.status, err)
			}
			if apiErr.Status != tc.status {
				t.Errorf("status = %d, want %d", apiErr.Status, tc.status)
			}
			if !Retryable(err) {
				t.Errorf("status %d should be retryable", tc.status)
			}
			if strings.Contains(apiErr.Message, "<html>") {
				t.Errorf("error message leaked response body: %q", apiErr.Message)
			}
		}
	})

	t.Run("invalid response body", func(t *testing.T) {
		c, _, _ := newClientServer(t, func(w http.ResponseWriter, _ *http.Request, _ []byte) {
			_, _ = w.Write([]byte(`{"revision": "not-a-number", "secret":"do-not-leak"}`))
		})
		_, err := c.FetchConfig(context.Background(), 0)
		var apiErr *Error
		if !errors.As(err, &apiErr) {
			t.Fatalf("err = %v, want *Error", err)
		}
		if apiErr.Code != "invalid_response" || apiErr.Status != 200 {
			t.Errorf("error = %+v", apiErr)
		}
		if strings.Contains(apiErr.Error(), "do-not-leak") {
			t.Errorf("error leaked response body: %q", apiErr.Error())
		}
		if Retryable(err) {
			t.Error("invalid response should not be retryable")
		}
	})

	t.Run("transport error", func(t *testing.T) {
		srv := httptest.NewServer(http.NotFoundHandler())
		url := srv.URL
		srv.Close()
		c, err := NewClient(Config{BaseURL: url, Token: "tok", InstanceID: "worker-a"})
		if err != nil {
			t.Fatal(err)
		}
		_, err = c.FetchConfig(context.Background(), 0)
		var apiErr *Error
		if !errors.As(err, &apiErr) {
			t.Fatalf("err = %v, want *Error", err)
		}
		if apiErr.Status != 0 || !Retryable(err) {
			t.Errorf("transport error = %+v, retryable=%v", apiErr, Retryable(err))
		}
		if strings.Contains(apiErr.Error(), "tok") {
			t.Errorf("transport error leaked token: %q", apiErr.Error())
		}
	})

	t.Run("request timeout", func(t *testing.T) {
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}))
		defer srv.Close()
		defer close(release)
		c, err := NewClient(Config{BaseURL: srv.URL, Token: "tok", InstanceID: "worker-a", RequestTimeout: 50 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		_, err = c.FetchConfig(context.Background(), 0)
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Errorf("timeout took too long: %v", elapsed)
		}
		var apiErr *Error
		if !errors.As(err, &apiErr) || apiErr.Status != 0 || !Retryable(err) {
			t.Fatalf("err = %v, want retryable transport *Error", err)
		}
	})
}

func TestClientContextCancellation(t *testing.T) {
	t.Run("caller cancels in-flight request", func(t *testing.T) {
		started := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Read the body so the server's background read notices the client
			// disconnecting when the request context is cancelled.
			_, _ = io.ReadAll(r.Body)
			close(started)
			<-r.Context().Done()
		}))
		defer srv.Close()
		c, err := NewClient(Config{BaseURL: srv.URL, Token: "tok", InstanceID: "worker-a"})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			<-started
			cancel()
		}()
		_, err = c.Claim(ctx, ClaimRequest{InstanceID: "worker-a", RequestID: "claim-1", FreeSlots: 1, WaitMs: 20000})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	})

	t.Run("already cancelled context sends no request", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
		}))
		defer srv.Close()
		c, err := NewClient(Config{BaseURL: srv.URL, Token: "tok", InstanceID: "worker-a"})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := c.Heartbeat(ctx, HeartbeatRequest{InstanceID: "worker-a"}); !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if hits.Load() != 0 {
			t.Errorf("server received %d requests for cancelled context", hits.Load())
		}
	})
}

func TestClientLongPollTimeoutIncludesWait(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/v1/worker/claim" {
			time.Sleep(200 * time.Millisecond)
			_, _ = w.Write([]byte(`{"items":[]}`))
			return
		}
		time.Sleep(200 * time.Millisecond)
		_, _ = w.Write([]byte(`{"operation":null}`))
	}))
	defer srv.Close()
	// RequestTimeout (50ms) is smaller than the long-poll wait (500ms); the
	// wait must not be cut off by the base request timeout.
	c, err := NewClient(Config{BaseURL: srv.URL, Token: "tok", InstanceID: "worker-a", RequestTimeout: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Claim(context.Background(), ClaimRequest{InstanceID: "worker-a", RequestID: "claim-1", FreeSlots: 1, WaitMs: 500}); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if _, err := c.ClaimOperation(context.Background(), OperationClaimRequest{InstanceID: "worker-a", RequestID: "op-1", WaitMs: 500}); err != nil {
		t.Fatalf("ClaimOperation: %v", err)
	}
}

func TestClientDoesNotFollowRedirects(t *testing.T) {
	var redirected atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/v1/worker/config" {
			http.Redirect(w, r, "/elsewhere", http.StatusFound)
			return
		}
		redirected.Add(1)
		_, _ = w.Write([]byte(`{"revision": 1, "fullRequired": false, "destinations": []}`))
	}))
	defer srv.Close()

	for _, tc := range []struct {
		name string
		cfg  func() *http.Client
	}{
		{"default client", func() *http.Client { return nil }},
		{"injected client without CheckRedirect", func() *http.Client { return &http.Client{Timeout: 5 * time.Second} }},
		{"injected client that would follow redirects", func() *http.Client {
			return &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return nil }}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			redirected.Store(0)
			c, err := NewClient(Config{BaseURL: srv.URL, Token: "tok", InstanceID: "worker-a", HTTPClient: tc.cfg()})
			if err != nil {
				t.Fatal(err)
			}
			_, err = c.FetchConfig(context.Background(), 0)
			var apiErr *Error
			if !errors.As(err, &apiErr) {
				t.Fatalf("err = %v, want *Error for redirect response", err)
			}
			if apiErr.Status != http.StatusFound {
				t.Errorf("status = %d, want 302", apiErr.Status)
			}
			if Retryable(err) {
				t.Error("redirect response should not be retryable")
			}
			if redirected.Load() != 0 {
				t.Errorf("client followed redirect (%d hits on target)", redirected.Load())
			}
		})
	}
}

func TestClientResponseSizeCap(t *testing.T) {
	t.Run("oversized response rejected", func(t *testing.T) {
		big := strings.Repeat("a", 9<<20)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"revision": 1, "fullRequired": false, "destinations": [], "pad":"` + big + `"}`))
		}))
		defer srv.Close()
		c, err := NewClient(Config{BaseURL: srv.URL, Token: "tok", InstanceID: "worker-a"})
		if err != nil {
			t.Fatal(err)
		}
		_, err = c.FetchConfig(context.Background(), 0)
		var apiErr *Error
		if !errors.As(err, &apiErr) {
			t.Fatalf("err = %v, want *Error", err)
		}
		if apiErr.Code != "response_too_large" {
			t.Errorf("code = %q, want response_too_large", apiErr.Code)
		}
		if strings.Contains(apiErr.Error(), "aaaa") {
			t.Error("error leaked response content")
		}
	})

	t.Run("response exactly at cap accepted", func(t *testing.T) {
		base := `{"revision": 1, "fullRequired": false, "destinations": [], "pad":""}`
		padLen := (8 << 20) - len(base)
		body := strings.Replace(base, `""`, `"`+strings.Repeat("a", padLen)+`"`, 1)
		if len(body) != 8<<20 {
			t.Fatalf("body length = %d", len(body))
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(body))
		}))
		defer srv.Close()
		c, err := NewClient(Config{BaseURL: srv.URL, Token: "tok", InstanceID: "worker-a"})
		if err != nil {
			t.Fatal(err)
		}
		snap, err := c.FetchConfig(context.Background(), 0)
		if err != nil {
			t.Fatalf("FetchConfig at cap: %v", err)
		}
		if snap.Revision != 1 {
			t.Errorf("revision = %d", snap.Revision)
		}
	})
}

func TestNewClientValidationAndDefaults(t *testing.T) {
	if _, err := NewClient(Config{Token: "t", InstanceID: "i"}); err == nil {
		t.Error("missing BaseURL should fail")
	}
	if _, err := NewClient(Config{BaseURL: "://bad", Token: "t", InstanceID: "i"}); err == nil {
		t.Error("invalid BaseURL should fail")
	}
	if _, err := NewClient(Config{BaseURL: "ftp://gateway.test", Token: "t", InstanceID: "i"}); err == nil {
		t.Error("non-http BaseURL should fail")
	}
	if _, err := NewClient(Config{BaseURL: "https://gateway.test", InstanceID: "i"}); err == nil {
		t.Error("missing Token should fail")
	}
	if _, err := NewClient(Config{BaseURL: "https://gateway.test", Token: "t"}); err == nil {
		t.Error("missing InstanceID should fail")
	}

	c, err := NewClient(Config{BaseURL: "https://gateway.test/", Token: "t", InstanceID: "i", UserAgent: "custom-agent/2"})
	if err != nil {
		t.Fatal(err)
	}
	if c.userAgent != "custom-agent/2" {
		t.Errorf("userAgent = %q", c.userAgent)
	}
	if c.requestTimeout != 15*time.Second {
		t.Errorf("default requestTimeout = %v", c.requestTimeout)
	}

	// A trailing slash on BaseURL must not produce a double slash.
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		_, _ = w.Write([]byte(`{"revision":1,"fullRequired":false,"destinations":[]}`))
	}))
	defer srv.Close()
	c2, err := NewClient(Config{BaseURL: srv.URL + "/", Token: "t", InstanceID: "i"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c2.FetchConfig(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	if gotPath != "/internal/v1/worker/config" {
		t.Errorf("path = %q", gotPath)
	}
}

func TestParseErrorFallbacks(t *testing.T) {
	err := parseError(502, []byte("gateway down"), "req-fallback")
	if err.Status != 502 || err.Code != "http_error" || err.RequestID != "req-fallback" {
		t.Errorf("error = %+v", err)
	}
	if strings.Contains(err.Message, "gateway down") {
		t.Errorf("message leaked raw body: %q", err.Message)
	}
	err = parseError(401, []byte(`{"error":{"code":"unauthorized","message":"worker token required"}}`), "req-fallback")
	if err.RequestID != "req-fallback" {
		t.Errorf("requestId fallback = %q", err.RequestID)
	}
}

func TestGeneratedRequestIDMatchesBody(t *testing.T) {
	c, captures, _ := newClientServer(t, func(w http.ResponseWriter, _ *http.Request, _ []byte) { _, _ = io.WriteString(w, "{}") })
	ctx := t.Context()
	_, _ = c.Claim(ctx, ClaimRequest{})
	_, _ = c.Start(ctx, StartRequest{})
	_, _ = c.Takeover(ctx, TakeoverRequest{})
	_, _ = c.Complete(ctx, CompleteRequest{})
	_, _ = c.ClaimOperation(ctx, OperationClaimRequest{})
	if len(*captures) != 5 {
		t.Fatal("missing requests")
	}
	for _, cap := range *captures {
		var req struct{ RequestID string }
		if err := json.Unmarshal(cap.body, &req); err != nil {
			t.Fatal(err)
		}
		if req.RequestID == "" || req.RequestID != cap.header.Get("X-Request-ID") {
			t.Errorf("%s: body and header require one nonempty request id", cap.path)
		}
	}
}
