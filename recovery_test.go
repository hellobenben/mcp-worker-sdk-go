package mcpworker

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestRecoveryExpiresDuringHeartbeatOutage(t *testing.T) {
	gw := newStubGateway(t)
	gw.setConfig(func(int64) (int, any) {
		d := destConfig("images", 8)
		d.Protocol = "generation"
		return 200, fullConfig(8, d)
	})
	task := makeTask("outage", "images", 7)
	if err := json.Unmarshal([]byte(`{"requestContext":{"userId":"9007199254740993","budgetId":"aaaabbbb-0000-4000-8000-000000000001","rootRequestId":"aaaabbbb-0000-4000-8000-000000000002","artifactContext":"aaaabbbb-0000-4000-8000-000000000003"}}`), &task.Input.Context); err != nil {
		t.Fatal(err)
	}
	task.Generation = 2
	now := time.Now()
	task.StartedAt = &now
	var listed, beats atomic.Int32
	gw.recoveryFn = func(path string, _ []byte) (int, any) {
		if path == "/takeover" {
			task.LeaseExpiresAt = now.Add(80 * time.Millisecond)
			return 200, task
		}
		if listed.Add(1) > 1 {
			return 200, RecoverableResponse{}
		}
		return 200, RecoverableResponse{Items: []RecoveryCandidate{{TaskID: task.TaskID, Destination: "images", DefinitionRevision: 7, WorkerID: "old", Generation: 1}}}
	}
	gw.setHeartbeat(func(HeartbeatRequest) (int, any) {
		if beats.Add(1) > 1 {
			return 503, apiErrorBody("internal", "outage", "")
		}
		return 200, HeartbeatResponse{Results: []HeartbeatResult{{TaskID: "outage", OK: true, LeaseExpiresAt: &task.LeaseExpiresAt}}}
	})
	expired := make(chan struct{})
	rt, _ := newTestRuntime(t, gw, &testHandler{}, func(c *RuntimeConfig) {
		c.Concurrency = 1
		// Start the 80ms expiry timer from the acknowledged server time.
		// HTTP scheduling latency must not exhaust the test lease before takeover.
		c.Now = func() time.Time { return now }
		c.Recover = func(ctx context.Context, _ Job) Outcome { <-ctx.Done(); close(expired); return Outcome{Category: "ok"} }
	})
	run := startRun(t, rt)
	waitCh(t, time.Second, expired, "expired lease must stop work")
	run.cancel()
	if err := run.wait(t, time.Second); err != nil || len(gw.requestsFor("/complete")) != 0 {
		t.Fatal("late publication")
	}
}

func TestRecoverableWire(t *testing.T) {
	request, response := readFixture(t, "recoverable-request.json"), readFixture(t, "recoverable-response.json")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != workerPrefixPath+"/recoverable" || r.Header.Get("Authorization") == "" {
			t.Error("bad request")
		}
		body, _ := io.ReadAll(r.Body)
		assertJSONEqual(t, request, body)
		w.Write(response)
	}))
	defer srv.Close()
	c, err := NewClient(Config{InstanceID: "worker-b", Token: "fixture", BaseURL: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	var q RecoverableRequest
	json.Unmarshal(request, &q)
	page, err := c.Recoverable(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(page)
	assertJSONEqual(t, response, body)
}
func TestRecoveryOnlyAfterRenew(t *testing.T) {
	for _, lost := range []bool{false, true} {
		gw := newStubGateway(t)
		gw.setConfig(func(int64) (int, any) { return 200, fullConfig(7, destConfig("images", 7)) })
		task := makeTask("original", "images", 7)
		task.Generation = 2
		now := time.Now()
		task.StartedAt = &now
		var listed, beats, recovered atomic.Int32
		gw.recoveryFn = func(path string, data []byte) (int, any) {
			if path == "/takeover" {
				var req TakeoverRequest
				json.Unmarshal(data, &req)
				if req.Evidence.Generation != 1 || req.Evidence.WorkerID != "old" {
					t.Error("missing observations")
				}
				return 200, task
			}
			switch listed.Add(1) {
			case 1:
				return 503, apiErrorBody("internal", "retry", "")
			case 2:
				return 200, RecoverableResponse{Items: []RecoveryCandidate{{TaskID: task.TaskID, Destination: "images", DefinitionRevision: 7, Generation: 1, WorkerID: "old"}}}
			}
			return 200, RecoverableResponse{}
		}
		gw.setHeartbeat(func(req HeartbeatRequest) (int, any) {
			n := beats.Add(1)
			v := HeartbeatResult{TaskID: task.TaskID, OK: true, Cancelled: true, LeaseExpiresAt: &task.LeaseExpiresAt}
			if lost && n > 1 {
				v = HeartbeatResult{TaskID: task.TaskID, Code: "stale_generation"}
			}
			return 200, HeartbeatResponse{Results: []HeartbeatResult{v}}
		})
		h := &testHandler{}
		rt, _ := newTestRuntime(t, gw, h, func(cfg *RuntimeConfig) {
			cfg.Now = time.Now
			cfg.Concurrency = 1
			cfg.Recover = func(ctx context.Context, j Job) Outcome {
				select {
				case <-j.Cancellation():
				default:
					t.Error("early cancellation lost")
				}
				if !j.CancelRequested() || beats.Load() == 0 || j.Generation != 2 {
					t.Error("did not read current cancellation")
				}
				if lost {
					<-ctx.Done()
				}
				recovered.Add(1)
				return Outcome{Category: "cancelled"}
			}
		})
		run := startRun(t, rt)
		waitFor(t, time.Second, func() bool { return recovered.Load() == 1 && (lost || len(gw.requestsFor("/complete")) > 0) }, "recovery")
		run.cancel()
		if err := run.wait(t, time.Second); err != nil {
			t.Fatal(err)
		}
		if len(h.handledJobs()) != 0 || len(gw.requestsFor("/start")) != 0 || lost && len(gw.requestsFor("/complete")) != 0 {
			t.Fatal("unsafe callback")
		}
	}
}
