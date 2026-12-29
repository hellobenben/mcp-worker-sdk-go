package mcpworker

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

func TestHeartbeatSmallBatchRenewsEachTaskAndLearnsBound(t *testing.T) {
	gw := newStubGateway(t)
	gw.setHeartbeat(func(req HeartbeatRequest) (int, any) {
		if len(req.Items) > 1 {
			return 409, apiErrorBody("capacity_exceeded", "batch", "")
		}
		return 200, HeartbeatResponse{Results: []HeartbeatResult{{TaskID: req.Items[0].TaskID, OK: true}}}
	})
	rt, _ := newTestRuntime(t, gw, &testHandler{}, nil)
	for _, id := range []string{"b", "a"} {
		rt.active[id] = &activeTask{task: makeTask(id, "source", 7), started: true}
	}
	rt.heartbeatOnce(t.Context())
	rt.heartbeatOnce(t.Context())
	var calls [][]string
	for _, r := range gw.requestsFor("/heartbeat") {
		var request HeartbeatRequest
		if err := json.Unmarshal(r.body, &request); err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, it := range request.Items {
			ids = append(ids, it.TaskID)
		}
		calls = append(calls, ids)
	}
	if !reflect.DeepEqual(calls, [][]string{{"a", "b"}, {"a"}, {"b"}, {"a"}, {"b"}}) {
		t.Fatalf("heartbeat sequence %v", calls)
	}
}

func TestWithdrawalDuringRecoveryScan(t *testing.T) {
	gw := newStubGateway(t)
	gw.setConfig(func(int64) (int, any) { return 200, fullConfig(7, destConfig("a", 7)) })
	rt, _ := newTestRuntime(t, gw, &testHandler{}, func(c *RuntimeConfig) { c.Recover = func(context.Context, Job) Outcome { return Outcome{} } })
	gw.recoveryFn = func(path string, _ []byte) (int, any) {
		if path == "/takeover" {
			return 409, apiErrorBody("stale_generation", "", "")
		}
		rt.applyConfigState(fullConfig(8), true, nil)
		return 200, RecoverableResponse{Items: []RecoveryCandidate{{TaskID: "task", Destination: "a", DefinitionRevision: 7, WorkerID: "lost", Generation: 1}}}
	}
	if err := rt.initialLoad(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := rt.recoverPage(t.Context(), ReadyDestination{"a", 7}, ""); err != nil {
		t.Fatal(err)
	}
	if len(gw.requestsFor("/takeover")) != 0 {
		t.Fatal("withdrawn destination still requested takeover")
	}
}

func TestSameRevisionRemainsConfirmedDuringRefresh(t *testing.T) {
	gw := newStubGateway(t)
	snap := fullConfig(7, destConfig("a", 7))
	gw.setConfig(func(int64) (int, any) { return 200, snap })
	rt, _ := newTestRuntime(t, gw, &testHandler{}, nil)
	if err := rt.initialLoad(t.Context()); err != nil {
		t.Fatal(err)
	}
	rt.applyConfigState(snap, false, defaultReady(snap))
	if len(rt.readyList()) != 1 {
		t.Fatal("identical refresh interrupted confirmed revision")
	}
	rt.applyConfigState(snap, false, nil)
	if len(rt.readyList()) != 0 {
		t.Fatal("failed revision remained ready")
	}
}

func TestSameCompletionAfterUncertainResponse(t *testing.T) {
	for _, category := range []string{"error", "review_required"} {
		t.Run(category, func(t *testing.T) {
			gw := newStubGateway(t)
			rt, _ := newTestRuntime(t, gw, &testHandler{}, nil)
			var count atomic.Int32
			gw.setComplete(func(q CompleteRequest) (int, any) {
				if count.Add(1) == 1 {
					return 500, apiErrorBody("internal", "retry", q.RequestID)
				}
				return 200, CompleteResponse{TaskID: q.TaskID, Confirmed: true, Released: false}
			})
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			rt.lifeCtx = ctx
			rt.submitComplete(&activeTask{task: makeTask("job", "a", 7)}, Outcome{Category: category})
			calls := gw.requestsFor("/complete")
			if len(calls) != 2 {
				t.Fatalf("attempts=%d", len(calls))
			}
			assertJSONEqual(t, calls[0].body, calls[1].body)
		})
	}
}

func TestWorkerErrorMatrix(t *testing.T) {
	var cases []struct {
		Status int
		Error  struct{ Code, Message, RequestID string }
		Retry  bool
	}
	if err := json.Unmarshal(readFixture(t, "error-matrix.json"), &cases); err != nil {
		t.Fatal(err)
	}
	for _, item := range cases {
		t.Run(item.Error.Code, func(t *testing.T) {
			gw := newStubGateway(t)
			gw.setClaim(func(q ClaimRequest) (int, any) {
				return item.Status, apiErrorBody(item.Error.Code, item.Error.Message, q.RequestID)
			})
			_, err := gw.client(t).Claim(t.Context(), ClaimRequest{RequestID: item.Error.RequestID})
			var e *Error
			if !errors.As(err, &e) || e.Status != item.Status || e.Code != item.Error.Code || e.RequestID != item.Error.RequestID || Retryable(err) != item.Retry {
				t.Fatalf("unexpected classification %v", err)
			}
		})
	}
}

func TestConfirmedReadiness(t *testing.T) {
	gw := newStubGateway(t)
	gw.setConfig(func(int64) (int, any) { return 200, fullConfig(7, destConfig("a", 7), destConfig("b", 7)) })
	gw.setReady(func(ReadyReport) (int, any) { return 200, ReadyResponse{Accepted: true, Rejected: []string{"b"}} })
	rt, _ := newTestRuntime(t, gw, &testHandler{}, nil)
	if err := rt.initialLoad(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(rt.readyList(), []ReadyDestination{{"a", 7}}) {
		t.Fatal("rejected destination scheduled", rt.readyList())
	}
	gw.setReady(func(q ReadyReport) (int, any) {
		if len(q.Destinations) != 2 {
			t.Error("rejected entry must be offered again while loaded")
		}
		return 200, ReadyResponse{Accepted: true}
	})
	rt.reportReady(t.Context())
	if len(rt.readyList()) != 2 {
		t.Fatal("new confirmation ignored")
	}
	gw.setReady(nil)
	rt.applyConfigState(fullConfig(8, destConfig("b", 8)), true, []ReadyDestination{{"b", 7}})
	rt.reportReady(t.Context())
	if len(rt.readyList()) != 0 {
		t.Fatal("stale revision scheduled")
	}
}

func TestDisabledRecoveryWithoutClaim(t *testing.T) {
	gw := newStubGateway(t)
	d := destConfig("a", 7)
	d.Enabled = false
	gw.setConfig(func(int64) (int, any) { return 200, fullConfig(7, d) })
	h := &testHandler{applyFn: func(context.Context, ConfigSnapshot) ([]ReadyDestination, error) {
		return []ReadyDestination{{"a", 7}}, nil
	}}
	var scans atomic.Int32
	gw.recoveryFn = func(path string, _ []byte) (int, any) { scans.Add(1); return 200, RecoverableResponse{} }
	rt, _ := newTestRuntime(t, gw, h, func(c *RuntimeConfig) {
		c.Recover = func(context.Context, Job) Outcome { return Outcome{} }
		c.ConfigRefreshEvery = time.Minute
	})
	run := startRun(t, rt)
	defer func() { run.cancel(); _ = run.wait(t, time.Second) }()
	waitFor(t, 2*time.Second, func() bool { return scans.Load() >= 2 }, "disabled destination must remain recoverable")
	if len(gw.requestsFor("/claim")) != 0 || len(gw.requestsFor("/start")) != 0 || len(h.handledJobs()) != 0 {
		t.Error("disabled destination started new work")
	}
}

func TestClaimCapacityRecomputedAndTransientRequestsFrozen(t *testing.T) {
	gw := newStubGateway(t)
	gw.setConfig(func(int64) (int, any) { return 200, fullConfig(7, destConfig("a", 7)) })
	var n atomic.Int32
	gw.setClaim(func(q ClaimRequest) (int, any) {
		switch n.Add(1) {
		case 1:
			return 409, apiErrorBody("capacity_exceeded", "batch", q.RequestID)
		case 2:
			return 429, apiErrorBody("backoff", "later", q.RequestID)
		case 3:
			return 500, apiErrorBody("internal", "retry", q.RequestID)
		default:
			return 200, ClaimResponse{}
		}
	})
	rt, _ := newTestRuntime(t, gw, &testHandler{}, func(c *RuntimeConfig) { c.ConfigRefreshEvery = time.Minute })
	run := startRun(t, rt)
	defer func() { run.cancel(); _ = run.wait(t, time.Second) }()
	waitFor(t, 2*time.Second, func() bool { return n.Load() >= 4 }, "expected retries")
	calls := gw.requestsFor("/claim")
	var a, b ClaimRequest
	json.Unmarshal(calls[0].body, &a)
	json.Unmarshal(calls[1].body, &b)
	if a.RequestID == b.RequestID || b.FreeSlots >= a.FreeSlots || b.FreeSlots < 1 {
		t.Error("over-sized request repeated")
	}
	for _, call := range calls[2:4] {
		assertJSONEqual(t, calls[1].body, call.body)
	}
}

func TestClaimTransportDeadlinePreservesEntireRequest(t *testing.T) {
	gw := newStubGateway(t)
	gw.setConfig(func(int64) (int, any) { return 200, fullConfig(7, destConfig("a", 7)) })
	var count atomic.Int32
	release := make(chan struct{})
	defer close(release)
	gw.setClaim(func(ClaimRequest) (int, any) {
		if count.Add(1) == 1 {
			<-release
		}
		return 200, ClaimResponse{}
	})
	rt, _ := newTestRuntime(t, gw, &testHandler{}, func(c *RuntimeConfig) {
		c.ConfigRefreshEvery = time.Minute
		c.Client.requestTimeout = 500 * time.Millisecond
	})
	run := startRun(t, rt)
	defer func() { run.cancel(); _ = run.wait(t, time.Second) }()
	waitFor(t, 5*time.Second, func() bool { return count.Load() >= 2 }, "retry after lost response")
	requests := gw.requestsFor("/claim")
	assertJSONEqual(t, requests[0].body, requests[1].body)
}
