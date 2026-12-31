package mcpworker

import (
	"context"
	"testing"
	"time"
)

func TestScopeTerminals(t *testing.T) {
	for _, tc := range []struct {
		id, kind, status string
		calls            int
	}{
		{"denied", "task", "failed", 0}, {"cancelled", "task", "cancelled", 0}, {"takeover", "recovery", "completed", 1}, {"maintenance", "delivery", "completed", 1},
	} {
		t.Run(tc.id, func(t *testing.T) {
			gw := newStubGateway(t)
			gw.setStart(func(q StartRequest) (int, any) {
				if tc.id == "denied" {
					return 409, apiErrorBody("lease_expired", "lease has expired", q.RequestID)
				}
				return 200, StartResponse{TaskID: q.TaskID, Generation: q.Generation, StartedAt: time.Now(), ExecutionDeadlineAt: time.Now().Add(time.Hour), Cancelled: tc.id == "cancelled"}
			})
			var runs, ends int
			handler := func(ctx context.Context, j Job) Outcome {
				runs++
				if ctx.Value(traceMarker{}) != j.TaskID || !j.CheckLease(context.Background()) {
					t.Error("handler or lease lost scope")
				}
				return Outcome{Category: categoryOK}
			}
			transport := &scopedTransport{t: t}
			r, _ := newTestRuntime(t, gw, &testHandler{handleFn: handler}, func(c *RuntimeConfig) {
				c.Recover = handler
				c.Client.httpClient.Transport = transport
				c.Observe = func(ctx context.Context, w Work) (context.Context, func(string)) {
					if w.Kind != tc.kind || w.ID != tc.id {
						t.Error("wrong work", w.Kind)
					}
					return context.WithValue(ctx, traceMarker{}, w.ID), func(result string) {
						ends++
						if result != tc.status {
							t.Error(result)
						}
					}
				}
			})
			task := makeTask(tc.id, "destination", 7)
			if tc.kind == "delivery" {
				task.Input.Tool.Name = "@delivery"
				task.Input.Tool.UpstreamName = "@delivery"
				task.Input.Context = TaskContext{Route: "@delivery", GrantID: "@delivery"}
			}
			r.lifeCtx = t.Context()
			r.tasksWG.Add(1)
			r.runTask(task, tc.kind == "recovery")
			if ends != 1 || runs != tc.calls || len(gw.requestsFor("/complete")) != tc.calls {
				t.Error("unexpected terminal or effects", ends, runs)
			}
		})
	}
}
