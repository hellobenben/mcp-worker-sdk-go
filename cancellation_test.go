package mcpworker

import (
	"context"
	"sync"
	"testing"
)

func TestJobCancellationIsGenerationScoped(t *testing.T) {
	gw := newStubGateway(t)
	r, _ := newTestRuntime(t, gw, &testHandler{}, func(c *RuntimeConfig) { c.Recover = func(context.Context, Job) Outcome { return Outcome{} } })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	task := makeTask("waiting", "images", 7)
	task.Generation = 2
	at := &activeTask{task: task, cancel: cancel}
	r.active[task.TaskID] = at
	job := r.monitoredJob(task, at)
	signal := job.Cancellation()
	res := HeartbeatResult{TaskID: task.TaskID, OK: true, Cancelled: true}
	r.applyHeartbeatResult(res, 1)
	select {
	case <-signal:
		t.Fatal("stale signal")
	default:
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() { r.applyHeartbeatResult(res, 2) })
	}
	wg.Wait()
	select {
	case <-signal:
	default:
		t.Fatal("missing cancellation")
	}
	if signal != job.Cancellation() || !job.CancelRequested() || ctx.Err() != nil {
		t.Fatal("intent must not revoke authority")
	}
	task.Generation++
	next := &activeTask{task: task, cancel: cancel}
	r.active[task.TaskID] = next
	other := r.monitoredJob(task, next)
	r.applyHeartbeatResult(HeartbeatResult{TaskID: task.TaskID, Code: "lease_expired"}, 3)
	r.applyHeartbeatResult(res, 3)
	if ctx.Err() == nil || other.CancelRequested() {
		t.Fatal("lost lease")
	}
	select {
	case <-other.Cancellation():
		t.Fatal("misclassified loss")
	default:
	}
}
