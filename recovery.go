package mcpworker

import (
	"context"
	"net/http"
	"time"
)

// RecoverableRequest is a read-only, destination-scoped cursor.
type RecoverableRequest struct {
	InstanceID  string `json:"instanceId"`
	Destination string `json:"destination"`
	Revision    int64  `json:"revision"`
	After       string `json:"after"`
	Limit       int    `json:"limit"`
}

type RecoveryCandidate struct {
	TaskID              string    `json:"taskId"`
	Destination         string    `json:"destination"`
	DefinitionRevision  int64     `json:"definitionRevision"`
	WorkerID            string    `json:"workerId"`
	Generation          int64     `json:"generation"`
	Cancelled           bool      `json:"cancelled"`
	ExecutionDeadlineAt time.Time `json:"executionDeadlineAt"`
}
type RecoverableResponse struct {
	Items []RecoveryCandidate `json:"items"`
	Next  string              `json:"next"`
}

func (c *Client) Recoverable(ctx context.Context, q RecoverableRequest) (RecoverableResponse, error) {
	var out RecoverableResponse
	err := c.do(ctx, http.MethodPost, "/recoverable", nil, q, &out, "", 0)
	return out, err
}

// The claim loop owns slot admission for both paths. Scan one page per
// destination per iteration, including when destination capacity is exhausted.
func (r *Runtime) recoverPage(ctx context.Context, d ReadyDestination, after string) (string, error) {
	if ctx.Err() != nil || !r.confirmedForRecovery(d) {
		return "", nil
	}
	const maxPage = 64
	limit := min(maxPage, r.freeSlots())
	if limit == 0 {
		return after, nil
	}
	page, err := r.client.Recoverable(ctx, RecoverableRequest{InstanceID: r.cfg.InstanceID, Destination: d.Destination, Revision: d.Revision, After: after, Limit: limit})
	if err != nil {
		return after, err
	}
	for _, x := range page.Items {
		// A configuration update can withdraw access while the page is in flight.
		if !r.confirmedForRecovery(d) {
			return "", nil
		}
		if ctx.Err() != nil || r.freeSlots() == 0 {
			break
		}
		if x.Destination != d.Destination || !r.acceptRevision(d, x.DefinitionRevision) || x.TaskID == "" || x.WorkerID == "" || x.Generation <= 0 {
			continue
		}
		req := TakeoverRequest{InstanceID: r.cfg.InstanceID, RequestID: newRequestID("takeover"), TaskID: x.TaskID, Evidence: TakeoverEvidence{Observed: "started_no_result", WorkerID: x.WorkerID, Generation: x.Generation}}
		task, err := r.client.Takeover(ctx, req)
		if err != nil {
			if Retryable(err) {
				return after, err
			}
			continue
		}
		if task.TaskID != x.TaskID || task.Destination != x.Destination || task.DefinitionRevision != x.DefinitionRevision || task.Generation != x.Generation+1 || task.StartedAt == nil || task.LeaseID == "" {
			continue
		}
		r.dispatchClaimed([]ClaimedTask{task}, true)
	}
	return page.Next, nil
}

func (r *Runtime) confirmedForRecovery(d ReadyDestination) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	ready, ok := r.ready[d.Destination]
	return ok && ready == d && r.cfg.Recover != nil
}

// CancelRequested distinguishes user intent from lease loss. Recovery-aware
// handlers must reconcile cancellation with the upstream outcome.
func (j Job) CancelRequested() bool {
	select {
	case <-j.cancellation:
		return true
	default:
		return false
	}
}

// Cancellation closes once on user intent. Loss of authority cancels the handler context instead.
func (j Job) Cancellation() <-chan struct{} { return j.cancellation }

// Called under Runtime.mu, including before the handler starts.
func (at *activeTask) requestCancel() {
	select {
	case <-at.signal():
	default:
		close(at.intent)
	}
}
func (at *activeTask) signal() <-chan struct{} {
	if at.intent == nil {
		at.intent = make(chan struct{})
	}
	return at.intent
}
func (r *Runtime) cancellation(at *activeTask) <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	return at.signal()
}

// CheckLease refreshes authority immediately before starting a side effect.
func (j Job) CheckLease(ctx context.Context) bool { return j.check != nil && j.check(ctx) }
func (r *Runtime) monitoredJob(task ClaimedTask, at *activeTask) Job {
	return Job{ClaimedTask: task, cancellation: r.cancellation(at),
		check: func(ctx context.Context) bool {
			if ctx.Err() != nil {
				return false
			}
			resp, err := r.client.Heartbeat(at.scope.bind(ctx), HeartbeatRequest{InstanceID: r.cfg.InstanceID, Items: []HeartbeatItem{{TaskID: task.TaskID, Generation: task.Generation, LeaseID: task.LeaseID}}})
			if err != nil || len(resp.Results) != 1 || resp.Results[0].TaskID != task.TaskID {
				return false
			}
			res := resp.Results[0]
			r.applyHeartbeatResult(res, task.Generation)
			return res.OK && ctx.Err() == nil && res.LeaseExpiresAt != nil && res.LeaseExpiresAt.After(r.now())
		}}
}

func (r *Runtime) runMonitored(ctx context.Context, at *activeTask, job Job, recovery bool) {
	if !job.CheckLease(ctx) {
		return
	}
	r.mu.Lock()
	at.started = true
	r.mu.Unlock()
	if !recovery && job.CancelRequested() {
		r.submitComplete(at, Outcome{Category: categoryCancelled})
		return
	}
	handle := r.handler.Handle
	if recovery {
		handle = r.cfg.Recover
	}
	defer func() {
		if recover() != nil {
			r.submitComplete(at, Outcome{Category: categoryReviewRequired, Message: "handler interrupted"})
		}
	}()
	outcome := handle(ctx, job)
	if r.lifeCtx.Err() == nil {
		r.submitComplete(at, outcome)
	}
}

// Called with r.mu held. A transport outage must never extend the last
// lease acknowledged by the server.
func (r *Runtime) armExpiry(at *activeTask) {
	if at.expiry != nil {
		at.expiry.Stop()
	}
	until := at.task.LeaseExpiresAt
	at.expiry = time.AfterFunc(until.Sub(r.now()), func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.active[at.task.TaskID] == at && at.task.LeaseExpiresAt.Equal(until) {
			at.leaseLost = true
			at.cancel()
		}
	})
}

// Generation handlers re-open the exact immutable policy before doing work.
func (r *Runtime) acceptRevision(d ReadyDestination, revision int64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.acceptRevisionLocked(d, revision)
}
func (r *Runtime) acceptRevisionLocked(d ReadyDestination, revision int64) bool {
	return revision == d.Revision || r.cfg.Recover != nil && revision > 0 && revision < d.Revision && r.destinations[d.Destination].Protocol == "generation"
}
