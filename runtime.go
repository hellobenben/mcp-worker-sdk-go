package mcpworker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"strconv"
	"sync"
	"time"
)

const (
	categoryOK             = "ok"
	categoryError          = "error"
	categoryCrash          = "crash"
	categoryCancelled      = "cancelled"
	categoryReviewRequired = "review_required"

	maxHeartbeatBatch   = 256
	evidenceCallTimeout = 5 * time.Second
	loopStopGrace       = 200 * time.Millisecond
	heartbeatStopGrace  = 100 * time.Millisecond
)

// Outcome is the result of handling one task.
type Outcome struct {
	Category string          // ok|error|crash|cancelled|review_required
	Output   json.RawMessage // optional MCP-style tool result
	Message  string
}

// Job is a confirmed-started task handed to Handler.Handle.
type Job struct {
	cancellation <-chan struct{}
	check        func(context.Context) bool
	ClaimedTask
}

// Handler is implemented by the worker process. Handle may be called
// concurrently up to RuntimeConfig.Concurrency, and ApplyConfig may run while
// Handle is executing for in-flight tasks; implementations must be safe for
// concurrent use. Implementations must not log task inputs or credentials.
type Handler interface {
	// ApplyConfig receives full or incremental snapshots and must build immutable
	// per-destination snapshots. It returns the destinations loaded successfully;
	// destinations omitted from Ready must not be scheduled. A per-destination
	// failure must not block other destinations.
	ApplyConfig(ctx context.Context, snapshot ConfigSnapshot) (Ready []ReadyDestination, err error)
	// Handle executes one confirmed-started job. Returning review_required means
	// the outcome is unknown; the Runtime will not re-run the business call.
	Handle(ctx context.Context, job Job) Outcome
	// Discover runs one bounded probe/sync operation.
	Discover(ctx context.Context, op Operation) OperationResult
}

// EvidencePhase is the persisted phase of one task's execution evidence.
type EvidencePhase string

const (
	EvidenceNew      EvidencePhase = "new"
	EvidenceStarted  EvidencePhase = "started"
	EvidenceDone     EvidencePhase = "done"
	EvidenceConflict EvidencePhase = "conflict"
)

// EvidenceRecord is the evidence returned by EvidenceStore.Begin.
type EvidenceRecord struct {
	Phase   EvidencePhase
	Outcome *Outcome
	Message string
}

// EvidenceStore is optional worker-side persistence. Runtime calls Begin
// before Handle and Finish after the upstream call; Confirm after Gateway
// confirms completion. When a record is Started or Done, Runtime MUST NOT call
// Handle again: Done resubmits the stored outcome; Started submits
// review_required.
type EvidenceStore interface {
	Begin(ctx context.Context, destination, taskID, fingerprint string) (EvidenceRecord, error)
	Finish(ctx context.Context, destination, taskID string, outcome Outcome) error
	Confirm(ctx context.Context, destination, taskID string) error
}

// RuntimeConfig configures a Runtime. Client, InstanceID, Concurrency and the
// Handler are required; the remaining fields have documented defaults.
type RuntimeConfig struct {
	Observe Observe
	Renewal Renewal
	// OnReady runs once after initial configuration and readiness confirmation, before polling.
	OnReady            func()
	Recover            func(context.Context, Job) Outcome // opt in to reconciliation without local evidence
	Client             *Client
	InstanceID         string
	Concurrency        int           // local execution slots, > 0
	PollWait           time.Duration // bounded long poll per claim, default 20s
	PollBackoff        time.Duration // initial error backoff, default 500ms
	MaxBackoff         time.Duration // default 30s
	LeaseRenewEvery    time.Duration // default 10s
	ConfigRefreshEvery time.Duration // default 5s
	ShutdownTimeout    time.Duration // default 15s
	Evidence           EvidenceStore // optional
	Now                func() time.Time
	Random             func() float64                   // jitter in [0,1), default math/rand
	Logf               func(format string, args ...any) // optional, must never log secrets/inputs
}

// Runtime drives the Worker API on top of Client: configuration refresh,
// claiming, start confirmation, lease renewal, cancellation, bounded shutdown,
// management operations and optional execution evidence. A Runtime is not
// reusable across multiple Run calls.
type Runtime struct {
	cfg     RuntimeConfig
	handler Handler
	client  *Client
	now     func() time.Time
	random  func() float64
	logf    func(string, ...any)

	lifeCtx    context.Context
	cancelLife context.CancelFunc
	shutdownCh chan struct{}

	mu           sync.Mutex
	revision     int64
	fullReload   bool
	destinations map[string]DestinationConfig
	loaded       map[string]ReadyDestination
	ready        map[string]ReadyDestination
	active       map[string]*activeTask
	// Only heartbeatLoop reads and updates this learned service limit.
	heartbeatBatch int
	inFlight       int
	slotCh         chan struct{}

	backgroundWG sync.WaitGroup
	tasksWG      sync.WaitGroup
	opsWG        sync.WaitGroup
}

type activeTask struct {
	scope     *scope
	task      ClaimedTask
	cancel    context.CancelFunc
	progress  string
	started   bool
	leaseLost bool
	intent    chan struct{}
	expiry    *time.Timer
}

// NewRuntime validates cfg, applies defaults and returns a Runtime.
func NewRuntime(cfg RuntimeConfig, handler Handler) (*Runtime, error) {
	if cfg.Recover != nil && cfg.Evidence != nil {
		return nil, errors.New("mcpworker: select either remote recovery or local evidence")
	}
	if cfg.Client == nil {
		return nil, errors.New("mcpworker: RuntimeConfig.Client is required")
	}
	if cfg.InstanceID == "" {
		return nil, errors.New("mcpworker: RuntimeConfig.InstanceID is required")
	}
	if cfg.Concurrency <= 0 {
		return nil, errors.New("mcpworker: RuntimeConfig.Concurrency must be > 0")
	}
	if handler == nil {
		return nil, errors.New("mcpworker: Handler is required")
	}
	durations := []struct {
		name  string
		value time.Duration
	}{
		{"PollWait", cfg.PollWait},
		{"PollBackoff", cfg.PollBackoff},
		{"MaxBackoff", cfg.MaxBackoff},
		{"LeaseRenewEvery", cfg.LeaseRenewEvery},
		{"ConfigRefreshEvery", cfg.ConfigRefreshEvery},
		{"ShutdownTimeout", cfg.ShutdownTimeout},
	}
	for _, d := range durations {
		if d.value < 0 {
			return nil, fmt.Errorf("mcpworker: RuntimeConfig.%s must not be negative", d.name)
		}
	}
	if cfg.PollWait == 0 {
		cfg.PollWait = 20 * time.Second
	}
	if cfg.PollBackoff == 0 {
		cfg.PollBackoff = 500 * time.Millisecond
	}
	if cfg.MaxBackoff == 0 {
		cfg.MaxBackoff = 30 * time.Second
	}
	if cfg.MaxBackoff < cfg.PollBackoff {
		cfg.MaxBackoff = cfg.PollBackoff
	}
	if cfg.LeaseRenewEvery == 0 {
		cfg.LeaseRenewEvery = 10 * time.Second
	}
	if cfg.ConfigRefreshEvery == 0 {
		cfg.ConfigRefreshEvery = 5 * time.Second
	}
	if cfg.ShutdownTimeout == 0 {
		cfg.ShutdownTimeout = 15 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Random == nil {
		cfg.Random = rand.Float64
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	return &Runtime{
		cfg:            cfg,
		handler:        handler,
		client:         cfg.Client,
		now:            cfg.Now,
		random:         cfg.Random,
		logf:           cfg.Logf,
		shutdownCh:     make(chan struct{}),
		destinations:   map[string]DestinationConfig{},
		loaded:         map[string]ReadyDestination{},
		ready:          map[string]ReadyDestination{},
		active:         map[string]*activeTask{},
		heartbeatBatch: maxHeartbeatBatch,
		slotCh:         make(chan struct{}, 1),
	}, nil
}

// Run loads config, reports ready, serves operations and claims until ctx is
// cancelled, then stops claiming and waits up to ShutdownTimeout for in-flight
// work and completion submission. It never re-runs a business call whose
// result is unknown.
func (r *Runtime) Run(ctx context.Context) error {
	r.lifeCtx, r.cancelLife = context.WithCancel(context.Background())
	defer r.cancelLife()

	if err := r.initialLoad(ctx); err != nil {
		return err
	}

	if r.cfg.OnReady != nil {
		r.cfg.OnReady()
	}
	r.backgroundWG.Add(3)
	go func() { defer r.backgroundWG.Done(); r.configLoop(ctx) }()
	go func() { defer r.backgroundWG.Done(); r.claimLoop(ctx) }()
	go func() { defer r.backgroundWG.Done(); r.operationsLoop(ctx) }()
	heartbeatDone := make(chan struct{})
	go func() { defer close(heartbeatDone); r.heartbeatLoop(r.lifeCtx) }()

	<-ctx.Done()
	r.beginShutdown()

	bgDone := make(chan struct{})
	go func() { r.backgroundWG.Wait(); close(bgDone) }()
	select {
	case <-bgDone:
	case <-time.After(loopStopGrace):
		r.log("background loops did not stop promptly")
	}

	workDone := make(chan struct{})
	go func() {
		r.tasksWG.Wait()
		r.opsWG.Wait()
		close(workDone)
	}()
	timer := time.NewTimer(r.cfg.ShutdownTimeout)
	select {
	case <-workDone:
		timer.Stop()
	case <-timer.C:
		r.log("shutdown timeout reached; abandoning unconfirmed work for takeover")
	}
	r.cancelLife()
	select {
	case <-heartbeatDone:
	case <-time.After(heartbeatStopGrace):
	}
	return nil
}

func (r *Runtime) beginShutdown() {
	select {
	case <-r.shutdownCh:
	default:
		close(r.shutdownCh)
	}
}

func (r *Runtime) isShuttingDown() bool {
	select {
	case <-r.shutdownCh:
		return true
	default:
		return false
	}
}

// ---------- configuration ----------

func (r *Runtime) initialLoad(ctx context.Context) error {
	snap, err := r.client.FetchConfig(ctx, 0)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("mcpworker: initial config fetch: %w", err)
	}
	ready, applyErr := r.handler.ApplyConfig(ctx, snap)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if applyErr != nil && len(ready) == 0 {
		return fmt.Errorf("mcpworker: initial config apply: %w", applyErr)
	}
	r.applyConfigState(snap, true, ready)
	if applyErr != nil {
		r.setFullReload(true)
		r.log("initial config partially applied: %v", applyErr)
	}
	if err := r.confirmReady(ctx); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("mcpworker: initial ready report: %w", err)
	}
	return nil
}

func (r *Runtime) configLoop(ctx context.Context) {
	b := newBackoff(r.cfg.PollBackoff, r.cfg.MaxBackoff)
	for {
		full := r.needFullReload()
		wait := r.cfg.ConfigRefreshEvery
		if full {
			wait = b.next(r.random)
		} else {
			b.reset()
		}
		if !sleepCtx(ctx, wait) {
			return
		}
		since := r.currentRevision()
		if full {
			since = 0
		}
		snap, err := r.client.FetchConfig(ctx, since)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			r.setFullReload(true)
			r.log("config refresh failed: %v", err)
			continue
		}
		isFull := full || snap.FullRequired
		if !isFull && len(snap.Destinations) == 0 {
			r.mu.Lock()
			if snap.Revision > r.revision {
				r.revision = snap.Revision
			}
			r.fullReload = false
			r.mu.Unlock()
			b.reset()
			r.reportReady(ctx)
			continue
		}
		ready, applyErr := r.handler.ApplyConfig(ctx, snap)
		if ctx.Err() != nil {
			return
		}
		r.applyConfigState(snap, isFull, ready)
		if applyErr != nil {
			r.setFullReload(true)
			r.log("config apply failed (full reload scheduled): %v", applyErr)
		} else {
			r.setFullReload(false)
			b.reset()
		}
		r.reportReady(ctx)
	}
}

func (r *Runtime) reportReady(ctx context.Context) {
	if err := r.confirmReady(ctx); err != nil {
		if ctx.Err() != nil {
			return
		}
		r.log("ready report failed: %v", err)
	}
}

func (r *Runtime) confirmReady(ctx context.Context) error {
	report := r.readyReport()
	reply, err := r.client.ReportReady(ctx, report)
	r.mu.Lock()
	defer r.mu.Unlock()
	clear(r.ready)
	if err != nil {
		return err
	}
	if !reply.Accepted {
		return errors.New("gateway rejected readiness")
	}
	for _, d := range report.Destinations {
		if current, ok := r.loaded[d.Destination]; ok && current == d {
			r.ready[d.Destination] = d
		}
	}
	for _, name := range reply.Rejected {
		delete(r.ready, name)
	}
	r.notifySlot()
	return nil
}

// Loading a revision withdraws the previous confirmation for that destination.
// Disabled revisions may still need a recovery scan after confirmation.
func (r *Runtime) applyConfigState(snap ConfigSnapshot, full bool, ready []ReadyDestination) {
	r.mu.Lock()
	if full {
		clear(r.loaded)
		clear(r.destinations)
	}
	if full || snap.Revision > r.revision {
		r.revision = snap.Revision
	}
	for _, d := range snap.Destinations {
		r.destinations[d.Destination] = d
		delete(r.loaded, d.Destination)
	}
	for _, rd := range ready {
		d, ok := r.destinations[rd.Destination]
		if !ok || d.Removed || (!d.Enabled && r.cfg.Recover == nil) || rd.Revision <= 0 || rd.Revision != d.Revision {
			continue
		}
		r.loaded[rd.Destination] = rd
	}
	r.retainConfirmedLocked()
	r.mu.Unlock()
	r.notifySlot()
}

// A refresh must not interrupt a takeover using the same loaded definition.
func (r *Runtime) retainConfirmedLocked() {
	for name, current := range r.ready {
		if r.loaded[name] != current {
			delete(r.ready, name)
		}
	}
}

func (r *Runtime) readyReport() ReadyReport {
	r.mu.Lock()
	defer r.mu.Unlock()
	names := make([]string, 0, len(r.loaded))
	for name := range r.loaded {
		names = append(names, name)
	}
	sort.Strings(names)
	dests := make([]ReadyDestination, 0, len(names))
	for _, name := range names {
		dests = append(dests, r.loaded[name])
	}
	return ReadyReport{InstanceID: r.cfg.InstanceID, Destinations: dests}
}

func (r *Runtime) readyList() []ReadyDestination {
	return r.confirmed(false)
}

func (r *Runtime) confirmed(recovering bool) []ReadyDestination {
	r.mu.Lock()
	defer r.mu.Unlock()
	var dests []ReadyDestination
	for name, d := range r.ready {
		if recovering || r.destinations[name].Enabled {
			dests = append(dests, d)
		}
	}
	sort.Slice(dests, func(i, j int) bool { return dests[i].Destination < dests[j].Destination })
	return dests
}

func (r *Runtime) needFullReload() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.fullReload
}

func (r *Runtime) setFullReload(v bool) {
	r.mu.Lock()
	r.fullReload = v
	r.mu.Unlock()
}

func (r *Runtime) currentRevision() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.revision
}

// ---------- claiming ----------

func (r *Runtime) freeSlots() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := r.cfg.Concurrency - r.inFlight
	if n < 0 {
		n = 0
	}
	return n
}

func (r *Runtime) notifySlot() {
	select {
	case r.slotCh <- struct{}{}:
	default:
	}
}

func (r *Runtime) claimLoop(ctx context.Context) {
	b := newBackoff(r.cfg.PollBackoff, r.cfg.MaxBackoff)
	cursors := make(map[ReadyDestination]string)
	var pending *ClaimRequest
	batchLimit := r.cfg.Concurrency
	for {
		if ctx.Err() != nil {
			return
		}
		// A lost response may hide a committed batch. Freeze the entire request until resolved.
		if pending == nil {
			free := r.freeSlots()
			dests := r.confirmed(r.cfg.Recover != nil)
			if free <= 0 || len(dests) == 0 {
				select {
				case <-ctx.Done():
					return
				case <-r.slotCh:
				}
				continue
			}
			if r.cfg.Recover != nil {
				for _, d := range dests {
					next, err := r.recoverPage(ctx, d, cursors[d])
					if err != nil {
						r.log("recovery scan failed")
						continue
					}
					cursors[d] = next
				}
				free = r.freeSlots()
				if free == 0 || ctx.Err() != nil {
					continue
				}
			}
			dests = r.readyList()
			if len(dests) == 0 {
				if !sleepCtx(ctx, b.next(r.random)) {
					return
				}
				continue
			}
			pending = &ClaimRequest{
				InstanceID:   r.cfg.InstanceID,
				RequestID:    newRequestID("claim"),
				FreeSlots:    min(free, batchLimit),
				Destinations: dests,
				WaitMs:       r.cfg.PollWait.Milliseconds(),
			}
		}
		resp, err := r.client.Claim(ctx, *pending)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if !Retryable(err) {
				// v1 does not advertise the batch limit. Reduce only after
				// explicit rejection, never after an uncertain response.
				if IsCode(err, "capacity_exceeded") {
					batchLimit = max(1, pending.FreeSlots/2)
				}
				pending = nil
			}
			r.log("claim failed: %v", err)
			if !sleepCtx(ctx, b.next(r.random)) {
				return
			}
			continue
		}
		pending = nil
		if len(resp.Items) == 0 {
			if !sleepCtx(ctx, b.next(r.random)) {
				return
			}
			continue
		}
		b.reset()
		r.dispatchClaimed(resp.Items, false)
	}
}

func (r *Runtime) dispatchClaimed(items []ClaimedTask, recovery bool) {
	for _, task := range items {
		r.mu.Lock()
		rd, ok := r.ready[task.Destination]
		match := ok && (recovery || r.destinations[task.Destination].Enabled) && r.acceptRevisionLocked(rd, task.DefinitionRevision) && task.validContext(r.destinations[task.Destination].Protocol)
		accepted := false
		if match && r.inFlight < r.cfg.Concurrency {
			r.inFlight++
			accepted = true
			r.tasksWG.Add(1)
		}
		r.mu.Unlock()
		if !match {
			// Never start a task whose frozen definition does not match the
			// loaded snapshot. The unstarted lease expires and the task is
			// requeued by the gateway.
			r.log("claim item for destination %s revision %d failed snapshot or context validation; not starting", task.Destination, task.DefinitionRevision)
			continue
		}
		if !accepted {
			r.log("claim item %s exceeds local capacity; not starting", task.TaskID)
			continue
		}
		go r.runTask(task, recovery)
	}
}

func (r *Runtime) taskFinished() {
	r.mu.Lock()
	if r.inFlight > 0 {
		r.inFlight--
	}
	r.mu.Unlock()
	r.tasksWG.Done()
	r.notifySlot()
}

// ---------- task lifecycle ----------

func (r *Runtime) runTask(task ClaimedTask, recovery bool) {
	defer r.taskFinished()
	kind := "task"
	if task.Input.Tool.Name == "@delivery" {
		kind = "delivery"
	}
	if recovery {
		kind = "recovery"
	}
	s := r.begin(Work{Kind: kind, ID: task.TaskID, Attempt: task.Generation, Source: task.TraceContext})
	defer s.finish()
	taskCtx, cancelTask := context.WithCancel(s.bind(r.lifeCtx))
	defer cancelTask()
	at := &activeTask{scope: s, task: task, cancel: cancelTask}
	r.mu.Lock()
	r.active[task.TaskID] = at
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		if at.expiry != nil {
			at.expiry.Stop()
		}
		delete(r.active, task.TaskID)
		r.mu.Unlock()
	}()

	if recovery {
		r.runMonitored(taskCtx, at, r.monitoredJob(task, at), true)
		return
	}
	// 1. Confirm start before any side effect. Retries reuse the same request
	// id and content because Start is idempotent per request id.
	startReq := StartRequest{
		InstanceID: r.cfg.InstanceID,
		TaskID:     task.TaskID,
		Generation: task.Generation,
		LeaseID:    task.LeaseID,
		RequestID:  newRequestID("start"),
	}
	var startResp StartResponse
	sb := newBackoff(r.cfg.PollBackoff, r.cfg.MaxBackoff)
	for {
		if r.isShuttingDown() || taskCtx.Err() != nil {
			return
		}
		resp, err := r.client.Start(taskCtx, startReq)
		if err == nil {
			if resp.Cancelled {
				s.result = "cancelled"
				r.log("task %s start returned cancelled; not executing", task.TaskID)
				return
			}
			startResp = resp
			break
		}
		if taskCtx.Err() != nil || r.isShuttingDown() {
			// Start outcome unknown or rejected; never call Handle without a
			// confirmed Start.
			return
		}
		if !Retryable(err) {
			r.log("start rejected for task %s: %v", task.TaskID, err)
			return
		}
		r.log("start retry for task %s: %v", task.TaskID, err)
		if !sleepCtx(taskCtx, sb.next(r.random)) {
			return
		}
	}
	r.mu.Lock()
	at.started = true
	r.mu.Unlock()

	deadline := startResp.ExecutionDeadlineAt
	if deadline.IsZero() {
		deadline = task.ExecutionDeadlineAt
	}
	handleCtx := taskCtx
	if !deadline.IsZero() {
		var cancelDeadline context.CancelFunc
		handleCtx, cancelDeadline = context.WithDeadline(taskCtx, deadline)
		defer cancelDeadline()
	}

	if r.cfg.Recover != nil {
		task.StartedAt = &startResp.StartedAt
		task.ExecutionDeadlineAt = deadline
		r.runMonitored(handleCtx, at, r.monitoredJob(task, at), false)
		return
	}
	// 2. Optional evidence gate. A Started/Done/Conflict record forbids
	// calling Handle again.
	evidence := r.cfg.Evidence
	phase := EvidenceNew
	if evidence != nil {
		rec, err := evidence.Begin(handleCtx, task.Destination, task.TaskID, inputFingerprint(task))
		if err != nil {
			if handleCtx.Err() != nil || r.lifeCtx.Err() != nil {
				return
			}
			r.log("evidence begin failed for task %s: %v", task.TaskID, err)
			r.submitComplete(at, Outcome{Category: categoryCrash, Message: "worker evidence unavailable"})
			return
		}
		phase = rec.Phase
		if phase == "" {
			phase = EvidenceNew
		}
		switch rec.Phase {
		case EvidenceStarted:
			r.log("task %s has started evidence without a result; submitting review_required", task.TaskID)
			r.submitComplete(at, Outcome{Category: categoryReviewRequired, Message: "execution started previously without a recorded result"})
			return
		case EvidenceConflict:
			r.log("task %s has conflicting execution evidence; not executing", task.TaskID)
			r.submitComplete(at, Outcome{Category: categoryCrash, Message: "execution evidence conflict"})
			return
		case EvidenceDone:
			outcome := Outcome{Category: categoryReviewRequired, Message: "stored outcome is unavailable"}
			if rec.Outcome != nil {
				outcome = *rec.Outcome
			}
			r.log("task %s has a recorded outcome; resubmitting without executing", task.TaskID)
			r.submitComplete(at, outcome)
			return
		default:
			phase = EvidenceNew
		}
	}

	// 3. Execute the business handler.
	r.mu.Lock()
	at.progress = "upstream"
	r.mu.Unlock()
	outcome := normalizeOutcome(r.invokeHandle(handleCtx, Job{ClaimedTask: task, cancellation: r.cancellation(at)}))
	r.mu.Lock()
	at.progress = ""
	r.mu.Unlock()
	if r.lifeCtx.Err() != nil {
		// Shutdown deadline passed while handling: do not submit a late result.
		return
	}

	// 4. Persist the outcome after the upstream call.
	if evidence != nil && phase == EvidenceNew {
		fctx, fcancel := r.detachedCtx(at)
		if err := evidence.Finish(fctx, task.Destination, task.TaskID, outcome); err != nil {
			r.log("evidence finish failed for task %s", task.TaskID)
			outcome = Outcome{Category: categoryReviewRequired, Message: "worker result could not be persisted"}
		}
		fcancel()
	}

	// 5. Submit completion with retries that reuse the same request id and
	// content.
	r.submitComplete(at, outcome)
}

func (r *Runtime) invokeHandle(ctx context.Context, job Job) (out Outcome) {
	defer func() {
		if p := recover(); p != nil {
			r.log("handler panic for task %s", job.TaskID)
			out = Outcome{Category: categoryCrash, Message: "handler panic"}
		}
	}()
	return r.handler.Handle(ctx, job)
}

func (r *Runtime) submitComplete(at *activeTask, outcome Outcome) {
	r.mu.Lock()
	lost := at.leaseLost
	r.mu.Unlock()
	if lost {
		r.log("task %s lost its lease; discarding local result for takeover", at.task.TaskID)
		return
	}
	outcome = normalizeOutcome(outcome)
	req := CompleteRequest{
		InstanceID: r.cfg.InstanceID,
		TaskID:     at.task.TaskID,
		Generation: at.task.Generation,
		LeaseID:    at.task.LeaseID,
		RequestID:  completeRequestID(at.task.TaskID, at.task.Generation),
		Category:   outcome.Category,
		Output:     outcome.Output,
		Message:    outcome.Message,
	}
	b := newBackoff(r.cfg.PollBackoff, r.cfg.MaxBackoff)
	for {
		r.mu.Lock()
		lost = at.leaseLost
		r.mu.Unlock()
		if r.lifeCtx.Err() != nil || lost {
			return
		}
		resp, err := r.client.Complete(at.scope.bind(r.lifeCtx), req)
		if err == nil && resp.Confirmed {
			if at.scope != nil {
				switch outcome.Category {
				case categoryOK:
					at.scope.result = "completed"
				case categoryCancelled:
					at.scope.result = "cancelled"
				case categoryReviewRequired:
					at.scope.result = "retry_scheduled"
				}
			}
			if resp.Released && outcome.Category != categoryReviewRequired && r.cfg.Evidence != nil {
				cctx, ccancel := r.detachedCtx(at)
				if cerr := r.cfg.Evidence.Confirm(cctx, at.task.Destination, at.task.TaskID); cerr != nil {
					r.log("evidence confirm failed for task %s: %v", at.task.TaskID, cerr)
				}
				ccancel()
			}
			return
		}
		if r.lifeCtx.Err() != nil {
			return
		}
		if err != nil {
			if !Retryable(err) {
				r.log("complete rejected for task %s: %v", at.task.TaskID, err)
				return
			}
			r.log("complete retry for task %s: %v", at.task.TaskID, err)
		} else {
			r.log("complete not confirmed for task %s; retrying", at.task.TaskID)
		}
		if !sleepCtx(r.lifeCtx, b.next(r.random)) {
			return
		}
	}
}

func (r *Runtime) detachedCtx(at *activeTask) (context.Context, context.CancelFunc) {
	return context.WithTimeout(at.scope.bind(context.WithoutCancel(r.lifeCtx)), evidenceCallTimeout)
}

func completeRequestID(taskID string, generation int64) string {
	return "complete-" + taskID + "-" + strconv.FormatInt(generation, 10)
}

func normalizeOutcome(o Outcome) Outcome {
	switch o.Category {
	case categoryOK, categoryError, categoryCrash, categoryCancelled, categoryReviewRequired:
		return o
	}
	return Outcome{Category: categoryCrash, Message: "handler returned an invalid outcome category"}
}

// inputFingerprint hashes the frozen task identity and input so that a
// re-claimed task with different input never reuses stale evidence.
func inputFingerprint(task ClaimedTask) string {
	payload := struct {
		Destination string    `json:"destination"`
		Input       TaskInput `json:"input"`
	}{Destination: task.Destination, Input: task.Input}
	data, err := json.Marshal(payload)
	if err != nil {
		data = []byte(task.Destination + "|" + task.TaskID)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// ---------- heartbeat ----------

func (r *Runtime) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(r.cfg.LeaseRenewEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.heartbeatOnce(ctx)
		}
	}
}

func (r *Runtime) heartbeatOnce(ctx context.Context) {
	r.mu.Lock()
	if len(r.active) == 0 {
		r.mu.Unlock()
		return
	}
	items := make([]HeartbeatItem, 0, len(r.active))
	generations := make(map[string]int64, len(r.active))
	scopes := make(map[string]*scope, len(r.active))
	for _, at := range r.active {
		if r.cfg.Recover != nil && !at.started {
			continue
		}
		generations[at.task.TaskID] = at.task.Generation
		scopes[at.task.TaskID] = at.scope
		items = append(items, HeartbeatItem{
			TaskID:     at.task.TaskID,
			Generation: at.task.Generation,
			LeaseID:    at.task.LeaseID,
			Progress:   at.progress,
		})
	}
	r.mu.Unlock()
	sort.Slice(items, func(i, j int) bool { return items[i].TaskID < items[j].TaskID })

	for start := 0; start < len(items); {
		end := min(start+r.heartbeatBatch, len(items))
		resp, err := r.renew(ctx, items[start:end], scopes)
		// A batch rejection renews nothing. Retry the same prefix and
		// keep the smaller limit for the rest of this runtime.
		if size := end - start; size > 1 && IsCode(err, "capacity_exceeded") && !Retryable(err) {
			r.heartbeatBatch = size / 2
			continue
		}
		start = end
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			r.log("heartbeat failed: %v", err)
			continue
		}
		for _, res := range resp.Results {
			r.applyHeartbeatResult(res, generations[res.TaskID])
		}
	}
}

func (r *Runtime) applyHeartbeatResult(res HeartbeatResult, generation int64) {
	r.mu.Lock()
	at := r.active[res.TaskID]
	if at == nil || at.task.Generation != generation || at.leaseLost {
		r.mu.Unlock()
		return
	}
	var cancel context.CancelFunc
	lostLease := false
	switch {
	case r.cfg.Recover != nil && res.OK:
		if res.Cancelled {
			at.requestCancel()
		}
		if res.LeaseExpiresAt != nil && (at.expiry == nil || res.LeaseExpiresAt.After(at.task.LeaseExpiresAt)) {
			at.task.LeaseExpiresAt = *res.LeaseExpiresAt
			r.armExpiry(at)
		}
	case r.cfg.Recover == nil && (res.Cancelled || res.Code == "cancelled"):
		at.requestCancel()
		cancel = at.cancel
	case !res.OK:
		at.leaseLost = true
		lostLease = true
		cancel = at.cancel
	default:
		if res.LeaseExpiresAt != nil {
			at.task.LeaseExpiresAt = *res.LeaseExpiresAt
		}
	}
	r.mu.Unlock()
	if cancel != nil {
		if lostLease {
			r.log("task %s lost its lease (%s); cancelling execution", res.TaskID, res.Code)
		} else {
			r.log("task %s cancellation requested; propagating to handler", res.TaskID)
		}
		cancel()
	}
}

// ---------- management operations ----------

func (r *Runtime) operationsLoop(ctx context.Context) {
	b := newBackoff(r.cfg.PollBackoff, r.cfg.MaxBackoff)
	retryReqID := ""
	for {
		if ctx.Err() != nil {
			return
		}
		reqID := retryReqID
		if reqID == "" {
			reqID = newRequestID("op")
		}
		req := OperationClaimRequest{
			InstanceID: r.cfg.InstanceID,
			RequestID:  reqID,
			WaitMs:     r.cfg.PollWait.Milliseconds(),
		}
		resp, err := r.client.ClaimOperation(ctx, req)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if Retryable(err) {
				retryReqID = reqID
			} else {
				retryReqID = ""
			}
			r.log("operation claim failed: %v", err)
			if !sleepCtx(ctx, b.next(r.random)) {
				return
			}
			continue
		}
		retryReqID = ""
		if resp.Operation == nil {
			if !sleepCtx(ctx, b.next(r.random)) {
				return
			}
			continue
		}
		b.reset()
		op := *resp.Operation
		r.opsWG.Add(1)
		go r.runOperation(op)
	}
}

func (r *Runtime) runOperation(op Operation) {
	defer r.opsWG.Done()
	s := r.begin(Work{Kind: "operation", ID: op.OperationID, Attempt: 1})
	defer s.finish()
	opCtx, cancel := context.WithCancel(s.bind(r.lifeCtx))
	defer cancel()
	result := r.invokeDiscover(opCtx, op)
	result.InstanceID = r.cfg.InstanceID
	if result.Status != "succeeded" && result.Status != "failed" {
		result.Status = "failed"
	}
	if r.lifeCtx.Err() != nil {
		return
	}
	b := newBackoff(r.cfg.PollBackoff, r.cfg.MaxBackoff)
	for {
		if r.lifeCtx.Err() != nil {
			return
		}
		_, err := r.client.CompleteOperation(s.bind(r.lifeCtx), op.OperationID, result)
		if err == nil {
			if result.Status == "succeeded" {
				s.result = "completed"
			}
			return
		}
		if r.lifeCtx.Err() != nil {
			return
		}
		if !Retryable(err) {
			r.log("operation %s result rejected: %v", op.OperationID, err)
			return
		}
		r.log("operation %s result retry: %v", op.OperationID, err)
		if !sleepCtx(r.lifeCtx, b.next(r.random)) {
			return
		}
	}
}

func (r *Runtime) invokeDiscover(ctx context.Context, op Operation) (res OperationResult) {
	defer func() {
		if p := recover(); p != nil {
			r.log("discover panic for operation %s", op.OperationID)
			res = OperationResult{Status: "failed", Error: "discover handler panic"}
		}
	}()
	return r.handler.Discover(ctx, op)
}

// ---------- helpers ----------

func (r *Runtime) log(format string, args ...any) {
	if r.logf == nil {
		return
	}
	all := make([]any, 0, len(args)+1)
	all = append(all, r.now().UTC().Format(time.RFC3339Nano))
	all = append(all, args...)
	r.logf("%s mcpworker: "+format, all...)
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
