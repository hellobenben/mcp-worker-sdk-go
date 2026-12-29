package mcpworker

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeEvidenceStore struct {
	mu           sync.Mutex
	events       []string
	beginRec     EvidenceRecord
	beginErr     error
	finishErr    error
	confirmErr   error
	fingerprints map[string]string
	finished     []Outcome
	confirms     int
	onEvent      func(string)
}

func (s *fakeEvidenceStore) addEvent(name string) {
	s.events = append(s.events, name)
	if s.onEvent != nil {
		s.onEvent(name)
	}
}

func (s *fakeEvidenceStore) Begin(ctx context.Context, destination, taskID, fingerprint string) (EvidenceRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.addEvent("begin")
	if s.fingerprints == nil {
		s.fingerprints = map[string]string{}
	}
	s.fingerprints[destination+"/"+taskID] = fingerprint
	return s.beginRec, s.beginErr
}

func (s *fakeEvidenceStore) Finish(ctx context.Context, destination, taskID string, outcome Outcome) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.addEvent("finish")
	s.finished = append(s.finished, outcome)
	return s.finishErr
}

func (s *fakeEvidenceStore) Confirm(ctx context.Context, destination, taskID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.addEvent("confirm")
	s.confirms++
	return s.confirmErr
}

func (s *fakeEvidenceStore) confirmCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.confirms
}

func (s *fakeEvidenceStore) eventsLog() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.events...)
}

func (s *fakeEvidenceStore) fingerprint(destination, taskID string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fingerprints[destination+"/"+taskID]
}

type eventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *eventLog) add(e string) {
	l.mu.Lock()
	l.events = append(l.events, e)
	l.mu.Unlock()
}

func (l *eventLog) list() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

// setupSingleTask configures a gateway that hands out exactly one task.
func setupSingleTask(gw *stubGateway, task ClaimedTask) {
	gw.setConfig(func(since int64) (int, any) {
		return 200, fullConfig(7, destConfig("a", 7))
	})
	var once sync.Once
	gw.setClaim(func(req ClaimRequest) (int, any) {
		var items []ClaimedTask
		once.Do(func() { items = []ClaimedTask{task} })
		return 200, ClaimResponse{Items: items}
	})
}

func TestRuntimeShutdownWithInFlightAndUnconfirmed(t *testing.T) {
	t.Run("in-flight completes, unconfirmed retries until deadline", func(t *testing.T) {
		gw := newStubGateway(t)
		gw.setConfig(func(since int64) (int, any) {
			return 200, fullConfig(7, destConfig("a", 7))
		})
		var claimMu sync.Mutex
		delivered := 0
		gw.setClaim(func(req ClaimRequest) (int, any) {
			claimMu.Lock()
			defer claimMu.Unlock()
			delivered++
			switch delivered {
			case 1:
				return 200, ClaimResponse{Items: []ClaimedTask{makeTask("task-a", "a", 7)}}
			case 2:
				return 200, ClaimResponse{Items: []ClaimedTask{makeTask("task-b", "a", 7)}}
			}
			return 200, ClaimResponse{Items: []ClaimedTask{}}
		})
		aStarted := make(chan struct{})
		bStarted := make(chan struct{})
		releaseA := make(chan struct{})
		handler := &testHandler{}
		handler.handleFn = func(ctx context.Context, job Job) Outcome {
			switch job.TaskID {
			case "task-a":
				close(aStarted)
				select {
				case <-releaseA:
					return Outcome{Category: "ok", Message: "a done"}
				case <-ctx.Done():
					return Outcome{Category: "review_required", Message: "a cancelled"}
				}
			case "task-b":
				close(bStarted)
				return Outcome{Category: "ok", Message: "b done"}
			}
			return Outcome{Category: "ok"}
		}
		var completeMu sync.Mutex
		var aCompletions []CompleteRequest
		var bCompletions []CompleteRequest
		bAttempted := make(chan struct{})
		var bOnce sync.Once
		gw.setComplete(func(req CompleteRequest) (int, any) {
			completeMu.Lock()
			defer completeMu.Unlock()
			if req.TaskID == "task-b" {
				bCompletions = append(bCompletions, req)
				bOnce.Do(func() { close(bAttempted) })
				return 503, apiErrorBody("internal", "temporary", req.RequestID)
			}
			aCompletions = append(aCompletions, req)
			return 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: true}
		})
		r, _ := newTestRuntime(t, gw, handler, func(cfg *RuntimeConfig) {
			cfg.Concurrency = 2
			cfg.ShutdownTimeout = 250 * time.Millisecond
		})
		run := startRun(t, r)
		waitCh(t, 2*time.Second, aStarted, "task-a started")
		waitCh(t, 2*time.Second, bStarted, "task-b started")
		waitCh(t, 2*time.Second, bAttempted, "task-b completion attempted")

		claimsBeforeShutdown := len(gw.requestsFor("/claim"))
		start := time.Now()
		run.cancel()
		// While task-a is still running, give the runtime a moment to make
		// sure it does not claim new work after shutdown starts.
		time.Sleep(30 * time.Millisecond)
		if n := len(gw.requestsFor("/claim")); n > claimsBeforeShutdown {
			t.Errorf("claimed new work after shutdown: %d -> %d", claimsBeforeShutdown, n)
		}
		close(releaseA)
		if err := run.wait(t, 2*time.Second); err != nil {
			t.Fatalf("Run returned %v, want nil", err)
		}
		elapsed := time.Since(start)
		if elapsed > 2*time.Second {
			t.Errorf("shutdown took too long: %v", elapsed)
		}

		completeMu.Lock()
		defer completeMu.Unlock()
		if len(aCompletions) != 1 || aCompletions[0].Category != "ok" || aCompletions[0].Message != "a done" {
			t.Errorf("task-a completions = %+v", aCompletions)
		}
		if len(bCompletions) < 2 {
			t.Errorf("task-b completion attempts = %d, want retries before shutdown deadline", len(bCompletions))
		}
		for i := 1; i < len(bCompletions); i++ {
			if bCompletions[i].RequestID != bCompletions[0].RequestID || bCompletions[i].Message != bCompletions[0].Message || bCompletions[i].Category != bCompletions[0].Category {
				t.Errorf("task-b retry %d changed content: %+v vs %+v", i, bCompletions[i], bCompletions[0])
			}
		}
		if jobs := handler.handledJobs(); len(jobs) != 2 {
			t.Errorf("Handle called %d times, want 2 (no business re-execution)", len(jobs))
		}
	})

	t.Run("handler still running at deadline is cancelled without submission", func(t *testing.T) {
		gw := newStubGateway(t)
		setupSingleTask(gw, makeTask("task-1", "a", 7))
		started := make(chan struct{})
		handlerDone := make(chan struct{})
		var observedCancel atomic.Bool
		handler := &testHandler{}
		handler.handleFn = func(ctx context.Context, job Job) Outcome {
			close(started)
			<-ctx.Done()
			observedCancel.Store(true)
			close(handlerDone)
			return Outcome{Category: "review_required", Message: "late"}
		}
		store := &fakeEvidenceStore{}
		r, _ := newTestRuntime(t, gw, handler, func(cfg *RuntimeConfig) {
			cfg.ShutdownTimeout = 80 * time.Millisecond
			cfg.Evidence = store
		})
		run := startRun(t, r)
		waitCh(t, 2*time.Second, started, "handler started")
		start := time.Now()
		run.cancel()
		if err := run.wait(t, 2*time.Second); err != nil {
			t.Fatalf("Run returned %v", err)
		}
		if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
			t.Errorf("shutdown exceeded bound: %v", elapsed)
		}
		waitCh(t, 2*time.Second, handlerDone, "handler context cancelled at shutdown deadline")
		if !observedCancel.Load() {
			t.Error("handler did not observe cancellation")
		}
		time.Sleep(30 * time.Millisecond)
		if n := len(gw.requestsFor("/complete")); n != 0 {
			t.Errorf("Complete called %d times after shutdown deadline", n)
		}
		if n := len(store.finished); n != 0 {
			t.Errorf("evidence Finish called %d times after shutdown deadline", n)
		}
	})
}

func TestRuntimeEvidenceStore(t *testing.T) {
	t.Run("new phase runs full lifecycle in order", func(t *testing.T) {
		gw := newStubGateway(t)
		task := makeTask("task-1", "a", 7)
		setupSingleTask(gw, task)
		log := &eventLog{}
		store := &fakeEvidenceStore{onEvent: log.add}
		handler := &testHandler{}
		handler.handleFn = func(ctx context.Context, job Job) Outcome {
			log.add("handle")
			return Outcome{Category: "ok", Output: json.RawMessage(`{"result":"value"}`), Message: "done"}
		}
		gw.setComplete(func(req CompleteRequest) (int, any) {
			log.add("complete")
			return 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: true}
		})
		r, _ := newTestRuntime(t, gw, handler, func(cfg *RuntimeConfig) { cfg.Evidence = store })
		run := startRun(t, r)
		defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()

		waitFor(t, 2*time.Second, func() bool { return store.confirmCount() == 1 }, "evidence confirmed")
		got := strings.Join(log.list(), ",")
		if got != "begin,handle,finish,complete,confirm" {
			t.Errorf("lifecycle order = %s", got)
		}
		if fp := store.fingerprint("a", "task-1"); len(fp) != 64 {
			t.Errorf("fingerprint = %q, want sha256 hex", fp)
		}
		store.mu.Lock()
		finished := append([]Outcome(nil), store.finished...)
		store.mu.Unlock()
		if len(finished) != 1 || finished[0].Category != "ok" || finished[0].Message != "done" || string(finished[0].Output) != `{"result":"value"}` {
			t.Errorf("finished outcome = %+v", finished)
		}
	})

	t.Run("done phase resubmits stored outcome without Handle", func(t *testing.T) {
		gw := newStubGateway(t)
		setupSingleTask(gw, makeTask("task-1", "a", 7))
		stored := Outcome{Category: "ok", Output: json.RawMessage(`{"stored":true}`), Message: "from evidence"}
		store := &fakeEvidenceStore{beginRec: EvidenceRecord{Phase: EvidenceDone, Outcome: &stored}}
		handler := &testHandler{}
		var completeMu sync.Mutex
		var completions []CompleteRequest
		gw.setComplete(func(req CompleteRequest) (int, any) {
			completeMu.Lock()
			completions = append(completions, req)
			completeMu.Unlock()
			return 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: true}
		})
		r, _ := newTestRuntime(t, gw, handler, func(cfg *RuntimeConfig) { cfg.Evidence = store })
		run := startRun(t, r)
		defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()

		waitFor(t, 2*time.Second, func() bool { return store.confirmCount() == 1 }, "done evidence confirmed")
		if jobs := handler.handledJobs(); len(jobs) != 0 {
			t.Errorf("Handle called for Done evidence: %+v", jobs)
		}
		completeMu.Lock()
		defer completeMu.Unlock()
		if len(completions) != 1 {
			t.Fatalf("completions = %d", len(completions))
		}
		c := completions[0]
		if c.Category != "ok" || c.Message != "from evidence" || string(c.Output) != `{"stored":true}` {
			t.Errorf("completion = %+v (output %s)", c, c.Output)
		}
		if events := strings.Join(store.eventsLog(), ","); events != "begin,confirm" {
			t.Errorf("evidence events = %s, want begin,confirm", events)
		}
	})

	t.Run("started phase submits review_required without Handle", func(t *testing.T) {
		gw := newStubGateway(t)
		setupSingleTask(gw, makeTask("task-1", "a", 7))
		store := &fakeEvidenceStore{beginRec: EvidenceRecord{Phase: EvidenceStarted, Message: "previous attempt started"}}
		handler := &testHandler{}
		var completeMu sync.Mutex
		var completions []CompleteRequest
		gw.setComplete(func(req CompleteRequest) (int, any) {
			completeMu.Lock()
			completions = append(completions, req)
			completeMu.Unlock()
			return 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: false}
		})
		r, _ := newTestRuntime(t, gw, handler, func(cfg *RuntimeConfig) { cfg.Evidence = store })
		run := startRun(t, r)
		defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()

		waitFor(t, 2*time.Second, func() bool {
			completeMu.Lock()
			defer completeMu.Unlock()
			return len(completions) == 1
		}, "review_required submitted")
		if jobs := handler.handledJobs(); len(jobs) != 0 {
			t.Errorf("Handle called for Started evidence: %+v", jobs)
		}
		completeMu.Lock()
		if completions[0].Category != "review_required" {
			t.Errorf("category = %q, want review_required", completions[0].Category)
		}
		completeMu.Unlock()
		time.Sleep(20 * time.Millisecond)
		if store.confirmCount() != 0 {
			t.Errorf("Confirm must not clear Started evidence while result is under review")
		}
	})

	t.Run("conflict phase submits crash without Handle", func(t *testing.T) {
		gw := newStubGateway(t)
		setupSingleTask(gw, makeTask("task-1", "a", 7))
		store := &fakeEvidenceStore{beginRec: EvidenceRecord{Phase: EvidenceConflict}}
		handler := &testHandler{}
		var completeMu sync.Mutex
		var completions []CompleteRequest
		gw.setComplete(func(req CompleteRequest) (int, any) {
			completeMu.Lock()
			completions = append(completions, req)
			completeMu.Unlock()
			return 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: true}
		})
		r, _ := newTestRuntime(t, gw, handler, func(cfg *RuntimeConfig) { cfg.Evidence = store })
		run := startRun(t, r)
		defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()

		waitFor(t, 2*time.Second, func() bool { return store.confirmCount() == 1 }, "conflict task completed")
		if jobs := handler.handledJobs(); len(jobs) != 0 {
			t.Errorf("Handle called for Conflict evidence: %+v", jobs)
		}
		completeMu.Lock()
		defer completeMu.Unlock()
		if len(completions) != 1 || completions[0].Category != "crash" {
			t.Errorf("completions = %+v", completions)
		}
	})

	t.Run("begin error submits crash without Handle", func(t *testing.T) {
		gw := newStubGateway(t)
		setupSingleTask(gw, makeTask("task-1", "a", 7))
		store := &fakeEvidenceStore{beginErr: errors.New("db down")}
		handler := &testHandler{}
		var completeMu sync.Mutex
		var completions []CompleteRequest
		gw.setComplete(func(req CompleteRequest) (int, any) {
			completeMu.Lock()
			completions = append(completions, req)
			completeMu.Unlock()
			return 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: true}
		})
		r, _ := newTestRuntime(t, gw, handler, func(cfg *RuntimeConfig) { cfg.Evidence = store })
		run := startRun(t, r)
		defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()

		waitFor(t, 2*time.Second, func() bool {
			completeMu.Lock()
			defer completeMu.Unlock()
			return len(completions) == 1
		}, "crash submitted after Begin error")
		if jobs := handler.handledJobs(); len(jobs) != 0 {
			t.Errorf("Handle called despite Begin error: %+v", jobs)
		}
		completeMu.Lock()
		if completions[0].Category != "crash" {
			t.Errorf("category = %q, want crash", completions[0].Category)
		}
		completeMu.Unlock()
	})

	t.Run("finish error retains occupancy for review", func(t *testing.T) {
		gw := newStubGateway(t)
		setupSingleTask(gw, makeTask("task-1", "a", 7))
		store := &fakeEvidenceStore{finishErr: errors.New("disk full")}
		handler := &testHandler{}
		var completeMu sync.Mutex
		var completions []CompleteRequest
		gw.setComplete(func(req CompleteRequest) (int, any) {
			completeMu.Lock()
			completions = append(completions, req)
			completeMu.Unlock()
			return 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: true}
		})
		r, _ := newTestRuntime(t, gw, handler, func(cfg *RuntimeConfig) { cfg.Evidence = store })
		run := startRun(t, r)
		defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()

		waitFor(t, 2*time.Second, func() bool {
			completeMu.Lock()
			defer completeMu.Unlock()
			return len(completions) == 1
		}, "review submitted after Finish error")
		completeMu.Lock()
		if completions[0].Category != "review_required" || len(completions[0].Output) > 0 {
			t.Errorf("unfinished evidence must retain occupancy: %+v", completions[0])
		}
		completeMu.Unlock()
		if len(handler.handledJobs()) != 1 {
			t.Errorf("Handle calls = %d, want 1", len(handler.handledJobs()))
		}
	})
}

func TestRuntimeOperationsClaimDiscoverComplete(t *testing.T) {
	t.Run("claim discover complete", func(t *testing.T) {
		gw := newStubGateway(t)
		gw.setConfig(func(since int64) (int, any) {
			return 200, fullConfig(7, destConfig("a", 7))
		})
		var opClaimMu sync.Mutex
		delivered := false
		gw.setOpClaim(func(req OperationClaimRequest) (int, any) {
			opClaimMu.Lock()
			defer opClaimMu.Unlock()
			if delivered {
				return 200, OperationClaimResponse{Operation: nil}
			}
			delivered = true
			return 200, OperationClaimResponse{Operation: &Operation{
				OperationID: "op-1", Kind: "sync", SourceID: "s1", Destination: "cinema-http",
				SourceRevision: 3, RequestSeq: 2,
				Source: SourceConfig{Kind: "openapi", Namespace: "cinema", FetchURL: "https://docs.example.test/openapi.json", BaseURL: "https://api.example.test"},
			}}
		})
		var resultMu sync.Mutex
		var results []OperationResult
		gw.setOpResult(func(opID string, res OperationResult) (int, any) {
			resultMu.Lock()
			results = append(results, res)
			resultMu.Unlock()
			return 200, OperationResultResponse{OperationID: opID, Status: res.Status, Diff: OperationDiff{Added: 1}}
		})
		handler := &testHandler{}
		handler.discoverFn = func(ctx context.Context, op Operation) OperationResult {
			return OperationResult{
				Status:  "succeeded",
				Catalog: &OperationCatalog{Tools: []ToolMapping{{Name: "cinema_getUser", UpstreamName: "getUser"}}},
				Summary: json.RawMessage(`{"probe":true}`),
			}
		}
		r, _ := newTestRuntime(t, gw, handler, nil)
		run := startRun(t, r)
		defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()

		waitFor(t, 2*time.Second, func() bool {
			resultMu.Lock()
			defer resultMu.Unlock()
			return len(results) == 1
		}, "operation result submitted")
		handler.mu.Lock()
		discovered := append([]Operation(nil), handler.discovered...)
		handler.mu.Unlock()
		if len(discovered) != 1 || discovered[0].OperationID != "op-1" || discovered[0].Kind != "sync" {
			t.Errorf("discovered = %+v", discovered)
		}
		resultMu.Lock()
		res := results[0]
		resultMu.Unlock()
		if res.InstanceID != "worker-a" || res.Status != "succeeded" || res.Catalog == nil || len(res.Catalog.Tools) != 1 || string(res.Summary) != `{"probe":true}` {
			t.Errorf("operation result = %+v", res)
		}
		if reqs := gw.requestsFor("/operations/op-1/result"); len(reqs) != 1 {
			t.Errorf("operation result requests = %d", len(reqs))
		}
		opClaims := gw.requestsFor("/operations/claim")
		if len(opClaims) == 0 || !strings.Contains(string(opClaims[0].body), `"waitMs":20`) {
			t.Errorf("operation claim body = %s", opClaims[0].body)
		}
	})

	t.Run("failed discover result is forwarded", func(t *testing.T) {
		gw := newStubGateway(t)
		gw.setConfig(func(since int64) (int, any) {
			return 200, fullConfig(7, destConfig("a", 7))
		})
		var opOnce sync.Once
		gw.setOpClaim(func(req OperationClaimRequest) (int, any) {
			var op *Operation
			opOnce.Do(func() { op = &Operation{OperationID: "op-fail", Kind: "probe", Destination: "a"} })
			return 200, OperationClaimResponse{Operation: op}
		})
		var resultMu sync.Mutex
		var results []OperationResult
		gw.setOpResult(func(opID string, res OperationResult) (int, any) {
			resultMu.Lock()
			results = append(results, res)
			resultMu.Unlock()
			return 200, OperationResultResponse{OperationID: opID, Status: res.Status}
		})
		handler := &testHandler{}
		handler.discoverFn = func(ctx context.Context, op Operation) OperationResult {
			return OperationResult{Status: "failed", Error: "upstream unreachable"}
		}
		r, _ := newTestRuntime(t, gw, handler, nil)
		run := startRun(t, r)
		defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()
		waitFor(t, 2*time.Second, func() bool {
			resultMu.Lock()
			defer resultMu.Unlock()
			return len(results) == 1
		}, "failed operation result submitted")
		resultMu.Lock()
		defer resultMu.Unlock()
		if results[0].Status != "failed" || results[0].Error != "upstream unreachable" || results[0].InstanceID != "worker-a" {
			t.Errorf("result = %+v", results[0])
		}
	})

	t.Run("slow discover does not block task claiming", func(t *testing.T) {
		gw := newStubGateway(t)
		gw.setConfig(func(since int64) (int, any) {
			return 200, fullConfig(7, destConfig("a", 7))
		})
		var opOnce sync.Once
		gw.setOpClaim(func(req OperationClaimRequest) (int, any) {
			var op *Operation
			opOnce.Do(func() { op = &Operation{OperationID: "op-slow", Kind: "sync", Destination: "a"} })
			return 200, OperationClaimResponse{Operation: op}
		})
		var taskOnce sync.Once
		gw.setClaim(func(req ClaimRequest) (int, any) {
			var items []ClaimedTask
			taskOnce.Do(func() { items = []ClaimedTask{makeTask("task-1", "a", 7)} })
			return 200, ClaimResponse{Items: items}
		})
		discoverStarted := make(chan struct{})
		releaseDiscover := make(chan struct{})
		handler := &testHandler{}
		handler.discoverFn = func(ctx context.Context, op Operation) OperationResult {
			close(discoverStarted)
			select {
			case <-releaseDiscover:
			case <-ctx.Done():
				return OperationResult{Status: "failed", Error: "cancelled"}
			}
			return OperationResult{Status: "succeeded"}
		}
		var resultMu sync.Mutex
		var opResults int
		gw.setOpResult(func(opID string, res OperationResult) (int, any) {
			resultMu.Lock()
			opResults++
			resultMu.Unlock()
			return 200, OperationResultResponse{OperationID: opID, Status: res.Status}
		})
		var completeMu sync.Mutex
		var completed []string
		gw.setComplete(func(req CompleteRequest) (int, any) {
			completeMu.Lock()
			completed = append(completed, req.TaskID)
			completeMu.Unlock()
			return 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: true}
		})
		r, _ := newTestRuntime(t, gw, handler, nil)
		run := startRun(t, r)
		defer func() {
			select {
			case <-releaseDiscover:
			default:
				close(releaseDiscover)
			}
			run.cancel()
			_ = run.wait(t, 2*time.Second)
		}()
		waitCh(t, 2*time.Second, discoverStarted, "discover started")
		waitFor(t, 2*time.Second, func() bool {
			completeMu.Lock()
			defer completeMu.Unlock()
			return len(completed) == 1
		}, "task completed while Discover is blocked")
		resultMu.Lock()
		if opResults != 0 {
			t.Errorf("operation result submitted while Discover still running")
		}
		resultMu.Unlock()
		close(releaseDiscover)
		waitFor(t, 2*time.Second, func() bool {
			resultMu.Lock()
			defer resultMu.Unlock()
			return opResults == 1
		}, "operation result submitted after release")
	})

	t.Run("discover panic reported as failed", func(t *testing.T) {
		gw := newStubGateway(t)
		gw.setConfig(func(since int64) (int, any) {
			return 200, fullConfig(7, destConfig("a", 7))
		})
		var opOnce sync.Once
		gw.setOpClaim(func(req OperationClaimRequest) (int, any) {
			var op *Operation
			opOnce.Do(func() { op = &Operation{OperationID: "op-panic", Kind: "probe"} })
			return 200, OperationClaimResponse{Operation: op}
		})
		var resultMu sync.Mutex
		var results []OperationResult
		gw.setOpResult(func(opID string, res OperationResult) (int, any) {
			resultMu.Lock()
			results = append(results, res)
			resultMu.Unlock()
			return 200, OperationResultResponse{OperationID: opID, Status: res.Status}
		})
		handler := &testHandler{}
		handler.discoverFn = func(ctx context.Context, op Operation) OperationResult {
			panic("discover exploded")
		}
		r, _ := newTestRuntime(t, gw, handler, nil)
		run := startRun(t, r)
		defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()
		waitFor(t, 2*time.Second, func() bool {
			resultMu.Lock()
			defer resultMu.Unlock()
			return len(results) == 1
		}, "panicking discover reported")
		resultMu.Lock()
		defer resultMu.Unlock()
		if results[0].Status != "failed" || results[0].InstanceID != "worker-a" {
			t.Errorf("result = %+v", results[0])
		}
	})
}

func TestRuntimeClaimRetryRequestIDs(t *testing.T) {
	gw := newStubGateway(t)
	gw.setConfig(func(since int64) (int, any) {
		return 200, fullConfig(7, destConfig("a", 7))
	})
	var mu sync.Mutex
	var claims []ClaimRequest
	gw.setClaim(func(req ClaimRequest) (int, any) {
		mu.Lock()
		defer mu.Unlock()
		claims = append(claims, req)
		switch len(claims) {
		case 1:
			return 503, apiErrorBody("internal", "temporary", req.RequestID)
		case 2:
			return 200, ClaimResponse{Items: []ClaimedTask{}}
		case 3:
			return 400, apiErrorBody("invalid_request", "bad request", req.RequestID)
		}
		return 200, ClaimResponse{Items: []ClaimedTask{}}
	})
	handler := &testHandler{}
	r, _ := newTestRuntime(t, gw, handler, nil)
	run := startRun(t, r)
	defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()

	waitFor(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(claims) >= 4
	}, "four claim attempts")
	mu.Lock()
	got := append([]ClaimRequest(nil), claims...)
	mu.Unlock()
	if got[0].RequestID != got[1].RequestID {
		t.Errorf("retryable claim error should replay same requestId: %q vs %q", got[0].RequestID, got[1].RequestID)
	}
	if got[2].RequestID == got[1].RequestID {
		t.Errorf("claim after success should use a new requestId: %q", got[2].RequestID)
	}
	if got[3].RequestID == got[2].RequestID {
		t.Errorf("claim after non-retryable 400 should use a new requestId: %q", got[3].RequestID)
	}
	for i, rec := range gw.requestsFor("/claim") {
		var body ClaimRequest
		_ = json.Unmarshal(rec.body, &body)
		if rec.header.Get("X-Request-ID") != body.RequestID {
			t.Errorf("claim %d X-Request-ID %q != body requestId %q", i, rec.header.Get("X-Request-ID"), body.RequestID)
		}
	}
}

func TestBackoffJitterAndCap(t *testing.T) {
	b := newBackoff(100*time.Millisecond, 500*time.Millisecond)
	seq := []float64{0, 0.5, 1 - 1e-9, 0.5, 0}
	i := 0
	rnd := func() float64 {
		v := seq[i]
		i++
		return v
	}
	// Base progression: 100ms, 200ms, 400ms, 500ms, 500ms (capped).
	want := []time.Duration{
		50 * time.Millisecond,  // 100 * 0.5
		150 * time.Millisecond, // 200 * 0.75
		400 * time.Millisecond, // 400 * ~1.0
		375 * time.Millisecond, // 500 * 0.75
		250 * time.Millisecond, // 500 * 0.5
	}
	for idx, w := range want {
		got := b.next(rnd)
		if diff := got - w; diff < -time.Millisecond || diff > time.Millisecond {
			t.Errorf("next #%d = %v, want %v", idx, got, w)
		}
	}
	b.reset()
	if got := b.next(func() float64 { return 0 }); got != 50*time.Millisecond {
		t.Errorf("after reset next = %v, want 50ms", got)
	}
	// Random values outside [0,1) are clamped.
	if got := b.next(func() float64 { return 2.5 }); got > 200*time.Millisecond {
		t.Errorf("out-of-range random not clamped: %v", got)
	}
	if got := b.next(func() float64 { return -1 }); got != 200*time.Millisecond {
		t.Errorf("negative random not clamped: %v", got)
	}
}

func TestRuntimeBackoffUsesRandomJitter(t *testing.T) {
	gw := newStubGateway(t)
	gw.setConfig(func(since int64) (int, any) {
		return 200, fullConfig(7, destConfig("a", 7))
	})
	gw.setClaim(func(req ClaimRequest) (int, any) {
		return 503, apiErrorBody("internal", "temporary", req.RequestID)
	})
	var randomCalls atomic.Int32
	handler := &testHandler{}
	r, _ := newTestRuntime(t, gw, handler, func(cfg *RuntimeConfig) {
		cfg.Random = func() float64 {
			randomCalls.Add(1)
			return 0.25
		}
	})
	run := startRun(t, r)
	defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()

	waitFor(t, 2*time.Second, func() bool { return len(gw.requestsFor("/claim")) >= 4 && randomCalls.Load() >= 3 }, "jittered claim backoff")
	claims := gw.requestsFor("/claim")
	first := ""
	for i, rec := range claims[:4] {
		var body ClaimRequest
		_ = json.Unmarshal(rec.body, &body)
		if i == 0 {
			first = body.RequestID
		} else if body.RequestID != first {
			t.Errorf("retryable claim error %d used new requestId %q (first %q)", i, body.RequestID, first)
		}
	}
}

func TestRuntimeEmptyClaimUsesJitteredBackoff(t *testing.T) {
	gw := newStubGateway(t)
	gw.setConfig(func(since int64) (int, any) {
		return 200, fullConfig(7, destConfig("a", 7))
	})
	gw.setClaim(func(req ClaimRequest) (int, any) {
		return 200, ClaimResponse{Items: []ClaimedTask{}}
	})
	var randomCalls atomic.Int32
	handler := &testHandler{}
	r, _ := newTestRuntime(t, gw, handler, func(cfg *RuntimeConfig) {
		cfg.Random = func() float64 {
			randomCalls.Add(1)
			return 0.5
		}
	})
	run := startRun(t, r)
	defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()
	waitFor(t, 2*time.Second, func() bool { return len(gw.requestsFor("/claim")) >= 3 && randomCalls.Load() >= 2 }, "empty claim backoff")
}

func TestRuntimeLogfNeverLogsSecretsOrInputs(t *testing.T) {
	gw := newStubGateway(t)
	task := makeTask("task-1", "a", 7)
	task.Input.Arguments = json.RawMessage(`{"token":"super-secret-argument-value"}`)
	setupSingleTask(gw, task)
	var hbCalls atomic.Int32
	gw.setHeartbeat(func(req HeartbeatRequest) (int, any) {
		if hbCalls.Add(1) == 1 {
			return 503, apiErrorBody("internal", "temporary", "hb-1")
		}
		exp := time.Now().Add(30 * time.Second)
		results := make([]HeartbeatResult, 0, len(req.Items))
		for _, it := range req.Items {
			results = append(results, HeartbeatResult{TaskID: it.TaskID, OK: true, LeaseExpiresAt: &exp})
		}
		return 200, HeartbeatResponse{Results: results}
	})
	var completeCalls atomic.Int32
	gw.setComplete(func(req CompleteRequest) (int, any) {
		// Heartbeats can run twice before the first completion reaches us.
		// Exercise the completion retry in either scheduling order.
		if completeCalls.Add(1) == 1 || hbCalls.Load() < 2 {
			return 503, apiErrorBody("internal", "temporary", req.RequestID)
		}
		return 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: true}
	})
	handler := &testHandler{}
	handler.handleFn = func(ctx context.Context, job Job) Outcome {
		return Outcome{Category: "ok", Output: json.RawMessage(`{"content":"super-secret-output-value"}`)}
	}
	logs := &logBuffer{}
	r, _ := newTestRuntime(t, gw, handler, func(cfg *RuntimeConfig) { cfg.Logf = logs.Logf })
	run := startRun(t, r)
	defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()

	waitFor(t, 2*time.Second, func() bool {
		recs := gw.requestsFor("/complete")
		out := logs.String()
		return len(recs) >= 2 && completeCalls.Load() == int32(len(recs)) && hbCalls.Load() >= 2 &&
			strings.Contains(out, "complete retry") && strings.Contains(out, "heartbeat failed")
	}, "task completed with retries logged")
	out := logs.String()
	if out == "" {
		t.Fatal("expected runtime logs for retried calls")
	}
	if !strings.Contains(out, "2026-12-25T10:00:00Z") {
		t.Errorf("logs do not use injected clock: %q", out)
	}
	for _, secret := range []string{
		"super-secret-credential-value", "super-secret-argument-value", "super-secret-output-value",
		"test-worker-token", "Bearer ", "Authorization", `"token"`,
	} {
		if strings.Contains(out, secret) {
			t.Errorf("logs leaked %q:\n%s", secret, out)
		}
	}
}

func TestRuntimeHandlerPanicBecomesCrash(t *testing.T) {
	gw := newStubGateway(t)
	setupSingleTask(gw, makeTask("task-1", "a", 7))
	var completeMu sync.Mutex
	var completions []CompleteRequest
	gw.setComplete(func(req CompleteRequest) (int, any) {
		completeMu.Lock()
		completions = append(completions, req)
		completeMu.Unlock()
		return 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: true}
	})
	handler := &testHandler{}
	handler.handleFn = func(ctx context.Context, job Job) Outcome {
		panic("handler exploded")
	}
	r, _ := newTestRuntime(t, gw, handler, nil)
	run := startRun(t, r)
	defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()

	waitFor(t, 2*time.Second, func() bool {
		completeMu.Lock()
		defer completeMu.Unlock()
		return len(completions) == 1
	}, "crash submitted after handler panic")
	completeMu.Lock()
	defer completeMu.Unlock()
	if completions[0].Category != "crash" {
		t.Errorf("category = %q, want crash", completions[0].Category)
	}
	if strings.Contains(completions[0].Message, "handler exploded") {
		t.Errorf("panic value leaked into message: %q", completions[0].Message)
	}
}

func TestRuntimeInvalidOutcomeCategoryNormalized(t *testing.T) {
	gw := newStubGateway(t)
	setupSingleTask(gw, makeTask("task-1", "a", 7))
	var completeMu sync.Mutex
	var completions []CompleteRequest
	gw.setComplete(func(req CompleteRequest) (int, any) {
		completeMu.Lock()
		completions = append(completions, req)
		completeMu.Unlock()
		return 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: true}
	})
	handler := &testHandler{}
	handler.handleFn = func(ctx context.Context, job Job) Outcome {
		return Outcome{Category: "bogus"}
	}
	r, _ := newTestRuntime(t, gw, handler, nil)
	run := startRun(t, r)
	defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()
	waitFor(t, 2*time.Second, func() bool {
		completeMu.Lock()
		defer completeMu.Unlock()
		return len(completions) == 1
	}, "normalized outcome submitted")
	completeMu.Lock()
	defer completeMu.Unlock()
	if completions[0].Category != "crash" {
		t.Errorf("category = %q, want crash", completions[0].Category)
	}
}

func TestClaimRetryPreservesSnapshot(t *testing.T) {
	gw := newStubGateway(t)
	gw.setConfig(func(int64) (int, any) { return 200, fullConfig(1, destConfig("a", 1)) })
	r, _ := newTestRuntime(t, gw, &testHandler{}, nil)
	captures := make(chan ClaimRequest, 2)
	var once sync.Once
	gw.setClaim(func(req ClaimRequest) (int, any) {
		first := false
		once.Do(func() {
			first = true
			r.applyConfigState(fullConfig(2, destConfig("b", 2)), true, []ReadyDestination{{Destination: "b", Revision: 2}})
		})
		select {
		case captures <- req:
		default:
		}
		if first {
			return 503, apiErrorBody("internal", "temporary", req.RequestID)
		}
		return 200, ClaimResponse{Items: []ClaimedTask{}}
	})
	run := startRun(t, r)
	defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()
	waitFor(t, 2*time.Second, func() bool { return len(captures) == 2 }, "claim retry")
	first, second := <-captures, <-captures
	a, _ := json.Marshal(first)
	b, _ := json.Marshal(second)
	assertJSONEqual(t, a, b)
}
