package mcpworker

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewRuntimeValidation(t *testing.T) {
	gw := newStubGateway(t)
	client := gw.client(t)
	handler := &testHandler{}
	if _, err := NewRuntime(RuntimeConfig{Client: nil, InstanceID: "worker-a", Concurrency: 1}, handler); err == nil {
		t.Error("nil client should fail")
	}
	if _, err := NewRuntime(RuntimeConfig{Client: client, InstanceID: "", Concurrency: 1}, handler); err == nil {
		t.Error("empty instance id should fail")
	}
	if _, err := NewRuntime(RuntimeConfig{Client: client, InstanceID: "worker-a", Concurrency: 0}, handler); err == nil {
		t.Error("zero concurrency should fail")
	}
	if _, err := NewRuntime(RuntimeConfig{Client: client, InstanceID: "worker-a", Concurrency: 1}, nil); err == nil {
		t.Error("nil handler should fail")
	}
	if _, err := NewRuntime(RuntimeConfig{Client: client, InstanceID: "worker-a", Concurrency: 1, PollBackoff: -time.Second}, handler); err == nil {
		t.Error("negative duration should fail")
	}
	r, err := NewRuntime(RuntimeConfig{Client: client, InstanceID: "worker-a", Concurrency: 1}, handler)
	if err != nil {
		t.Fatal(err)
	}
	if r.cfg.PollWait != 20*time.Second || r.cfg.PollBackoff != 500*time.Millisecond || r.cfg.MaxBackoff != 30*time.Second ||
		r.cfg.LeaseRenewEvery != 10*time.Second || r.cfg.ConfigRefreshEvery != 5*time.Second || r.cfg.ShutdownTimeout != 15*time.Second {
		t.Errorf("defaults not applied: %+v", r.cfg)
	}
	if r.cfg.Now == nil || r.cfg.Random == nil || r.cfg.Logf == nil {
		t.Errorf("default functions not applied")
	}
}

func TestRuntimeInitialConfigFailureDoesNotClaim(t *testing.T) {
	gw := newStubGateway(t)
	gw.setConfig(func(since int64) (int, any) {
		return 503, apiErrorBody("internal", "unavailable", "cfg-1")
	})
	handler := &testHandler{}
	r, _ := newTestRuntime(t, gw, handler, nil)
	err := r.Run(context.Background())
	if err == nil {
		t.Fatal("Run should fail when initial config fetch fails")
	}
	if len(gw.requestsFor("/claim")) != 0 {
		t.Errorf("claim was called %d times after initial config failure", len(gw.requestsFor("/claim")))
	}
	if len(handler.applySnapshots()) != 0 {
		t.Errorf("ApplyConfig called after initial fetch failure")
	}
}

func TestRuntimeInitialApplyFailureDoesNotClaim(t *testing.T) {
	gw := newStubGateway(t)
	gw.setConfig(func(since int64) (int, any) {
		return 200, fullConfig(7, destConfig("a", 7))
	})
	handler := &testHandler{applyFn: func(context.Context, ConfigSnapshot) ([]ReadyDestination, error) {
		return nil, errors.New("cannot load any destination")
	}}
	r, _ := newTestRuntime(t, gw, handler, nil)
	if err := r.Run(context.Background()); err == nil {
		t.Fatal("Run should fail when no destination loads on initial config")
	}
	if len(gw.requestsFor("/claim")) != 0 {
		t.Errorf("claim was called after initial apply failure")
	}
}

func TestRuntimeInitialFetchHonorsContextCancel(t *testing.T) {
	gw := newStubGateway(t)
	block := make(chan struct{})
	t.Cleanup(func() { close(block) })
	gw.setConfig(func(since int64) (int, any) {
		<-block
		return 200, fullConfig(1)
	})
	r, _ := newTestRuntime(t, gw, &testHandler{}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		waitFor(t, time.Second, func() bool { return len(gw.requestsFor("/config")) > 0 }, "config request")
		cancel()
	}()
	err := r.Run(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
}

func TestRuntimeFullAndIncrementalConfig(t *testing.T) {
	gw := newStubGateway(t)
	fullData := readFixture(t, "config-full.json")
	incData := readFixture(t, "config-incremental.json")
	var fullSnap, incSnap ConfigSnapshot
	_ = json.Unmarshal(fullData, &fullSnap)
	_ = json.Unmarshal(incData, &incSnap)

	var mu sync.Mutex
	var configCalls []int64
	gw.setConfig(func(since int64) (int, any) {
		mu.Lock()
		configCalls = append(configCalls, since)
		mu.Unlock()
		switch since {
		case 0:
			return 200, fullSnap
		case 7:
			return 200, incSnap
		default:
			return 200, ConfigSnapshot{Revision: 8, Destinations: []DestinationConfig{}}
		}
	})
	var readyMu sync.Mutex
	var reports []ReadyReport
	gw.setReady(func(rep ReadyReport) (int, any) {
		readyMu.Lock()
		reports = append(reports, rep)
		readyMu.Unlock()
		return 200, ReadyResponse{Accepted: true, Rejected: []string{}}
	})
	var claimMu sync.Mutex
	var claims []ClaimRequest
	gw.setClaim(func(req ClaimRequest) (int, any) {
		claimMu.Lock()
		claims = append(claims, req)
		claimMu.Unlock()
		return 200, ClaimResponse{Items: []ClaimedTask{}}
	})

	handler := &testHandler{}
	r, _ := newTestRuntime(t, gw, handler, nil)
	run := startRun(t, r)

	waitFor(t, 2*time.Second, func() bool {
		readyMu.Lock()
		defer readyMu.Unlock()
		for _, rep := range reports {
			hasCinema8 := false
			hasRemote5 := false
			for _, d := range rep.Destinations {
				if d.Destination == "cinema-http" && d.Revision == 8 {
					hasCinema8 = true
				}
				if d.Destination == "remote-mcp" && d.Revision == 5 {
					hasRemote5 = true
				}
			}
			if hasCinema8 && hasRemote5 && len(rep.Destinations) == 2 {
				return true
			}
		}
		return false
	}, "ready report with cinema-http rev 8 and remote-mcp rev 5")

	// First report must cover both destinations from the full snapshot.
	readyMu.Lock()
	first := reports[0]
	readyMu.Unlock()
	if first.InstanceID != "worker-a" || len(first.Destinations) != 2 {
		t.Errorf("first ready report = %+v", first)
	}
	if first.Destinations[0].Destination != "cinema-http" || first.Destinations[0].Revision != 7 ||
		first.Destinations[1].Destination != "remote-mcp" || first.Destinations[1].Revision != 5 {
		t.Errorf("first ready destinations = %+v", first.Destinations)
	}

	applies := handler.applySnapshots()
	if len(applies) < 2 {
		t.Fatalf("ApplyConfig calls = %d", len(applies))
	}
	if applies[0].Revision != 7 || len(applies[0].Destinations) != 2 {
		t.Errorf("first ApplyConfig = rev %d, %d dests", applies[0].Revision, len(applies[0].Destinations))
	}
	if applies[1].Revision != 8 || applies[1].FullRequired || len(applies[1].Destinations) != 1 {
		t.Errorf("second ApplyConfig = %+v", applies[1])
	}

	// Incremental refreshes must send since=<last applied revision>.
	mu.Lock()
	calls := append([]int64(nil), configCalls...)
	mu.Unlock()
	if len(calls) < 2 || calls[0] != 0 || calls[1] != 7 {
		t.Errorf("config since calls = %v", calls)
	}

	waitFor(t, 2*time.Second, func() bool {
		claimMu.Lock()
		defer claimMu.Unlock()
		for _, c := range claims {
			if len(c.Destinations) == 2 && c.Destinations[0] == (ReadyDestination{"cinema-http", 8}) &&
				c.Destinations[1] == (ReadyDestination{"remote-mcp", 5}) && c.InstanceID == "worker-a" && c.FreeSlots == 2 {
				return true
			}
		}
		return false
	}, "claim using updated ready revisions")

	run.cancel()
	if err := run.wait(t, 2*time.Second); err != nil {
		t.Errorf("Run returned %v", err)
	}
}

func TestRuntimeGapAndFetchErrorTriggerFullReload(t *testing.T) {
	gw := newStubGateway(t)
	var mu sync.Mutex
	var sinces []int64
	phase := 0
	gw.setConfig(func(since int64) (int, any) {
		mu.Lock()
		defer mu.Unlock()
		sinces = append(sinces, since)
		switch phase {
		case 0:
			// initial full
			phase = 1
			return 200, fullConfig(7, destConfig("a", 7), destConfig("b", 5))
		case 1:
			if since == 7 {
				phase = 2
				// gap: server demands full reload
				return 200, ConfigSnapshot{Revision: 9, FullRequired: true, Destinations: []DestinationConfig{destConfig("a", 9)}}
			}
		case 2:
			if since == 9 {
				phase = 3
				return 503, apiErrorBody("internal", "temporary", "cfg-err")
			}
		case 3:
			// after a fetch error the next request must be a full fetch
			if since == 0 {
				phase = 4
				return 200, fullConfig(10, destConfig("a", 10), destConfig("c", 10))
			}
		}
		return 200, ConfigSnapshot{Revision: since, Destinations: []DestinationConfig{}}
	})
	var readyMu sync.Mutex
	var reports []ReadyReport
	gw.setReady(func(rep ReadyReport) (int, any) {
		readyMu.Lock()
		reports = append(reports, rep)
		readyMu.Unlock()
		return 200, ReadyResponse{Accepted: true, Rejected: []string{}}
	})

	handler := &testHandler{}
	r, _ := newTestRuntime(t, gw, handler, nil)
	run := startRun(t, r)

	hasReady := func(want ...ReadyDestination) bool {
		readyMu.Lock()
		defer readyMu.Unlock()
		for _, rep := range reports {
			if len(rep.Destinations) != len(want) {
				continue
			}
			ok := true
			for i := range want {
				if rep.Destinations[i] != want[i] {
					ok = false
					break
				}
			}
			if ok {
				return true
			}
		}
		return false
	}
	waitFor(t, 2*time.Second, func() bool { return hasReady(ReadyDestination{"a", 9}) }, "ready after gap full reload (b dropped)")
	waitFor(t, 2*time.Second, func() bool {
		return hasReady(ReadyDestination{"a", 10}, ReadyDestination{"c", 10})
	}, "ready after fetch error full reload")

	mu.Lock()
	gotSinces := append([]int64(nil), sinces...)
	mu.Unlock()
	// Expected sequence: 0 (initial), 7 (incremental), 9 (incremental after gap),
	// 0 (full reload after the fetch error).
	wantPrefix := []int64{0, 7, 9, 0}
	if len(gotSinces) < len(wantPrefix) {
		t.Fatalf("sinces = %v, want prefix %v", gotSinces, wantPrefix)
	}
	for i, want := range wantPrefix {
		if gotSinces[i] != want {
			t.Errorf("sinces[%d] = %d, want %d (all: %v)", i, gotSinces[i], want, gotSinces)
		}
	}

	// The gap full snapshot must have replaced local state: b must never be
	// claimed again once the full reload applied.
	applies := handler.applySnapshots()
	if len(applies) < 3 || !applies[1].FullRequired || len(applies[1].Destinations) != 1 || applies[1].Destinations[0].Destination != "a" {
		t.Fatalf("gap ApplyConfig = %+v", applies)
	}
	if applies[2].Revision != 10 || len(applies[2].Destinations) != 2 {
		t.Errorf("full reload after fetch error ApplyConfig = %+v", applies[2])
	}
	run.cancel()
	_ = run.wait(t, 2*time.Second)
}

func TestRuntimePartialApplyFailureIsolation(t *testing.T) {
	gw := newStubGateway(t)
	var mu sync.Mutex
	phase := 0
	gw.setConfig(func(since int64) (int, any) {
		mu.Lock()
		defer mu.Unlock()
		switch phase {
		case 0:
			if since == 0 {
				phase = 1
				return 200, fullConfig(7, destConfig("a", 7), destConfig("b", 7))
			}
		case 1:
			if since == 7 {
				phase = 2
				return 200, fullConfig(8, destConfig("a", 8), destConfig("b", 8))
			}
		case 2:
			if since == 0 {
				phase = 3
				return 200, fullConfig(8, destConfig("a", 8), destConfig("b", 8))
			}
		}
		return 200, ConfigSnapshot{Revision: 8, Destinations: []DestinationConfig{}}
	})
	var readyMu sync.Mutex
	var reports []ReadyReport
	gw.setReady(func(rep ReadyReport) (int, any) {
		readyMu.Lock()
		reports = append(reports, rep)
		readyMu.Unlock()
		return 200, ReadyResponse{Accepted: true, Rejected: []string{}}
	})
	var claimMu sync.Mutex
	var claims []ClaimRequest
	gw.setClaim(func(req ClaimRequest) (int, any) {
		claimMu.Lock()
		claims = append(claims, req)
		claimMu.Unlock()
		return 200, ClaimResponse{Items: []ClaimedTask{}}
	})

	releaseFull := make(chan struct{})
	var incrementalHandled, fullBlocked atomic.Bool
	handler := &testHandler{}
	handler.applyFn = func(ctx context.Context, snap ConfigSnapshot) ([]ReadyDestination, error) {
		if snap.Revision == 8 && snap.Destinations[0].Destination == "a" {
			if incrementalHandled.CompareAndSwap(false, true) {
				// incremental snapshot: b succeeds, a fails
				return []ReadyDestination{{Destination: "b", Revision: 8}}, errors.New("a failed to load")
			}
			if fullBlocked.CompareAndSwap(false, true) {
				<-releaseFull
			}
		}
		return defaultReady(snap), nil
	}

	r, _ := newTestRuntime(t, gw, handler, nil)
	run := startRun(t, r)
	defer func() {
		select {
		case <-releaseFull:
		default:
			close(releaseFull)
		}
		run.cancel()
		_ = run.wait(t, 2*time.Second)
	}()

	// Wait for a ready report with only b at revision 8.
	waitFor(t, 2*time.Second, func() bool {
		readyMu.Lock()
		defer readyMu.Unlock()
		for _, rep := range reports {
			if len(rep.Destinations) == 1 && rep.Destinations[0] == (ReadyDestination{"b", 8}) {
				return true
			}
		}
		return false
	}, "partial ready report with only b@8")

	// While the full reload is blocked, claims must only target b@8.
	waitFor(t, 2*time.Second, func() bool {
		claimMu.Lock()
		defer claimMu.Unlock()
		for _, c := range claims {
			if len(c.Destinations) == 1 && c.Destinations[0] == (ReadyDestination{"b", 8}) {
				return true
			}
		}
		return false
	}, "claim restricted to b@8 after partial failure")

	close(releaseFull)
	waitFor(t, 2*time.Second, func() bool {
		claimMu.Lock()
		defer claimMu.Unlock()
		for _, c := range claims {
			if len(c.Destinations) == 2 && c.Destinations[0] == (ReadyDestination{"a", 8}) && c.Destinations[1] == (ReadyDestination{"b", 8}) {
				return true
			}
		}
		return false
	}, "claim with a and b after full reload")
}

func TestRuntimeSingleInstanceMultipleDestinations(t *testing.T) {
	gw := newStubGateway(t)
	gw.setConfig(func(since int64) (int, any) {
		return 200, fullConfig(7, destConfig("a", 7), destConfig("b", 7))
	})
	var claimMu sync.Mutex
	claimed := false
	claimCount := 0
	gw.setClaim(func(req ClaimRequest) (int, any) {
		claimMu.Lock()
		defer claimMu.Unlock()
		claimCount++
		if claimed {
			return 200, ClaimResponse{Items: []ClaimedTask{}}
		}
		claimed = true
		if len(req.Destinations) != 2 || req.FreeSlots != 2 {
			t.Errorf("claim request = %+v", req)
		}
		return 200, ClaimResponse{Items: []ClaimedTask{makeTask("task-a", "a", 7), makeTask("task-b", "b", 7)}}
	})
	var completeMu sync.Mutex
	var completed []CompleteRequest
	gw.setComplete(func(req CompleteRequest) (int, any) {
		completeMu.Lock()
		completed = append(completed, req)
		completeMu.Unlock()
		return 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: true}
	})

	handler := &testHandler{}
	r, _ := newTestRuntime(t, gw, handler, nil)
	run := startRun(t, r)

	waitFor(t, 2*time.Second, func() bool {
		completeMu.Lock()
		defer completeMu.Unlock()
		return len(completed) == 2
	}, "both tasks completed")
	handler.mu.Lock()
	handled := append([]Job(nil), handler.handled...)
	handler.mu.Unlock()
	if len(handled) != 2 {
		t.Fatalf("handled %d jobs", len(handled))
	}
	seen := map[string]bool{}
	for _, j := range handled {
		seen[j.TaskID+"/"+j.Destination] = true
	}
	if !seen["task-a/a"] || !seen["task-b/b"] {
		t.Errorf("handled jobs = %v", seen)
	}
	completeMu.Lock()
	for _, c := range completed {
		if c.InstanceID != "worker-a" || c.Category != "ok" {
			t.Errorf("complete request = %+v", c)
		}
		if c.Generation != 1 || c.LeaseID != "lease-"+c.TaskID || c.RequestID == "" {
			t.Errorf("complete request = %+v", c)
		}
	}
	completeMu.Unlock()
	run.cancel()
	if err := run.wait(t, 2*time.Second); err != nil {
		t.Errorf("Run returned %v", err)
	}
}

func TestRuntimeSlowSourceDoesNotBlockOthers(t *testing.T) {
	gw := newStubGateway(t)
	gw.setConfig(func(since int64) (int, any) {
		return 200, fullConfig(7, destConfig("slow", 7), destConfig("fast", 7))
	})
	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	var claimMu sync.Mutex
	delivered := 0
	gw.setClaim(func(req ClaimRequest) (int, any) {
		claimMu.Lock()
		defer claimMu.Unlock()
		delivered++
		switch delivered {
		case 1:
			return 200, ClaimResponse{Items: []ClaimedTask{makeTask("task-slow", "slow", 7)}}
		case 2:
			return 200, ClaimResponse{Items: []ClaimedTask{makeTask("task-fast", "fast", 7)}}
		}
		return 200, ClaimResponse{Items: []ClaimedTask{}}
	})
	var readyCount atomic.Int32
	gw.setReady(func(rep ReadyReport) (int, any) {
		readyCount.Add(1)
		return 200, ReadyResponse{Accepted: true, Rejected: []string{}}
	})
	var completeMu sync.Mutex
	var completed []string
	gw.setComplete(func(req CompleteRequest) (int, any) {
		completeMu.Lock()
		completed = append(completed, req.TaskID)
		completeMu.Unlock()
		return 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: true}
	})

	handler := &testHandler{}
	handler.handleFn = func(ctx context.Context, job Job) Outcome {
		if job.TaskID == "task-slow" {
			close(slowStarted)
			select {
			case <-releaseSlow:
			case <-ctx.Done():
				return Outcome{Category: "cancelled"}
			}
		}
		return Outcome{Category: "ok"}
	}
	r, _ := newTestRuntime(t, gw, handler, nil)
	run := startRun(t, r)
	defer func() {
		select {
		case <-releaseSlow:
		default:
			close(releaseSlow)
		}
		run.cancel()
		_ = run.wait(t, 2*time.Second)
	}()

	waitCh(t, 2*time.Second, slowStarted, "slow task started")
	// Fast task completes while the slow source is still executing.
	waitFor(t, 2*time.Second, func() bool {
		completeMu.Lock()
		defer completeMu.Unlock()
		for _, id := range completed {
			if id == "task-fast" {
				return true
			}
		}
		return false
	}, "fast task completed while slow task is in flight")
	// Config refresh also keeps running while the slow source is busy.
	before := readyCount.Load()
	waitFor(t, 2*time.Second, func() bool { return readyCount.Load() > before+1 }, "config refresh continues during slow task")

	close(releaseSlow)
	waitFor(t, 2*time.Second, func() bool {
		completeMu.Lock()
		defer completeMu.Unlock()
		return len(completed) == 2
	}, "slow task completed after release")
}

func TestRuntimeCapacityFreeSlots(t *testing.T) {
	gw := newStubGateway(t)
	gw.setConfig(func(since int64) (int, any) {
		return 200, fullConfig(7, destConfig("a", 7))
	})
	release := make(chan struct{})
	var claimMu sync.Mutex
	var claims []ClaimRequest
	gw.setClaim(func(req ClaimRequest) (int, any) {
		claimMu.Lock()
		defer claimMu.Unlock()
		claims = append(claims, req)
		switch len(claims) {
		case 1:
			return 200, ClaimResponse{Items: []ClaimedTask{makeTask("task-1", "a", 7)}}
		case 2:
			return 200, ClaimResponse{Items: []ClaimedTask{makeTask("task-2", "a", 7)}}
		}
		return 200, ClaimResponse{Items: []ClaimedTask{}}
	})
	var completeMu sync.Mutex
	var completed []string
	gw.setComplete(func(req CompleteRequest) (int, any) {
		completeMu.Lock()
		completed = append(completed, req.TaskID)
		completeMu.Unlock()
		return 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: true}
	})

	handler := &testHandler{}
	handler.handleFn = func(ctx context.Context, job Job) Outcome {
		if job.TaskID == "task-1" {
			select {
			case <-release:
			case <-ctx.Done():
				return Outcome{Category: "cancelled"}
			}
		}
		return Outcome{Category: "ok"}
	}
	r, _ := newTestRuntime(t, gw, handler, func(cfg *RuntimeConfig) { cfg.Concurrency = 1 })
	run := startRun(t, r)
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		run.cancel()
		_ = run.wait(t, 2*time.Second)
	}()

	waitFor(t, 2*time.Second, func() bool { return len(handler.handledJobs()) == 1 }, "task-1 started")
	time.Sleep(40 * time.Millisecond)
	claimMu.Lock()
	if len(claims) != 1 {
		t.Errorf("claims while capacity full = %d, want 1", len(claims))
	}
	if claims[0].FreeSlots != 1 {
		t.Errorf("first claim freeSlots = %d, want 1", claims[0].FreeSlots)
	}
	claimMu.Unlock()

	close(release)
	waitFor(t, 2*time.Second, func() bool {
		completeMu.Lock()
		defer completeMu.Unlock()
		return len(completed) == 2
	}, "both tasks completed")
	claimMu.Lock()
	if len(claims) < 2 || claims[1].FreeSlots != 1 {
		t.Errorf("second claim = %+v", claims)
	}
	claimMu.Unlock()
}

func TestRuntimeClaimExceedingCapacityNotStarted(t *testing.T) {
	gw := newStubGateway(t)
	gw.setConfig(func(since int64) (int, any) {
		return 200, fullConfig(7, destConfig("a", 7))
	})
	var once sync.Once
	gw.setClaim(func(req ClaimRequest) (int, any) {
		var items []ClaimedTask
		once.Do(func() {
			items = []ClaimedTask{makeTask("task-1", "a", 7), makeTask("task-2", "a", 7)}
		})
		return 200, ClaimResponse{Items: items}
	})
	release := make(chan struct{})
	handler := &testHandler{}
	handler.handleFn = func(ctx context.Context, job Job) Outcome {
		select {
		case <-release:
		case <-ctx.Done():
		}
		return Outcome{Category: "ok"}
	}
	r, _ := newTestRuntime(t, gw, handler, func(cfg *RuntimeConfig) { cfg.Concurrency = 1 })
	run := startRun(t, r)
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
		run.cancel()
		_ = run.wait(t, 2*time.Second)
	}()
	waitFor(t, 2*time.Second, func() bool { return len(handler.handledJobs()) == 1 }, "first task handled")
	time.Sleep(40 * time.Millisecond)
	if jobs := handler.handledJobs(); len(jobs) != 1 || jobs[0].TaskID != "task-1" {
		t.Errorf("handled jobs = %+v", jobs)
	}
	if starts := gw.requestsFor("/start"); len(starts) != 1 {
		t.Errorf("start calls = %d, want 1 (second item exceeds local capacity)", len(starts))
	}
}

func TestRuntimeDefinitionRevisionMismatchNotStarted(t *testing.T) {
	gw := newStubGateway(t)
	gw.setConfig(func(since int64) (int, any) {
		return 200, fullConfig(7, destConfig("a", 7))
	})
	var once sync.Once
	gw.setClaim(func(req ClaimRequest) (int, any) {
		var items []ClaimedTask
		once.Do(func() { items = []ClaimedTask{makeTask("task-stale", "a", 6), makeTask("task-unknown", "zzz", 7)} })
		return 200, ClaimResponse{Items: items}
	})
	handler := &testHandler{}
	r, _ := newTestRuntime(t, gw, handler, nil)
	run := startRun(t, r)
	defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()

	waitFor(t, 2*time.Second, func() bool { return len(gw.requestsFor("/claim")) >= 3 }, "claim loop continues after mismatch")
	if n := len(gw.requestsFor("/start")); n != 0 {
		t.Errorf("Start called %d times for mismatched definitionRevision", n)
	}
	if jobs := handler.handledJobs(); len(jobs) != 0 {
		t.Errorf("Handle called for mismatched tasks: %+v", jobs)
	}
	if n := len(gw.requestsFor("/complete")); n != 0 {
		t.Errorf("Complete called %d times for unstarted tasks", n)
	}
}

func TestRuntimeStartRejectedNoHandle(t *testing.T) {
	t.Run("lease expired", func(t *testing.T) {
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
				return 200, ClaimResponse{Items: []ClaimedTask{makeTask("task-1", "a", 7)}}
			case 2:
				return 200, ClaimResponse{Items: []ClaimedTask{makeTask("task-2", "a", 7)}}
			}
			return 200, ClaimResponse{Items: []ClaimedTask{}}
		})
		gw.setStart(func(req StartRequest) (int, any) {
			if req.TaskID == "task-1" {
				return 409, apiErrorBody("lease_expired", "lease has expired", req.RequestID)
			}
			return 200, StartResponse{TaskID: req.TaskID, Generation: req.Generation, StartedAt: time.Now(), ExecutionDeadlineAt: time.Now().Add(time.Hour)}
		})
		var completeMu sync.Mutex
		var completed []string
		gw.setComplete(func(req CompleteRequest) (int, any) {
			completeMu.Lock()
			completed = append(completed, req.TaskID)
			completeMu.Unlock()
			return 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: true}
		})
		handler := &testHandler{}
		r, _ := newTestRuntime(t, gw, handler, func(cfg *RuntimeConfig) { cfg.Concurrency = 1 })
		run := startRun(t, r)
		defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()

		waitFor(t, 2*time.Second, func() bool {
			completeMu.Lock()
			defer completeMu.Unlock()
			return len(completed) == 1 && completed[0] == "task-2"
		}, "second task completed after first start rejected")
		jobs := handler.handledJobs()
		if len(jobs) != 1 || jobs[0].TaskID != "task-2" {
			t.Errorf("handled jobs = %+v", jobs)
		}
		if starts := gw.requestsFor("/start"); len(starts) != 2 {
			t.Errorf("start calls = %d, want 2 (no retry on non-retryable 409)", len(starts))
		}
	})

	t.Run("start response cancelled", func(t *testing.T) {
		gw := newStubGateway(t)
		gw.setConfig(func(since int64) (int, any) {
			return 200, fullConfig(7, destConfig("a", 7))
		})
		var once sync.Once
		gw.setClaim(func(req ClaimRequest) (int, any) {
			var items []ClaimedTask
			once.Do(func() { items = []ClaimedTask{makeTask("task-1", "a", 7)} })
			return 200, ClaimResponse{Items: items}
		})
		gw.setStart(func(req StartRequest) (int, any) {
			return 200, StartResponse{TaskID: req.TaskID, Generation: req.Generation, StartedAt: time.Now(), ExecutionDeadlineAt: time.Now().Add(time.Hour), Cancelled: true}
		})
		handler := &testHandler{}
		r, _ := newTestRuntime(t, gw, handler, nil)
		run := startRun(t, r)
		defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()
		waitFor(t, 2*time.Second, func() bool { return len(gw.requestsFor("/start")) >= 1 }, "start called")
		time.Sleep(30 * time.Millisecond)
		if jobs := handler.handledJobs(); len(jobs) != 0 {
			t.Errorf("Handle called after cancelled start: %+v", jobs)
		}
		if n := len(gw.requestsFor("/complete")); n != 0 {
			t.Errorf("Complete called %d times for cancelled start", n)
		}
	})

	t.Run("start retry reuses request id", func(t *testing.T) {
		gw := newStubGateway(t)
		gw.setConfig(func(since int64) (int, any) {
			return 200, fullConfig(7, destConfig("a", 7))
		})
		var once sync.Once
		gw.setClaim(func(req ClaimRequest) (int, any) {
			var items []ClaimedTask
			once.Do(func() { items = []ClaimedTask{makeTask("task-1", "a", 7)} })
			return 200, ClaimResponse{Items: items}
		})
		var startMu sync.Mutex
		var startReqs []StartRequest
		gw.setStart(func(req StartRequest) (int, any) {
			startMu.Lock()
			startReqs = append(startReqs, req)
			n := len(startReqs)
			startMu.Unlock()
			if n == 1 {
				return 503, apiErrorBody("internal", "try again", req.RequestID)
			}
			return 200, StartResponse{TaskID: req.TaskID, Generation: req.Generation, StartedAt: time.Now(), ExecutionDeadlineAt: time.Now().Add(time.Hour)}
		})
		var completeOnce sync.Once
		completed := make(chan struct{})
		gw.setComplete(func(req CompleteRequest) (int, any) {
			completeOnce.Do(func() { close(completed) })
			return 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: true}
		})
		handler := &testHandler{}
		r, _ := newTestRuntime(t, gw, handler, nil)
		run := startRun(t, r)
		defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()
		waitCh(t, 2*time.Second, completed, "task completed after start retry")
		startMu.Lock()
		defer startMu.Unlock()
		if len(startReqs) != 2 {
			t.Fatalf("start requests = %d, want 2", len(startReqs))
		}
		if startReqs[0].RequestID != startReqs[1].RequestID || startReqs[0] != startReqs[1] {
			t.Errorf("start retry changed request: %+v vs %+v", startReqs[0], startReqs[1])
		}
		if jobs := handler.handledJobs(); len(jobs) != 1 {
			t.Errorf("handled %d jobs, want 1", len(jobs))
		}
	})
}

func TestRuntimeHeartbeatCancellation(t *testing.T) {
	gw := newStubGateway(t)
	gw.setConfig(func(since int64) (int, any) {
		return 200, fullConfig(7, destConfig("a", 7))
	})
	var once sync.Once
	gw.setClaim(func(req ClaimRequest) (int, any) {
		var items []ClaimedTask
		once.Do(func() { items = []ClaimedTask{makeTask("task-1", "a", 7)} })
		return 200, ClaimResponse{Items: items}
	})
	handleStarted := make(chan struct{})
	ctxCancelled := make(chan struct{})
	var cancelled atomic.Bool
	handler := &testHandler{}
	handler.handleFn = func(ctx context.Context, job Job) Outcome {
		close(handleStarted)
		<-ctx.Done()
		cancelled.Store(true)
		close(ctxCancelled)
		return Outcome{Category: "cancelled", Message: "cancelled by gateway"}
	}
	var hbMu sync.Mutex
	var hbReqs []HeartbeatRequest
	var cancelOnce sync.Once
	gw.setHeartbeat(func(req HeartbeatRequest) (int, any) {
		hbMu.Lock()
		hbReqs = append(hbReqs, req)
		hbMu.Unlock()
		results := make([]HeartbeatResult, 0, len(req.Items))
		for _, it := range req.Items {
			res := HeartbeatResult{TaskID: it.TaskID, OK: true}
			if it.TaskID == "task-1" {
				res.Cancelled = true
				cancelOnce.Do(func() {})
			}
			results = append(results, res)
		}
		return 200, HeartbeatResponse{Results: results}
	})
	var completeMu sync.Mutex
	var completions []CompleteRequest
	completed := make(chan struct{})
	gw.setComplete(func(req CompleteRequest) (int, any) {
		completeMu.Lock()
		completions = append(completions, req)
		completeMu.Unlock()
		select {
		case <-completed:
		default:
			close(completed)
		}
		return 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: true}
	})

	r, _ := newTestRuntime(t, gw, handler, nil)
	run := startRun(t, r)
	defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()

	waitCh(t, 2*time.Second, handleStarted, "handle started")
	waitCh(t, 2*time.Second, ctxCancelled, "handler context cancelled by heartbeat")
	waitCh(t, 2*time.Second, completed, "completion submitted")
	if !cancelled.Load() {
		t.Error("handler did not observe cancellation")
	}
	hbMu.Lock()
	foundItem := false
	for _, req := range hbReqs {
		if req.InstanceID != "worker-a" {
			t.Errorf("heartbeat instance = %q", req.InstanceID)
		}
		for _, it := range req.Items {
			if it.TaskID == "task-1" && it.Generation == 1 && it.LeaseID == "lease-task-1" {
				foundItem = true
			}
		}
	}
	hbMu.Unlock()
	if !foundItem {
		t.Error("heartbeat did not carry task identity")
	}
	completeMu.Lock()
	defer completeMu.Unlock()
	if len(completions) != 1 || completions[0].Category != "cancelled" || completions[0].Message != "cancelled by gateway" {
		t.Errorf("completions = %+v", completions)
	}
}

func TestRuntimeHeartbeatLostLease(t *testing.T) {
	t.Run("while handling", func(t *testing.T) {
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
				return 200, ClaimResponse{Items: []ClaimedTask{makeTask("task-1", "a", 7)}}
			case 2:
				return 200, ClaimResponse{Items: []ClaimedTask{makeTask("task-2", "a", 7)}}
			}
			return 200, ClaimResponse{Items: []ClaimedTask{}}
		})
		handleStarted := make(chan struct{})
		handler := &testHandler{}
		handler.handleFn = func(ctx context.Context, job Job) Outcome {
			if job.TaskID == "task-1" {
				close(handleStarted)
				<-ctx.Done()
				return Outcome{Category: "ok"}
			}
			return Outcome{Category: "ok"}
		}
		gw.setHeartbeat(func(req HeartbeatRequest) (int, any) {
			results := make([]HeartbeatResult, 0, len(req.Items))
			for _, it := range req.Items {
				if it.TaskID == "task-1" {
					results = append(results, HeartbeatResult{TaskID: it.TaskID, OK: false, Code: "stale_generation"})
				} else {
					results = append(results, HeartbeatResult{TaskID: it.TaskID, OK: true})
				}
			}
			return 200, HeartbeatResponse{Results: results}
		})
		var completeMu sync.Mutex
		var completed []string
		gw.setComplete(func(req CompleteRequest) (int, any) {
			completeMu.Lock()
			completed = append(completed, req.TaskID)
			completeMu.Unlock()
			return 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: true}
		})
		r, _ := newTestRuntime(t, gw, handler, func(cfg *RuntimeConfig) { cfg.Concurrency = 1 })
		run := startRun(t, r)
		defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()

		waitCh(t, 2*time.Second, handleStarted, "task-1 handle started")
		waitFor(t, 2*time.Second, func() bool {
			completeMu.Lock()
			defer completeMu.Unlock()
			return len(completed) == 1 && completed[0] == "task-2"
		}, "task-2 completed after task-1 lost its lease")
		completeMu.Lock()
		for _, id := range completed {
			if id == "task-1" {
				t.Errorf("Complete called for task-1 after lease was lost")
			}
		}
		completeMu.Unlock()
	})

	t.Run("while start is retrying", func(t *testing.T) {
		gw := newStubGateway(t)
		gw.setConfig(func(since int64) (int, any) {
			return 200, fullConfig(7, destConfig("a", 7))
		})
		var once sync.Once
		gw.setClaim(func(req ClaimRequest) (int, any) {
			var items []ClaimedTask
			once.Do(func() { items = []ClaimedTask{makeTask("task-1", "a", 7)} })
			return 200, ClaimResponse{Items: items}
		})
		var startCalls atomic.Int32
		gw.setStart(func(req StartRequest) (int, any) {
			startCalls.Add(1)
			return 503, apiErrorBody("internal", "retry", req.RequestID)
		})
		gw.setHeartbeat(func(req HeartbeatRequest) (int, any) {
			results := make([]HeartbeatResult, 0, len(req.Items))
			for _, it := range req.Items {
				results = append(results, HeartbeatResult{TaskID: it.TaskID, OK: false, Code: "lease_expired"})
			}
			return 200, HeartbeatResponse{Results: results}
		})
		handler := &testHandler{}
		r, _ := newTestRuntime(t, gw, handler, nil)
		run := startRun(t, r)
		defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()

		waitFor(t, 2*time.Second, func() bool { return startCalls.Load() >= 1 }, "start attempted")
		time.Sleep(60 * time.Millisecond)
		after := startCalls.Load()
		time.Sleep(60 * time.Millisecond)
		if got := startCalls.Load(); got > after+1 {
			t.Errorf("start retries continued after lease loss: %d -> %d", after, got)
		}
		if jobs := handler.handledJobs(); len(jobs) != 0 {
			t.Errorf("Handle called despite lost lease: %+v", jobs)
		}
		if n := len(gw.requestsFor("/complete")); n != 0 {
			t.Errorf("Complete called %d times after lost lease", n)
		}
	})
}

func TestRuntimeCompleteRetryIdempotent(t *testing.T) {
	t.Run("retries retryable errors with identical request", func(t *testing.T) {
		gw := newStubGateway(t)
		gw.setConfig(func(since int64) (int, any) {
			return 200, fullConfig(7, destConfig("a", 7))
		})
		var once sync.Once
		gw.setClaim(func(req ClaimRequest) (int, any) {
			var items []ClaimedTask
			once.Do(func() { items = []ClaimedTask{makeTask("task-1", "a", 7)} })
			return 200, ClaimResponse{Items: items}
		})
		var completeMu sync.Mutex
		var attempts []CompleteRequest
		gw.setComplete(func(req CompleteRequest) (int, any) {
			completeMu.Lock()
			attempts = append(attempts, req)
			n := len(attempts)
			completeMu.Unlock()
			if n <= 2 {
				return 503, apiErrorBody("internal", "temporary", req.RequestID)
			}
			return 200, CompleteResponse{TaskID: req.TaskID, Confirmed: true, Released: true}
		})
		store := &fakeEvidenceStore{}
		handler := &testHandler{}
		r, _ := newTestRuntime(t, gw, handler, func(cfg *RuntimeConfig) { cfg.Evidence = store })
		run := startRun(t, r)
		defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()

		waitFor(t, 2*time.Second, func() bool { return store.confirmCount() == 1 }, "complete confirmed and evidence confirmed")
		completeMu.Lock()
		got := append([]CompleteRequest(nil), attempts...)
		completeMu.Unlock()
		if len(got) != 3 {
			t.Fatalf("complete attempts = %d, want 3", len(got))
		}
		for i := 1; i < len(got); i++ {
			if got[i].RequestID != got[0].RequestID || got[i].Category != got[0].Category ||
				string(got[i].Output) != string(got[0].Output) || got[i].Message != got[0].Message ||
				got[i].Generation != got[0].Generation || got[i].LeaseID != got[0].LeaseID {
				t.Errorf("retry %d changed complete request: %+v vs %+v", i, got[i], got[0])
			}
		}
		if jobs := handler.handledJobs(); len(jobs) != 1 {
			t.Errorf("Handle called %d times, want 1", len(jobs))
		}
		// Also verify the X-Request-ID header matches the body requestId.
		for _, req := range gw.requestsFor("/complete") {
			if req.header.Get("X-Request-ID") != got[0].RequestID {
				t.Errorf("X-Request-ID = %q, body requestId = %q", req.header.Get("X-Request-ID"), got[0].RequestID)
			}
		}
	})

	t.Run("non-retryable rejection stops", func(t *testing.T) {
		gw := newStubGateway(t)
		gw.setConfig(func(since int64) (int, any) {
			return 200, fullConfig(7, destConfig("a", 7))
		})
		var once sync.Once
		gw.setClaim(func(req ClaimRequest) (int, any) {
			var items []ClaimedTask
			once.Do(func() { items = []ClaimedTask{makeTask("task-1", "a", 7)} })
			return 200, ClaimResponse{Items: items}
		})
		var completeCalls atomic.Int32
		gw.setComplete(func(req CompleteRequest) (int, any) {
			completeCalls.Add(1)
			return 409, apiErrorBody("stale_generation", "generation is stale", req.RequestID)
		})
		store := &fakeEvidenceStore{}
		handler := &testHandler{}
		r, _ := newTestRuntime(t, gw, handler, func(cfg *RuntimeConfig) { cfg.Evidence = store })
		run := startRun(t, r)
		defer func() { run.cancel(); _ = run.wait(t, 2*time.Second) }()

		waitFor(t, 2*time.Second, func() bool { return completeCalls.Load() >= 1 }, "complete attempted")
		time.Sleep(60 * time.Millisecond)
		if n := completeCalls.Load(); n != 1 {
			t.Errorf("complete calls = %d, want 1 after non-retryable 409", n)
		}
		if store.confirmCount() != 0 {
			t.Errorf("Confirm called after rejected completion")
		}
	})
}
