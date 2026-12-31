package mcpworker

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestHostReadiness(t *testing.T) {
	for _, accepted := range []bool{true, false} {
		gw := newStubGateway(t)
		var reports, ready atomic.Int32
		gw.setReady(func(ReadyReport) (int, any) { reports.Add(1); return 200, ReadyResponse{Accepted: accepted} })
		runtime, _ := newTestRuntime(t, gw, &testHandler{}, func(c *RuntimeConfig) {
			c.OnReady = func() {
				if reports.Load() == 0 {
					t.Error("ready before report")
				}
				ready.Add(1)
			}
		})
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		if !accepted {
			if err := runtime.Run(ctx); err == nil || ready.Load() != 0 {
				t.Error("ready after rejected report")
			}
			cancel()
			continue
		}
		done := make(chan error, 1)
		go func() { done <- runtime.Run(ctx) }()
		waitFor(t, time.Second, func() bool { return ready.Load() == 1 }, "host readiness")
		cancel()
		if err := <-done; err != nil || ready.Load() != 1 {
			t.Fatal("unexpected host notifications", err)
		}
	}
}
