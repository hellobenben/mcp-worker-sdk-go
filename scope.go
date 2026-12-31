package mcpworker

import "context"

// Work is the minimum metadata needed by a host observer. Source is optional.
// Kind is task, delivery, recovery or operation. ID is independent of the tracing identifiers.
type Work struct {
	Kind, ID string
	Attempt  int64
	Source   *TraceContext
}

// Observe starts a host scope. Only context values are borrowed. Finish receives
// completed, cancelled, failed or retry_scheduled exactly once.
type Observe func(context.Context, Work) (context.Context, func(string))

// Renewal links all the items of a multi-task heartbeat to an independent scope.
type Renewal func(context.Context, []context.Context) (context.Context, func())

type scope struct {
	values context.Context
	end    func(string)
	result string
}

func (r *Runtime) begin(work Work) *scope {
	s := &scope{result: "failed"}
	if r.cfg.Observe != nil {
		s.values, s.end = r.cfg.Observe(r.lifeCtx, work)
	}
	return s
}
func (s *scope) finish() {
	if s.end != nil {
		s.end(s.result)
	}
}

// The execution deadline, lease, and Complete retry budgets are not interchangeable.
type withValues struct {
	context.Context
	values context.Context
}

func (c withValues) Value(k any) any {
	if v := c.values.Value(k); v != nil {
		return v
	}
	return c.Context.Value(k)
}
func (s *scope) bind(base context.Context) context.Context {
	if s == nil || s.values == nil {
		return base
	}
	return withValues{base, context.WithoutCancel(s.values)}
}
func (r *Runtime) renew(ctx context.Context, items []HeartbeatItem, scopes map[string]*scope) (HeartbeatResponse, error) {
	if len(items) == 1 {
		ctx = scopes[items[0].TaskID].bind(ctx)
	} else if r.cfg.Renewal != nil {
		sources := make([]context.Context, 0, len(items))
		for _, it := range items {
			sources = append(sources, scopes[it.TaskID].bind(ctx))
		}
		values, finish := r.cfg.Renewal(ctx, sources)
		if finish != nil {
			defer finish()
		}
		ctx = (&scope{values: values}).bind(ctx)
	}
	return r.client.Heartbeat(ctx, HeartbeatRequest{InstanceID: r.cfg.InstanceID, Items: items})
}
