package aistudio

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

// decisionWorkersStub 只替代 Worker 和网络，不绕过选号、租约或 CreateDecision 的请求编码。
type decisionWorkersStub struct {
	opening   func(string) error
	tried     []string
	sent      []string
	afterSend error
}

func (w *decisionWorkersStub) Worker(_ context.Context, id, _ string) (ProtectedPreparer, error) {
	w.tried = append(w.tried, id)
	if w.opening != nil {
		if err := w.opening(id); err != nil {
			return nil, err
		}
	}
	return w, nil
}

func (w *decisionWorkersStub) Prepare(_ context.Context, req ProtectedRequest) (PreparedProtectedRequest, error) {
	return PreparedProtectedRequest{Headers: req.Headers.Clone(), Body: req.Body}, nil
}

func (w *decisionWorkersStub) BrowserStorageState(context.Context) (StorageState, error) {
	return StorageState{}, nil
}

func (w *decisionWorkersStub) SendProtected(ctx context.Context, _ ProtectedRequest) (*RPCResponse, error) {
	lease, _ := AccountLeaseFromContext(ctx)
	w.sent = append(w.sent, lease.Account().ID)
	return (&decisionTestTransport{err: w.afterSend}).DoProtectedDecision(ctx, DecisionRequest{}, RPCRequest{})
}

func decisionRoutingFixture(t *testing.T, ids ...string) (context.Context, *PooledService, *decisionWorkersStub, DecisionRequest) {
	t.Helper()
	pool := decisionPool(2, ids...)
	provider := &decisionWorkersStub{}
	protected := NewWorkerProtectedTransport(WorkerProtectedTransportOptions{Workers: provider})
	client := NewClient(ClientOptions{Protected: protected})
	service := NewPooledService(pool, client)
	for _, id := range ids {
		catalog := modelCatalog{entries: make(map[string]modelEntry)}
		for _, sel := range []AccountSelection{decisionOne, decisionTwo} {
			catalog.entries[sel.ModelID] = modelEntry{model: Model{ID: sel.ModelID, Methods: []string{sel.Method}}}
		}
		client.setModelCatalog(id, catalog)
	}
	t.Cleanup(func() {
		for _, a := range pool.Status() {
			if a.ActiveRequests != 0 {
				t.Errorf("%s leaked %d leases", a.ID, a.ActiveRequests)
			}
		}
	})
	ctx := ContextWithRequestQueuePolicy(t.Context(), func() bool { return true })
	return ctx, service, provider, DecisionRequest{Model: decisionTwo.ModelID, Input: []Part{{Text: "yes"}}, Questions: []DecisionQuestion{{Key: "check", Type: "noul", Instructions: []string{"Is this yes?"}}}}
}

func TestDecisionNoQueueWarmFirstAndFailover(t *testing.T) {
	const cold, warm, other = "a@example.test", "b@example.test", "c@example.test"
	for _, sel := range []AccountSelection{decisionOne, decisionTwo} {
		t.Run(sel.ModelID, func(t *testing.T) {
			ctx, s, w, req := decisionRoutingFixture(t, cold, warm, other)
			req.Model = "models/" + sel.ModelID
			s.pool.SetRoutingStrategy("fill-first")
			// 第一个热账号尚有一个 Decision 名额，普通名额用满也不应影响它。
			for _, held := range []AccountSelection{chatSelection, chatSelection, decisionOne} {
				held.AccountID = warm
				l, err := s.pool.AcquireFor(ctx, held)
				if err != nil {
					t.Fatal(err)
				}
				l.ProofDone()
				t.Cleanup(func() { _ = l.Release() })
			}
			req.WorkerStates = func() map[string]DecisionWorkerState {
				return map[string]DecisionWorkerState{warm: DecisionWorkerReady, other: DecisionWorkerReady}
			}
			w.opening = func(id string) error {
				if id == warm {
					return fmt.Errorf("worker opening: %w", ErrAccountSlotsUnavailable)
				}
				return nil
			}
			result, err := s.CreateDecision(ctx, req)
			if err != nil || len(result.Answers) != 1 || !slices.Equal(w.tried, []string{warm, other}) || !slices.Equal(w.sent, []string{other}) {
				t.Fatalf("tried %v, sent %v, result %+v, err %v", w.tried, w.sent, result, err)
			}
			w.opening = nil
			if _, err := s.CreateDecision(ctx, req); err != nil || w.sent[1] != warm {
				t.Fatalf("transient failure should not cool the account: sent %v, err %v", w.sent, err)
			}
		})
	}
}

func TestDecisionNoQueueSkipsBusyAndRefreshesWorkers(t *testing.T) {
	const a, b, c, d = "a", "b", "c", "d"
	ctx, s, w, req := decisionRoutingFixture(t, a, b, c, d)
	for range 2 {
		held := decisionOne
		held.AccountID = b
		l, err := s.pool.AcquireFor(ctx, held)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = l.Release() })
	}
	req.WorkerStates = func() map[string]DecisionWorkerState {
		states := map[string]DecisionWorkerState{b: DecisionWorkerReady, c: DecisionWorkerReady, d: DecisionWorkerUnavailable}
		if len(w.tried) > 0 {
			states[d] = DecisionWorkerReady
		}
		return states
	}
	w.opening = func(id string) error {
		if id == c {
			return errors.New("worker busy in another process")
		}
		return nil
	}
	if _, err := s.CreateDecision(ctx, req); err != nil || !slices.Equal(w.tried, []string{c, d}) || !slices.Equal(w.sent, []string{d}) {
		t.Fatalf("failed to prefer newly ready worker: %v %v", w.tried, err)
	}
}

func TestDecisionNoQueueColdFallbackAndExhaustion(t *testing.T) {
	ctx, s, w, req := decisionRoutingFixture(t, "a", "b", "c", "d")
	s.pool.SetRoutingStrategy("fill-first")
	req.WorkerStates = func() map[string]DecisionWorkerState { return map[string]DecisionWorkerState{"d": DecisionWorkerReady} }
	w.opening = func(id string) error {
		if id == "c" {
			return nil
		}
		return ErrAccountSlotsUnavailable
	}
	if _, err := s.CreateDecision(ctx, req); err != nil || !slices.Equal(w.tried, []string{"d", "a", "b", "c"}) || !slices.Equal(w.sent, []string{"c"}) {
		t.Fatalf("fallback %v %v %v", w.tried, w.sent, err)
	}
	w.tried = nil
	w.opening = func(string) error { return ErrAccountSlotsUnavailable }
	if _, err := s.CreateDecision(ctx, req); !errors.Is(err, ErrAccountSlotsUnavailable) || !slices.Equal(w.tried, []string{"d", "a", "b", "c"}) || len(w.sent) != 1 {
		t.Fatalf("exhaustion %v %v %v", w.tried, w.sent, err)
	}
}

func TestDecisionNoQueueRestrictions(t *testing.T) {
	for _, tc := range []string{"pinned header", "pinned field", "API key and model", "context cancelled", "after send", "queue enabled", "cooldown"} {
		t.Run(tc, func(t *testing.T) {
			ctx, s, w, req := decisionRoutingFixture(t, "a", "b", "c")
			s.pool.SetRoutingStrategy("fill-first")
			req.WorkerStates = func() map[string]DecisionWorkerState { return map[string]DecisionWorkerState{"c": DecisionWorkerReady} }
			w.opening = func(string) error { return ErrAccountSlotsUnavailable }
			want := []string{"a"}
			var target error = ErrAccountSlotsUnavailable
			switch tc {
			case "pinned header":
				ctx = ContextWithAccount(ctx, "a")
			case "pinned field":
				req.AccountID = "a"
			case "API key and model":
				s.pool.SetAPIKeyAccounts(map[string][]string{"key": {"a", "b"}})
				s.pool.SetModelAccounts(map[string][]string{req.Model: {"b", "c"}})
				ctx = ContextWithAPIKey(ctx, "key")
				want = []string{"b"}
			case "context cancelled":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				defer cancel()
				w.opening = func(string) error { cancel(); return context.Canceled }
				target = context.Canceled
				want = []string{"c"}
			case "after send":
				w.opening = nil
				w.afterSend = ErrAccountSlotsUnavailable
				want = []string{"c"}
			case "queue enabled":
				ctx = t.Context()
			case "cooldown":
				now := time.Now()
				if err := s.pool.MarkCooldownIfGeneration("c", req.Model, s.pool.ModelAccessGeneration("c"), now, now.Add(time.Minute), "cooling"); err != nil {
					t.Fatal(err)
				}
				want = []string{"a", "b"}
			}
			if _, err := s.CreateDecision(ctx, req); !errors.Is(err, target) || !slices.Equal(w.tried, want) {
				t.Fatalf("expected %v, tried %v, error %v", want, w.tried, err)
			}
		})
	}
}

// 免排队选择在多个热账号之间仍沿用模型维度的轮询。冷账号只有在热账号没有空位时才使用。
func TestDecisionNoQueueBalancesWarmAccounts(t *testing.T) {
	ctx, s, w, req := decisionRoutingFixture(t, "a", "b", "c")
	req.WorkerStates = func() map[string]DecisionWorkerState {
		return map[string]DecisionWorkerState{"b": DecisionWorkerReady, "c": DecisionWorkerReady}
	}
	for range 4 {
		if _, err := s.CreateDecision(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(w.sent, []string{"b", "c", "b", "c"}) {
		t.Fatal(w.sent)
	}
	for _, id := range []string{"b", "c"} {
		for range 2 {
			sel := decisionOne
			sel.AccountID = id
			l, err := s.pool.AcquireFor(ctx, sel)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = l.Release() })
		}
	}
	if _, err := s.CreateDecision(ctx, req); err != nil || w.sent[len(w.sent)-1] != "a" {
		t.Fatalf("expected cold account after all warm accounts filled: %v, %v", w.sent, err)
	}
}

func TestDecisionNoQueueOnlyLastEligibleWorkerReady(t *testing.T) {
	ids := make([]string, 608)
	states := make(map[string]DecisionWorkerState, len(ids))
	for i := range ids {
		ids[i] = fmt.Sprintf("a%03d@example.test", i)
		states[ids[i]] = DecisionWorkerUnavailable
	}
	ctx, s, w, req := decisionRoutingFixture(t, ids...)
	req.WorkerStates = func() map[string]DecisionWorkerState { return states }
	last := ids[len(ids)-1]
	states[last] = DecisionWorkerReady
	if _, err := s.CreateDecision(ctx, req); err != nil || !slices.Equal(w.tried, []string{last}) {
		t.Fatalf("wrong selection %v, %v", w.tried, err)
	}
	states[last] = DecisionWorkerUnavailable
	if _, err := s.CreateDecision(ctx, req); !errors.Is(err, ErrAccountSlotsUnavailable) || len(w.tried) != 1 {
		t.Fatalf("unavailable workers must not start: %v, %v", w.tried, err)
	}
}
