package aistudio

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func TestDecision503Cooldown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, service, workers, request := decisionRoutingFixture(t, "a")
		pool := service.pool
		// 模拟网络耗时，使连续调用的检查时间区分开，避免同一时刻的旧结果被丢弃。
		workers.opening = func(string) error { time.Sleep(time.Millisecond); return nil }
		fail := func(retryAfter, want time.Duration) {
			t.Helper()
			workers.afterSend = &RPCError{Method: "CreateDecision", StatusCode: 503, RetryDelay: retryAfter}
			if _, err := service.CreateDecision(ctx, request); !UpstreamHighDemand(err) {
				t.Fatalf("expected upstream 503, got %v", err)
			}
			if got := time.Until(pool.AccountCooldownUntil("a", request.Model)); got != want {
				t.Fatalf("cooldown=%s, want %s", got, want)
			}
			for _, sel := range []AccountSelection{decisionOne, chatSelection} {
				if !pool.AccountCooldownUntil("a", sel.ModelID).IsZero() {
					t.Fatalf("cooldown leaked to %s", sel.ModelID)
				}
			}
			before, sent := time.Now(), len(workers.sent)
			_, err := service.CreateDecision(ctx, request)
			if !errors.Is(err, ErrAccountSlotsUnavailable) || !before.Equal(time.Now()) || len(workers.sent) != sent {
				t.Fatalf("no-queue call waited or sent during cooldown: %v", err)
			}
			time.Sleep(want + time.Millisecond)
		}
		for _, seconds := range []time.Duration{2, 4, 8, 16, 30, 30} {
			fail(0, seconds*time.Second)
		}
		workers.afterSend = nil
		if _, err := service.CreateDecision(ctx, request); err != nil {
			t.Fatal(err)
		}
		fail(0, 2*time.Second)
		fail(45*time.Second, 45*time.Second)
		time.Sleep(decisionHistoryTTL)
		fail(0, 2*time.Second)
	})
}

func TestDecisionHealthOrdering(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, service, w, req := decisionRoutingFixture(t, "a", "b", "c")
		service.pool.SetRoutingStrategy("fill-first")
		w.opening = func(id string) error {
			if id == "a" {
				time.Sleep(3 * time.Second)
			}
			return nil
		}
		run := func(ctx context.Context, model string) {
			t.Helper()
			req.Model = model
			if _, err := service.CreateDecision(ctx, req); err != nil {
				t.Fatal(err)
			}
		}
		for range 3 {
			run(ctx, decisionOne.ModelID)
		}
		run(ctx, decisionTwo.ModelID)
		run(ContextWithAccount(ctx, "a"), decisionOne.ModelID)
		time.Sleep(decisionHistoryTTL)
		run(ctx, decisionOne.ModelID)
		if !slices.Equal(w.sent, []string{"a", "a", "b", "a", "a", "a"}) {
			t.Fatalf("slow account, other model, pin or expiry: %v", w.sent)
		}
	})
}

func TestDecisionBurstProbesAndRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var ids []string
		for i := range 12 {
			ids = append(ids, fmt.Sprint(i))
		}
		ctx, service, w, req := decisionRoutingFixture(t, ids...)
		w.afterSend = &RPCError{Method: "CreateDecision", StatusCode: 503}
		check := func(wantCalls int, checkErr func(error) bool) {
			t.Helper()
			before, calls := time.Now(), len(w.sent)
			_, err := service.CreateDecision(ctx, req)
			if !checkErr(err) || !before.Equal(time.Now()) || len(w.sent)-calls != wantCalls {
				t.Fatalf("model %s: got %d calls, error %v", req.Model, len(w.sent)-calls, err)
			}
		}
		noSlot := func(err error) bool { return errors.Is(err, ErrAccountSlotsUnavailable) }
		success := func(err error) bool { return err == nil }
		check(12, UpstreamHighDemand)
		time.Sleep(2 * time.Second)
		check(1, UpstreamHighDemand)
		w.afterSend = nil
		req.Model = decisionOne.ModelID
		check(1, success)
		req.Model = decisionTwo.ModelID
		check(0, noSlot)
		time.Sleep(decisionProbeInterval)
		check(1, success)
		check(1, success)
	})
}

func TestDecisionConcurrencyHotChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := decisionPool(1, "a")
		ctx := ContextWithRequestQueuePolicy(t.Context(), func() bool { return true })
		acquire := func(sel AccountSelection) *AccountLease {
			t.Helper()
			lease, err := pool.AcquireFor(ctx, sel)
			if err != nil {
				t.Fatal(err)
			}
			return lease
		}
		full := func(sel AccountSelection) {
			t.Helper()
			if _, err := pool.AcquireFor(ctx, sel); !errors.Is(err, ErrAccountSlotsUnavailable) {
				t.Fatalf("unexpected slot for %s: %v", sel.ModelID, err)
			}
		}
		chat := acquire(chatSelection)
		defer chat.Release()
		chat.ProofDone()
		first, second := acquire(decisionOne), acquire(decisionTwo)
		full(decisionTwo)
		queued := make(chan *AccountLease, 1)
		go func() {
			l, err := pool.AcquireFor(t.Context(), decisionOne)
			if err != nil {
				t.Error(err)
			}
			queued <- l
		}()
		synctest.Wait()
		if len(queued) > 0 {
			t.Fatal("third decision admitted at default limit")
		}
		pool.SetDecisionConcurrency(3)
		synctest.Wait()
		if len(queued) != 1 {
			t.Fatal("capacity increase did not wake waiting request")
		}
		third := <-queued
		full(chatSelection)
		pool.SetDecisionConcurrency(1)
		if pool.Status()[0].ActiveRequests != 4 {
			t.Fatal("capacity decrease interrupted active requests")
		}
		for _, l := range []*AccountLease{first, second, third} {
			full(decisionTwo)
			if err := l.Release(); err != nil {
				t.Fatal(err)
			}
		}
		defer acquire(decisionTwo).Release()
		full(decisionOne)
		full(chatSelection)
	})
}

// 普通请求和其他决策模型仍走原有的 30 秒冷却，不借用新设置下额外的槽位。
func TestDecisionPolicyIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const id = "a"
		other := AccountSelection{ModelID: "other-decision", Method: decisionMethod}
		pool := decisionPool(1, id)
		account, _ := pool.Account(id)
		account.Models = append(account.Models, Model{ID: other.ModelID, Methods: []string{other.Method}})
		pool.SetDecisionConcurrency(4)
		service := NewPooledService(pool, NewClient(ClientOptions{}))
		ctx := ContextWithRequestQueuePolicy(t.Context(), func() bool { return true })
		for _, sel := range []AccountSelection{chatSelection, other} {
			_, err := withAccountAttempts(ctx, service, sel, sel.ModelID, nil, func(context.Context, string) (int, error) {
				method := "GenerateContent"
				if sel.Method == decisionMethod {
					method = "CreateDecision"
				}
				return 0, &RPCError{Method: method, StatusCode: 503}
			})
			if !UpstreamHighDemand(err) || time.Until(pool.AccountCooldownUntil(id, sel.ModelID)) != 30*time.Second {
				t.Fatalf("%s: unexpected cooldown, %v", sel.ModelID, err)
			}
		}
		time.Sleep(31 * time.Second)
		for _, sel := range []AccountSelection{chatSelection, other, other} {
			lease, err := pool.AcquireFor(ctx, sel)
			if err != nil {
				t.Fatal(err)
			}
			defer lease.Release()
			lease.ProofDone()
		}
		for _, sel := range []AccountSelection{chatSelection, other} {
			if _, err := pool.AcquireFor(ctx, sel); !errors.Is(err, ErrAccountSlotsUnavailable) {
				t.Fatalf("extra slot for %s: %v", sel.ModelID, err)
			}
		}
	})
}
