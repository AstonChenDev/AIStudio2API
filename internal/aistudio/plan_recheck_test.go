package aistudio

import (
	"context"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"
)

const recheckModel = "gemini-example"
const recheckMessage = "You've reached your usage limit for this model (resets in 8 hours, 20 minutes). Retry with an alternative Gemini model."

func recheckFixture(t *testing.T) (context.Context, *AccountPool, *Account, AccountSelection) {
	t.Helper()
	account := &Account{ID: "a@example.test", State: AccountReady, Config: AccountConfig{Enabled: true}, Models: []Model{{ID: recheckModel, Methods: []string{"generateContent"}}}}
	pool := NewAccountPool([]*Account{account}, 2)
	now := time.Now()
	cooldown, ok := QuotaCooldownForError(&RPCError{StatusCode: 429, Method: "GenerateContent", Code: 8, Message: recheckMessage}, now)
	if !ok || cooldown.Kind != PlanLimitKind {
		t.Fatal(cooldown)
	}
	account.runtime.Cooldowns[recheckModel] = CooldownState{Until: cooldown.Until, Reason: cooldown.Reason, RejectedSize: 1024, RejectedUntil: now.Add(-time.Minute), RejectedLevel: 1}
	sel := AccountSelection{ModelID: recheckModel, Method: "generateContent", RequestSize: 2048}
	return ContextWithRequestQueuePolicy(t.Context(), func() bool { return true }), pool, account, sel
}

func TestPlanRecheckEligibility(t *testing.T) {
	ctx, p, a, sel := recheckFixture(t)
	base := a.runtime.Cooldowns[recheckModel]
	groups, err := p.ClassifyCandidates(ctx, sel, nil)
	if err != nil || !slices.Equal(groups.PlanRecheckIDs, []string{a.ID}) || len(groups.StandbyReady) != 0 {
		t.Fatalf("ordinary groups %+v err=%v", groups, err)
	}
	if l, _, err := p.TryAcquireFor(ctx, sel); err != nil || l != nil {
		t.Fatal("normal selection should not include a limited account", err)
	}
	sel.PlanRecheck = true
	l, _, err := p.TryAcquireFor(ctx, sel)
	if err != nil || l == nil || !l.PlanRecheck() || l.CoolingDown(recheckModel) {
		t.Fatalf("no eligible recheck %v %v", l, err)
	}
	a.runtime.Cooldowns["other"] = base
	if !l.CoolingDown("other") {
		t.Fatal("recheck leaked to a different model")
	}
	// 取号后收到新拒绝时，发送前的检查也必须拦截。
	a.runtime.Cooldowns[recheckModel] = base.withRejection(base, sel.RequestSize, time.Now())
	if !l.CoolingDown(recheckModel) {
		t.Fatal("new rejection during preparation ignored")
	}
	if err := l.Release(); err != nil {
		t.Fatal(err)
	}
}

func TestPlanRecheckExclusions(t *testing.T) {
	for _, tc := range []string{"daily", "zero", "permission", "global", "short", "fallback", "waiting", "missing", "busy", "unknown size", "scope", "channel", "api key", "model binding", "fixed account", "disabled"} {
		t.Run(tc, func(t *testing.T) {
			ctx, p, a, sel := recheckFixture(t)
			c := a.runtime.Cooldowns[recheckModel]
			switch tc {
			case "daily":
				c.Reason = DailyLimitKind + ": " + recheckMessage
			case "zero":
				c.Reason = "无配额: " + recheckMessage
			case "permission":
				c.Reason = AccountRejectionKind + ": " + recheckMessage
			case "global":
				a.runtime.Cooldowns[globalCooldownKey] = c
			case "short":
				c.Reason = ShortLimitKind + ": " + recheckMessage
			case "fallback":
				c.Fallback = &CooldownState{Until: c.Until, Reason: "分钟限额: wait"}
			case "waiting":
				c.RejectedUntil = time.Now().Add(time.Minute)
				sel.RequestSize = 1
			case "missing":
				c.RejectedUntil = time.Time{}
			case "busy":
				a.active = 1
			case "unknown size":
				sel.RequestSize = 0
			case "scope":
				sel.ModelAccessScope = "count:" + recheckModel
			case "channel":
				p.SetModelChannels(map[string]Channel{recheckModel: ChannelBuild})
			case "api key":
				p.SetAPIKeyAccounts(map[string][]string{"key": {"other"}})
				ctx = ContextWithAPIKey(ctx, "key")
			case "model binding":
				p.SetModelAccounts(map[string][]string{recheckModel: {"other"}})
			case "fixed account":
				sel.AccountID = "other"
			case "disabled":
				a.Config.Enabled = false
			}
			a.runtime.Cooldowns[recheckModel] = c
			groups, _ := p.ClassifyCandidates(ctx, sel, nil)
			if len(groups.PlanRecheckIDs) > 0 {
				t.Fatalf("unexpected candidate %v", groups)
			}
			sel.PlanRecheck = true
			if l, _, _ := p.TryAcquireFor(ctx, sel); l != nil {
				_ = l.Release()
				t.Fatal("unexpected lease")
			}
		})
	}
}

func TestPlanRecheckBackoff(t *testing.T) {
	now := time.Now()
	c := CooldownState{Until: now.Add(12 * time.Hour), Reason: PlanLimitKind + ": " + recheckMessage}
	for _, minutes := range []int{5, 15, 30, 60, 60} {
		c = c.withRejection(c, 2048, now)
		until := now.Add(time.Duration(minutes) * time.Minute)
		if !c.RejectedUntil.Equal(until) || c.planRecheckDue(until.Add(-time.Millisecond)) || !c.planRecheckDue(until) {
			t.Fatalf("expected %dm: %+v", minutes, c)
		}
		now = until
	}
	for _, rpc := range []*RPCError{
		{Message: recheckMessage, RetryDelay: time.Hour},
		{Message: recheckMessage, Metadata: map[string]string{"quota_unit": "1/d/{model}"}},
		{Message: recheckMessage + " limit: 0"},
		{Message: recheckMessage + " Retry after 2 hours."},
	} {
		rpc.StatusCode = http.StatusTooManyRequests
		q, ok := QuotaCooldownForError(rpc, now)
		if !ok {
			t.Fatal("expected quota")
		}
		c.Reason = q.Reason
		if c.planRecheckDue(now) {
			t.Fatalf("must honor %v", rpc)
		}
	}
}

func TestPlanRecheckConcurrent(t *testing.T) {
	ctx, p, a, sel := recheckFixture(t)
	sel.PlanRecheck = true
	var wg sync.WaitGroup
	var leases = make(chan *AccountLease, 24)
	for range cap(leases) {
		wg.Go(func() {
			l, _, err := p.TryAcquireFor(ctx, sel)
			if err != nil {
				t.Error(err)
			}
			if l != nil {
				l.ProofDone()
				leases <- l
			}
		})
	}
	wg.Wait()
	if len(leases) != 1 {
		t.Fatalf("got %d leases", len(leases))
	}
	l := <-leases
	if err := l.Release(); err != nil {
		t.Fatal(err)
	}
	if next, _, _ := p.TryAcquireFor(ctx, sel); next != nil {
		t.Fatal("immediate repeat after cancellation")
	}
	if _, err := p.MarkModelAccessVerifiedIfGeneration(a.ID, recheckModel, l.ModelAccessGeneration(), l.CheckedAt()); err != nil {
		t.Fatal(err)
	}
	sel.PlanRecheck = false
	normal, _, err := p.TryAcquireFor(ctx, sel)
	if normal == nil || normal.PlanRecheck() || err != nil {
		t.Fatal("ordinary scheduling did not resume", err)
	}
	_ = normal.Release()
}

// 同一套餐窗口返回第二次 429 后，沿用原恢复时间，并把拒绝退避升级到 15 分钟。
func TestPlanRecheckSecondRejection(t *testing.T) {
	ctx, p, a, sel := recheckFixture(t)
	before := a.runtime.Cooldowns[recheckModel]
	sel.PlanRecheck = true
	lease, err := p.AcquireFor(ctx, sel)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	q, _ := QuotaCooldownForError(&RPCError{Method: "GenerateContent", StatusCode: 429, Code: 8, Message: recheckMessage}, now)
	q.RequestSize = sel.RequestSize
	if _, _, err = p.MarkQuotaCooldownIfGeneration(a.ID, recheckModel, lease.ModelAccessGeneration(), now, q); err != nil {
		t.Fatal(err)
	}
	if err = lease.Release(); err != nil {
		t.Fatal(err)
	}
	updated := a.runtime.Cooldowns[recheckModel]
	if !updated.Until.Equal(before.Until) || updated.RejectedLevel != 2 || updated.RejectedSize != sel.RequestSize ||
		updated.RejectedUntil.Before(now.Add(15*time.Minute)) || updated.RejectedUntil.After(time.Now().Add(15*time.Minute)) {
		t.Fatalf("unexpected backoff %+v", updated)
	}
	// 用新账户池模拟进程重启，不继承进程内防抖状态。
	reloaded := &Account{ID: a.ID, State: AccountReady, Config: a.Config, Models: a.Models, runtime: cloneRuntime(a.runtime)}
	p = NewAccountPool([]*Account{reloaded}, 2)
	sel.RequestSize = 1
	if _, err = p.AcquireFor(ctx, sel); err != ErrAccountSlotsUnavailable {
		t.Fatalf("smaller repeat during backoff: %v", err)
	}
	sel.PlanRecheck = false
	sel.IgnoreQuotaCooldown = true
	// 已有的排队模式按请求大小回退，行为不变。
	ordinary, err := p.AcquireFor(t.Context(), sel)
	if err != nil || ordinary.PlanRecheck() {
		t.Fatalf("queued fallback %v", err)
	}
	_ = ordinary.Release()
}
