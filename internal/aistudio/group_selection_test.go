package aistudio

import (
	"errors"
	"slices"
	"testing"
	"time"
)

func TestGroupDecisionSlotsAndProof(t *testing.T) {
	p := decisionPool(2, "account@example.test")
	ctx := ContextWithRequestQueuePolicy(t.Context(), func() bool { return true })
	group := AccountSelection{Method: "generateContent", Models: []AccountSelection{chatSelection}}
	acquire := func(sel AccountSelection) *AccountLease {
		t.Helper()
		lease, err := p.AcquireFor(ctx, sel)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = lease.Release() })
		return lease
	}
	acquire(decisionOne)
	acquire(decisionTwo)
	first := acquire(group)
	if _, err := p.AcquireFor(ctx, group); !errors.Is(err, ErrAccountSlotsUnavailable) {
		t.Fatalf("group queued behind a pending proof: %v", err)
	}
	first.ProofDone()
	acquire(group).ProofDone()
	if _, err := p.AcquireFor(ctx, chatSelection); !errors.Is(err, ErrAccountSlotsUnavailable) {
		t.Fatalf("ordinary slots overbooked: %v", err)
	}
}

func TestGroupPlanRecheckRespectsSearchCooldown(t *testing.T) {
	ctx, p, a, sel := recheckFixture(t)
	sel.GoogleSearch = true
	group := AccountSelection{Method: sel.Method, Models: []AccountSelection{sel}, RequestSize: sel.RequestSize}
	a.runtime.Cooldowns[SearchCooldownScope] = CooldownState{Until: time.Now().Add(time.Hour), Reason: DailyLimitKind}
	if groups, err := p.ClassifyCandidates(ctx, group, nil); err != nil || len(groups.PlanRecheckIDs) != 0 {
		t.Fatalf("search cooldown bypassed: %+v %v", groups, err)
	}
	group.Models[0].GoogleSearch = false
	if groups, err := p.ClassifyCandidates(ctx, group, nil); err != nil || !slices.Equal(groups.PlanRecheckIDs, []string{a.ID}) {
		t.Fatalf("non-search model lost its recheck: %+v %v", groups, err)
	}
	group.PlanRecheck = true
	lease, err := p.AcquireFor(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	if !lease.PlanRecheck() || lease.CoolingDown(sel.ModelID) || lease.GoogleSearch() {
		t.Fatal("lost model-specific recheck on the lease")
	}
	if another, _, err := p.TryAcquireFor(ctx, group); err != nil || another != nil {
		t.Fatalf("duplicate recheck: %v %v", another, err)
	}
}

func TestGroupMemberSubscriptionProbe(t *testing.T) {
	a := subscriptionAccount("account@example.test")
	p := NewAccountPool([]*Account{a}, 3)
	group := AccountSelection{Method: "generateContent", Models: []AccountSelection{{ModelID: "image"}, {ModelID: "text"}}, IgnoreQuotaCooldown: true}
	ctx := ContextWithRequestQueuePolicy(t.Context(), func() bool { return true })
	acquire := func(want string) *AccountLease {
		t.Helper()
		l, err := p.AcquireFor(ctx, group)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = l.Release() })
		l.ProofDone()
		if l.ModelID() != want {
			t.Fatalf("got %q want %q", l.ModelID(), want)
		}
		return l
	}
	key := subscriptionKey(a, "image")
	a.runtime.ModelAccess = map[string]ModelAccess{key: {State: subscriptionDenied, CheckedAt: time.Now()}}
	if err := acquire("text").Release(); err != nil {
		t.Fatal(err)
	}
	a.runtime.ModelAccess[key] = ModelAccess{State: subscriptionDenied, CheckedAt: time.Now().Add(-25 * time.Hour)}
	probe := acquire("image")
	acquire("text")
	if err := probe.Release(); err != nil {
		t.Fatal(err)
	}
	acquire("image")
}
