package aistudio

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

const subscriptionTestMessage = "Your Google AI subscription does not include access to this model."

func TestSubscriptionDenialClassification(t *testing.T) {
	for _, tc := range []struct {
		status, code int
		msg          string
		want         bool
	}{
		{403, 7, subscriptionTestMessage, true},
		{403, 7, "Permission denied", false},
		{403, 7, "The caller does not have permission", false},
		{401, 7, subscriptionTestMessage, false},
		{403, 3, subscriptionTestMessage, false},
		{429, 8, subscriptionTestMessage, false},
	} {
		rpc := &RPCError{Method: "GenerateContent", StatusCode: tc.status, Code: int64(tc.code), Message: tc.msg}
		if SubscriptionDenied(fmt.Errorf("wrapped: %w", rpc)) != tc.want || RecordedSubscriptionDenial(rpc.Error()) != tc.want {
			t.Fatalf("misclassified %v", rpc)
		}
		if tc.status == 403 && RecordedSubscriptionDenial(rpc.StatusError()) != tc.want {
			t.Fatalf("status form: %v", rpc)
		}
	}
	if SubscriptionDenied(errors.New(subscriptionTestMessage)) || RecordedSubscriptionDenial(subscriptionTestMessage) {
		t.Fatal("untyped failure matched")
	}
}

func subscriptionAccount(id string) *Account {
	return &Account{ID: id, State: AccountReady, Config: AccountConfig{Enabled: true, Label: id}, BenefitTier: BenefitTierPro, runtime: accountRuntimeState{BenefitTier: BenefitTierPro},
		Models: []Model{{ID: "image", Methods: []string{"generateContent"}, CapabilityOptions: map[string][]string{"aliases": {"image-alias"}}}, {ID: "text", Methods: []string{"generateContent"}}}}
}

func requireSubscriptionExcluded(t *testing.T, p *AccountPool, sel AccountSelection) {
	t.Helper()
	for _, ctx := range []context.Context{t.Context(), ContextWithRequestQueuePolicy(t.Context(), func() bool { return true })} {
		var cooling *AllCoolingError
		if _, err := p.ClassifyCandidates(ctx, sel, nil); !errors.As(err, &cooling) || cooling.HTTPStatus() != 503 || cooling.Reason != SubscriptionDenialReason {
			t.Fatalf("classify %+v: %v", sel, err)
		}
		if l, _, err := p.TryAcquireFor(ctx, sel); l != nil || !errors.As(err, &cooling) {
			t.Fatalf("lease %+v: %v", sel, err)
		}
	}
}

func TestSubscriptionDenialIsolationAndExpiry(t *testing.T) {
	a, b := subscriptionAccount("a@example.test"), subscriptionAccount("b@example.test")
	p := NewAccountPool([]*Account{a, b}, 3)
	sel := AccountSelection{ModelID: "image", Method: "generateContent", AccountID: a.ID}
	l, err := p.AcquireFor(t.Context(), sel)
	if err != nil {
		t.Fatal(err)
	}
	// 固定为同一时刻，复现取租约与后续拒绝落在同一个时钟刻度的情况。
	at := l.CheckedAt()
	until, err := l.MarkSubscriptionDenied("models/image-alias", at)
	if err != nil || !until.Equal(at.Add(24*time.Hour)) || !l.CoolingDown("image") {
		t.Fatal(until, err)
	}
	if err := l.Release(); err != nil {
		t.Fatal(err)
	}
	requireSubscriptionExcluded(t, p, sel)
	alias := sel
	alias.ModelID = "image-alias"
	alias.IgnoreQuotaCooldown = true
	requireSubscriptionExcluded(t, p, alias)
	if slices.Contains(p.AdminStatus()[0].CallableModels, "image") {
		t.Fatal("denied model shown as callable")
	}
	if err := p.BindResourceKind("files/one", a.ID, "file"); err != nil {
		t.Fatal(err)
	}
	resource := sel
	resource.AccountID = ""
	resource.ResourceID = "files/one"
	requireSubscriptionExcluded(t, p, resource)
	for _, s := range []AccountSelection{{ModelID: "text", AccountID: a.ID}, {ModelID: "image"}} {
		got, err := p.AcquireFor(t.Context(), s)
		if err != nil || (s.ModelID == "image" && got.Account() != b) || (s.ModelID == "text" && got.Account() != a) {
			t.Fatalf("selection %+v: %v", s, err)
		}
		_ = got.Release()
	}
	if _, err = p.MarkModelAccessVerifiedIfGeneration(a.ID, "image", l.ModelAccessGeneration(), l.CheckedAt()); err != nil {
		t.Fatal(err)
	}
	requireSubscriptionExcluded(t, p, sel)
	key := subscriptionKey(a, "image")
	a.runtime.ModelAccess[key] = ModelAccess{State: subscriptionDenied, CheckedAt: at.Add(-24 * time.Hour)}
	first, err := p.AcquireFor(t.Context(), sel)
	if err != nil || !first.SubscriptionProbe() {
		t.Fatal("probe not claimed", err)
	}
	first.ProofDone()
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			other, _, e := p.TryAcquireFor(t.Context(), sel)
			if e != nil || other != nil {
				t.Errorf("duplicate recheck or error: lease=%v err=%v", other != nil, e)
			}
		})
	}
	wg.Wait()
	if _, err = p.MarkModelAccessVerifiedIfGeneration(a.ID, "image", first.ModelAccessGeneration(), first.CheckedAt()); err != nil {
		t.Fatal(err)
	}
	_ = first.Release()
	again, err := p.AcquireFor(t.Context(), sel)
	if err != nil || again.SubscriptionProbe() {
		t.Fatal("success did not restore normal access", err)
	}
	_ = again.Release()
}

func TestSubscriptionHistoryPersistence(t *testing.T) {
	a := subscriptionAccount("a@example.test")
	a.Directory = filepath.Join(t.TempDir(), "one")
	a.RuntimePath = filepath.Join(a.Directory, "runtime-state.json")
	if err := os.Mkdir(a.Directory, 0700); err != nil {
		t.Fatal(err)
	}
	p := NewAccountPool([]*Account{a}, 2)
	sel := AccountSelection{ModelID: "image", Method: "generateContent"}
	now := time.Now().UTC()
	at := now.Add(-3 * time.Hour)
	history := []SubscriptionHistory{
		{Account: a.ID, Model: "models/image-alias", DeniedAt: at},
		{Account: a.ID, Model: "image", SucceededAt: at.Add(-time.Minute)},
		{Account: a.ID, Model: "text", DeniedAt: at, SucceededAt: at.Add(time.Minute)},
		{Account: a.ID, Model: "expired", DeniedAt: now.Add(-24 * time.Hour)},
		{Account: "missing", Model: "other", DeniedAt: at},
	}
	n, err := p.SeedSubscriptionDenials(history, now)
	if n != 1 || err != nil {
		t.Fatal(n, err)
	}
	reloaded := subscriptionAccount(a.ID)
	reloaded.Directory = a.Directory
	reloaded.RuntimePath = a.RuntimePath
	reloaded.runtime, err = readRuntime(a.RuntimePath)
	if err != nil {
		t.Fatal(err)
	}
	p = NewAccountPool([]*Account{reloaded}, 2)
	requireSubscriptionExcluded(t, p, sel)
	if n, err = p.SeedSubscriptionDenials(history, now.Add(time.Hour)); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	if _, until := reloaded.subscription("image"); !until.Equal(at.Add(24 * time.Hour)) {
		t.Fatal("restart extended denial", until)
	}
	if err = p.ClearCooldown(a.ID, "subscription:image"); err != nil {
		t.Fatal(err)
	}
	if n, err = p.SeedSubscriptionDenials(history, now); n != 0 || err != nil {
		t.Fatal("manual reset lost", n, err)
	}
	if _, until := reloaded.subscription("image"); !until.IsZero() {
		t.Fatal(until)
	}
}

func TestSubscriptionRecheckRenewalAndTierChange(t *testing.T) {
	a := subscriptionAccount("one@example.test")
	p := NewAccountPool([]*Account{a}, 2)
	if err := p.SetCatalog(a.ID, BenefitTierPro, a.Models); err != nil {
		t.Fatal(err)
	}
	sel := AccountSelection{ModelID: "image", Method: "generateContent"}
	key := subscriptionKey(a, "image")
	a.runtime.ModelAccess[key] = ModelAccess{State: subscriptionDenied, CheckedAt: time.Now().Add(-25 * time.Hour)}
	for i := 0; i < 2; i++ {
		l, err := p.AcquireFor(t.Context(), sel)
		if err != nil || !l.SubscriptionProbe() {
			t.Fatal("probe unavailable", err)
		}
		if i == 1 {
			at := time.Now()
			until, err := l.MarkSubscriptionDenied("image", at)
			if err != nil || !until.Equal(at.Add(24*time.Hour)) {
				t.Fatal("renewal", err, until)
			}
		}
		if err = l.Release(); err != nil {
			t.Fatal(err)
		}
	}
	requireSubscriptionExcluded(t, p, sel)
	if err := p.SetCatalog(a.ID, BenefitTierPro, append(a.Models, Model{ID: "third", Methods: []string{"generateContent"}})); err != nil {
		t.Fatal(err)
	}
	requireSubscriptionExcluded(t, p, sel)
	if err := p.SetCatalog(a.ID, BenefitTierUltra, a.Models); err != nil {
		t.Fatal(err)
	}
	l, err := p.AcquireFor(t.Context(), sel)
	if err != nil || l.SubscriptionProbe() {
		t.Fatal("stale after upgrade", err)
	}
	_ = l.Release()
}

func TestSubscriptionPooledServiceScopeAndBudget(t *testing.T) {
	a, b, c := subscriptionAccount("a@example.test"), subscriptionAccount("b@example.test"), subscriptionAccount("c@example.test")
	p := NewAccountPool([]*Account{a, b, c}, 2)
	p.SetSubscriptionSwitches(1)
	s := NewPooledService(p, NewClient(ClientOptions{}))
	sel := AccountSelection{ModelID: "image", Method: "generateContent"}
	var tried []string
	_, err := withAccountAttempts(t.Context(), s, sel, "image", nil, func(_ context.Context, id string) (string, error) {
		tried = append(tried, id)
		return "", &RPCError{StatusCode: 403, Code: 7, Message: subscriptionTestMessage}
	})
	if err == nil || !slices.Equal(tried, []string{a.ID, b.ID}) {
		t.Fatalf("wrong attempts %v %v", tried, err)
	}
	ctx := ContextWithAccountScope(t.Context(), []string{a.ID, b.ID})
	if lease, _, e := p.TryAcquireFor(ctx, sel); e == nil || lease != nil {
		t.Fatal("escaped bound accounts")
	}
	l, e := p.AcquireFor(t.Context(), sel)
	if e != nil || l.Account() != c {
		t.Fatal("remaining usable account", e)
	}
	_ = l.Release()
}
