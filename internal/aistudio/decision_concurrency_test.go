package aistudio

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
)

var (
	decisionOne   = AccountSelection{ModelID: "gemini-decision-1", Method: "createDecision"}
	decisionTwo   = AccountSelection{ModelID: "gemini-decision-2", Method: "createDecision"}
	chatSelection = AccountSelection{ModelID: "gemini-3.8-flash", Method: "generateContent"}
)

func decisionPool(limit int, ids ...string) *AccountPool {
	var accounts []*Account
	for _, id := range ids {
		account := &Account{ID: id, Config: AccountConfig{Enabled: true}, State: AccountReady}
		for _, sel := range []AccountSelection{decisionOne, decisionTwo, chatSelection} {
			account.Models = append(account.Models, Model{ID: sel.ModelID, Methods: []string{sel.Method}})
		}
		accounts = append(accounts, account)
	}
	return NewAccountPool(accounts, limit)
}

func TestDecisionSlotsIndependent(t *testing.T) {
	const id = "a@example.test"
	pool := decisionPool(1, id)
	ctx := ContextWithRequestQueuePolicy(t.Context(), func() bool { return true })
	acquire := func(sel AccountSelection) *AccountLease {
		t.Helper()
		lease, err := pool.AcquireFor(ctx, sel)
		if err != nil {
			t.Fatalf("acquire %s: %v", sel.ModelID, err)
		}
		t.Cleanup(func() { _ = lease.Release() })
		return lease
	}
	full := func(sel AccountSelection) {
		t.Helper()
		if _, err := pool.AcquireFor(ctx, sel); !errors.Is(err, ErrAccountSlotsUnavailable) {
			t.Fatalf("expected %s slots full, got %v", sel.ModelID, err)
		}
	}
	// 两版共用两个 Decision 名额，即使普通限额只有 1。
	first := acquire(decisionOne)
	second := acquire(decisionTwo)
	full(decisionOne)
	if pool.SlotBusy(id) {
		t.Fatal("Decision occupied an ordinary slot")
	}
	for _, warm := range [][]string{nil, {id}} {
		groups, err := pool.ClassifyCandidates(ctx, chatSelection, warm)
		if err != nil || len(groups.WarmReady)+len(groups.StandbyReady) != 1 {
			t.Fatalf("chat unavailable: %+v, %v", groups, err)
		}
	}
	if _, err := pool.AcquireAccount(ctx, id); !errors.Is(err, ErrAccountSlotsUnavailable) {
		t.Fatalf("exclusive lease ignored active Decision requests: %v", err)
	}
	chat := acquire(chatSelection)
	chat.ProofDone()
	full(chatSelection)
	// 热更新只影响普通名额。
	pool.SetPerAccountConcurrency(2)
	acquire(chatSelection).ProofDone()
	full(chatSelection)
	full(decisionTwo)
	if got := pool.Status()[0].ActiveRequests; got != 4 {
		t.Fatalf("active requests = %d, want 4", got)
	}
	releaseHold := first.Retain()
	if err := first.Release(); err != nil {
		t.Fatal(err)
	}
	full(decisionTwo)
	if err := releaseHold(); err != nil {
		t.Fatal(err)
	}
	full(chatSelection)
	acquire(decisionTwo)
	if err := second.Release(); err != nil {
		t.Fatal(err)
	}
	acquire(decisionOne)
	full(decisionOne)
}

func TestDecisionSlotsConcurrentPerAccount(t *testing.T) {
	pool := decisionPool(3, "a@example.test", "b@example.test")
	var wg sync.WaitGroup
	for i := range 60 {
		sel := []AccountSelection{decisionOne, decisionTwo, chatSelection}[i%3]
		wg.Go(func() {
			lease, _, err := pool.TryAcquireFor(t.Context(), sel)
			if err != nil {
				t.Error(err)
			}
			if lease != nil {
				t.Cleanup(func() { _ = lease.Release() })
			}
		})
	}
	wg.Wait()
	for _, account := range pool.Status() {
		if account.ActiveRequests != 5 || !pool.SlotBusy(account.ID) {
			t.Fatalf("%s: got %d active requests, want 3 ordinary + 2 Decision", account.ID, account.ActiveRequests)
		}
	}
}

type decisionTestTransport struct {
	ProtectedTransport
	err error
}

func (tr *decisionTestTransport) DoProtectedDecision(context.Context, DecisionRequest, RPCRequest) (*RPCResponse, error) {
	if tr.err != nil {
		return nil, tr.err
	}
	return &RPCResponse{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {JSONProtobufContentType}},
		Body:       io.NopCloser(strings.NewReader(`[[["check",[0.9,null,null,[null,0.9]]]]]`)),
	}, nil
}

// 普通槽位全满且一个 Decision 在途时，第二个 Decision 仍能完成，失败后也应立即归还自己的名额。
func TestDecisionServiceReleasesSlotOnErrorAndSuccess(t *testing.T) {
	const id = "a@example.test"
	pool := decisionPool(1, id)
	ctx := ContextWithRequestQueuePolicy(t.Context(), func() bool { return true })
	for _, sel := range []AccountSelection{chatSelection, decisionOne} {
		lease, err := pool.AcquireFor(ctx, sel)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = lease.Release() })
	}
	tr := &decisionTestTransport{err: context.Canceled}
	client := NewClient(ClientOptions{Protected: tr})
	service := NewPooledService(pool, client)
	model := Model{ID: decisionTwo.ModelID, Methods: []string{"createDecision"}}
	client.setModelCatalog(id, modelCatalog{entries: map[string]modelEntry{model.ID: {model: model}}})
	req := DecisionRequest{
		Model:     "models/" + model.ID,
		Input:     []Part{{Text: "yes"}},
		Questions: []DecisionQuestion{{Key: "check", Type: "noul", Instructions: []string{"Is this yes?"}}},
	}
	if _, err := service.CreateDecision(ctx, req); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected transport cancellation, got %v", err)
	}
	tr.err = nil
	result, err := service.CreateDecision(ctx, req)
	if err != nil || len(result.Answers) != 1 || result.Answers[0].Noul != 0.9 {
		t.Fatalf("result = %+v, err = %v", result, err)
	}
	if pool.Status()[0].ActiveRequests != 2 || !pool.SlotBusy(id) {
		t.Fatal("expected only the original chat and Decision to remain active")
	}
}

func TestDecisionQueueWaitsForDecisionRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := decisionPool(2, "a@example.test")
		first, err := pool.AcquireFor(t.Context(), decisionOne)
		if err != nil {
			t.Fatal(err)
		}
		defer first.Release()
		second, err := pool.AcquireFor(t.Context(), decisionTwo)
		if err != nil {
			t.Fatal(err)
		}
		defer second.Release()
		result := make(chan error, 1)
		go func() {
			lease, err := pool.AcquireFor(t.Context(), decisionTwo)
			if lease != nil {
				err = lease.Release()
			}
			result <- err
		}()
		synctest.Wait()
		chat, err := pool.AcquireFor(ContextWithRequestQueuePolicy(t.Context(), func() bool { return true }), chatSelection)
		if err != nil {
			t.Fatal(err)
		}
		if err := chat.Release(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if len(result) != 0 {
			t.Fatal("ordinary release admitted a third Decision")
		}
		if err := first.Release(); err != nil {
			t.Fatal(err)
		}
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	})
}

// 已授权 Drive 的账号即使两个 Decision 槽位都在用，普通上传仍按空闲账号优先选择它。
func TestDecisionSlotsPreserveDriveUploadPriority(t *testing.T) {
	const granted, unknown, denied = "granted@example.test", "unknown@example.test", "denied@example.test"
	pool := decisionPool(1, unknown, granted, denied)
	pool.byID[granted].runtime.Drive = DriveGranted
	pool.byID[denied].runtime.Drive = DriveDenied
	ctx := ContextWithRequestQueuePolicy(t.Context(), func() bool { return true })
	acquire := func(sel AccountSelection) {
		t.Helper()
		sel.AccountID = granted
		lease, err := pool.AcquireFor(ctx, sel)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = lease.Release() })
	}
	acquire(decisionOne)
	acquire(decisionTwo)
	ids, err := pool.fileUploadAccountIDs(ctx)
	if err != nil || len(ids) != 2 || ids[0] != granted || ids[1] != unknown {
		t.Fatalf("Decision slots full: %v, %v", ids, err)
	}
	acquire(chatSelection)
	ids, err = pool.fileUploadAccountIDs(ctx)
	if err != nil || len(ids) != 2 || ids[0] != unknown || ids[1] != granted {
		t.Fatalf("ordinary slot full: %v, %v", ids, err)
	}
}
