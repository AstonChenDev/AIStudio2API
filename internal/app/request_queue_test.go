package app

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/aistudio"
	"github.com/Mag1cFall/AIStudio2API/internal/api"
)

func TestPublicRequestsRejectFullModelWithoutQueue(t *testing.T) {
	service, pool := requestQueueTestService(t)
	lease, err := pool.AcquireFor(t.Context(), aistudio.AccountSelection{ModelID: "gemini-3.8-flash"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lease.Release() })

	handler := api.NewHandler(service, api.Config{
		APIKeys:              func() string { return "" },
		RequestQueueDisabled: func() bool { return true },
	})
	for _, test := range []struct {
		name string
		path string
		body string
	}{
		{"chat", "/v1/chat/completions", `{"model":"gemini-3.8-flash","messages":[{"role":"user","content":"hello"}]}`},
		{"chat stream", "/v1/chat/completions", `{"model":"gemini-3.8-flash","stream":true,"messages":[{"role":"user","content":"hello"}]}`},
		{"responses", "/v1/responses", `{"model":"gemini-3.8-flash","input":"hello"}`},
		{"responses background", "/v1/responses", `{"model":"gemini-3.8-flash","input":"hello","background":true}`},
		{"responses background stream", "/v1/responses", `{"model":"gemini-3.8-flash","input":"hello","background":true,"stream":true}`},
		{"anthropic", "/v1/messages", `{"model":"gemini-3.8-flash","max_tokens":32,"messages":[{"role":"user","content":"hello"}]}`},
		{"gemini stream", "/v1beta/models/gemini-3.8-flash:streamGenerateContent?alt=sse", `{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			request := httptest.NewRequestWithContext(ctx, http.MethodPost, test.path, strings.NewReader(test.body))
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != http.StatusServiceUnavailable || !strings.Contains(response.Body.String(), aistudio.ErrAccountSlotsUnavailable.Error()) {
				t.Fatalf("status = %d, body = %s", response.Code, response.Body)
			}
			assertNoDispatchWaiter(t, service)
		})
	}
}

func TestDecisionNoQueueRejectsWhenOnlyDecisionSlotsAreFull(t *testing.T) {
	service, pool := requestQueueTestService(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	holdCtx := aistudio.ContextWithRequestQueuePolicy(ctx, func() bool { return true })
	for range 2 {
		lease, err := pool.AcquireFor(holdCtx, aistudio.AccountSelection{ModelID: "gemini-decision-2", Method: "createDecision"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = lease.Release() })
	}
	handler := api.NewHandler(service, api.Config{
		APIKeys:              func() string { return "" },
		RequestQueueDisabled: func() bool { return true },
	})
	body := `{"model":"gemini-decision-2","input":"yes","questions":{"check":{"type":"noul","instructions":"Is this yes?"}}}`
	request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1beta/decisions", strings.NewReader(body))
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusServiceUnavailable || !strings.Contains(response.Body.String(), aistudio.ErrAccountSlotsUnavailable.Error()) {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body)
	}
	if pool.SlotBusy("target@example.test") {
		t.Fatal("ordinary capacity was consumed")
	}
	assertNoDispatchWaiter(t, service)
}

func TestNoQueueDoesNotWaitForModelCooldown(t *testing.T) {
	service, pool := requestQueueTestService(t)
	const model = "gemini-3.8-flash"
	const accountID = "target@example.test"
	now := time.Now()
	if err := pool.MarkCooldownIfGeneration(accountID, model, pool.ModelAccessGeneration(accountID), now, now.Add(30*time.Second), "test cooldown"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	ctx = aistudio.ContextWithRequestQueuePolicy(ctx, func() bool { return true })
	selection := aistudio.AccountSelection{ModelID: model, Method: "generateContent"}
	_, err := service.acquireWarmLease(ctx, selection, true, new(int), new(time.Duration))
	if !errors.Is(err, aistudio.ErrAccountSlotsUnavailable) {
		t.Fatalf("error = %v", err)
	}
	assertNoDispatchWaiter(t, service)
}

func TestNoQueueUsesFreeSlotAfterProof(t *testing.T) {
	_, pool := requestQueueTestService(t)
	pool.SetPerAccountConcurrency(2)
	ctx := aistudio.ContextWithRequestQueuePolicy(t.Context(), func() bool { return true })
	selection := aistudio.AccountSelection{ModelID: "gemini-3.8-flash", Method: "generateContent"}
	first, err := pool.AcquireFor(ctx, selection)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = first.Release() })
	if _, err := pool.AcquireFor(ctx, selection); !errors.Is(err, aistudio.ErrAccountSlotsUnavailable) {
		t.Fatalf("second request while proof is busy: %v", err)
	}
	first.ProofDone()
	second, err := pool.AcquireFor(ctx, selection)
	if err != nil {
		t.Fatalf("second request after proof: %v", err)
	}
	if err := second.Release(); err != nil {
		t.Fatal(err)
	}
}

func TestEnablingNoQueueReleasesWaitingRequest(t *testing.T) {
	service, pool := requestQueueTestService(t)
	selection := aistudio.AccountSelection{ModelID: "gemini-3.8-flash", Method: "generateContent"}
	lease, err := pool.AcquireFor(t.Context(), selection)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lease.Release() })

	var noQueue atomic.Bool
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	ctx = aistudio.ContextWithRequestQueuePolicy(ctx, noQueue.Load)
	result := make(chan error, 1)
	go func() {
		_, err := service.acquireWarmLease(ctx, selection, false, new(int), new(time.Duration))
		result <- err
	}()
	for {
		service.workers.dispatch.mu.Lock()
		waiting := len(service.workers.dispatch.waiters) > 0
		service.workers.dispatch.mu.Unlock()
		if waiting {
			break
		}
		select {
		case err := <-result:
			t.Fatalf("returned before queue was disabled: %v", err)
		case <-ctx.Done():
			t.Fatal("request did not enter the queue")
		case <-time.After(time.Millisecond):
		}
	}
	noQueue.Store(true)
	service.workers.dispatch.wakeHeads()
	if err := <-result; !errors.Is(err, aistudio.ErrAccountSlotsUnavailable) {
		t.Fatalf("error = %v", err)
	}
	assertNoDispatchWaiter(t, service)
}

func assertNoDispatchWaiter(t *testing.T, service *trackedService) {
	t.Helper()
	service.workers.dispatch.mu.Lock()
	defer service.workers.dispatch.mu.Unlock()
	if len(service.workers.dispatch.waiters) != 0 {
		t.Fatal("request was left in the dispatch queue")
	}
}

func requestQueueTestService(t *testing.T) (*trackedService, *aistudio.AccountPool) {
	t.Helper()
	readyAccount := func(id string, model string) *aistudio.Account {
		return &aistudio.Account{
			ID: id, State: aistudio.AccountReady, Config: aistudio.AccountConfig{Label: id, Enabled: true},
			Models: []aistudio.Model{{ID: model, Name: "models/" + model, Methods: []string{"generateContent"}}},
		}
	}
	target := readyAccount("target@example.test", "gemini-3.8-flash")
	target.Models = append(target.Models, aistudio.Model{ID: "gemini-decision-2", Name: "models/gemini-decision-2", Methods: []string{"createDecision"}})
	pool := aistudio.NewAccountPool([]*aistudio.Account{
		target,
		readyAccount("other@example.test", "gemini-3.6-flash"),
	}, 1)
	requests := newRequestRegistry()
	t.Cleanup(requests.close)
	workers := &accountWorkerManager{pool: pool, dispatch: newDispatchQueue()}
	service := newTrackedService(t.Context(), aistudio.NewPooledService(pool, aistudio.NewClient(aistudio.ClientOptions{})), pool, requests, workers, time.Minute)
	service.state.Store(serviceRunning)
	service.dataContext = t.Context()
	return service, pool
}
