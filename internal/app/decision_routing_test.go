package app

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/aistudio"
	"github.com/Mag1cFall/AIStudio2API/internal/api"
)

func TestDecisionWorkerSnapshot(t *testing.T) {
	service, _ := requestQueueTestService(t)
	manager := service.workers
	manager.accounts = map[string]*accountWorker{
		"ready":   {id: "ready"},
		"cold":    {id: "cold"},
		"closing": {id: "closing", closing: true},
		"leased":  {id: "leased", busyUntil: time.Now().Add(time.Minute)},
		"cleanup": {id: "cleanup", cleanupWorker: new(aistudio.NativeWorker)},
		"expired": {id: "expired", busyUntil: time.Now().Add(-time.Minute)},
	}
	manager.openings = map[string]chan struct{}{"opening": make(chan struct{})}
	manager.victims = map[string]struct{}{"evicting": {}}
	service.readyWarmAccountIDs = func() []string { return []string{"ready", "closing", "opening", "evicting"} }
	states := service.decisionWorkerStates()
	if states["ready"] != aistudio.DecisionWorkerReady || states["cold"] != 0 || states["expired"] != 0 {
		t.Fatalf("wrong warm or cold state: %v", states)
	}
	for _, id := range []string{"opening", "closing", "evicting", "leased", "cleanup"} {
		if states[id] != aistudio.DecisionWorkerUnavailable {
			t.Fatalf("%s eligible: %v", id, states)
		}
	}
	delete(manager.openings, "opening")
	if service.decisionWorkerStates()["opening"] != aistudio.DecisionWorkerReady {
		t.Fatal("finished worker opening still blocks new requests")
	}
}

func TestDecisionNoQueueDoesNotWaitForOpeningWorker(t *testing.T) {
	service, pool := requestQueueTestService(t)
	service.workers.openings = map[string]chan struct{}{"target@example.test": make(chan struct{})}
	handler := api.NewHandler(service, api.Config{
		APIKeys:              func() string { return "" },
		RequestQueueDisabled: func() bool { return true },
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1beta/decisions", strings.NewReader(
		`{"model":"gemini-decision-2","input":"yes","questions":{"check":{"type":"noul","instructions":"Is this yes?"}}}`))
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	if ctx.Err() != nil || resp.Code != http.StatusServiceUnavailable || !strings.Contains(resp.Body.String(), aistudio.ErrAccountSlotsUnavailable.Error()) {
		t.Fatalf("status %d, body %s, ctx %v", resp.Code, resp.Body, ctx.Err())
	}
	if active, last := pool.Activity("target@example.test"); active || !last.IsZero() {
		t.Fatal("acquired an account whose worker is still opening")
	}
	assertNoDispatchWaiter(t, service)
}
