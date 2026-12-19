package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/aistudio"
	"github.com/Mag1cFall/AIStudio2API/internal/api"
	"github.com/Mag1cFall/AIStudio2API/internal/config"
)

type subscriptionFixture struct {
	*aistudio.PooledService
	mu       sync.Mutex
	attempts []string
	failures int
	late     bool
	png      []byte
}

func denialRPC() *aistudio.RPCError {
	return &aistudio.RPCError{StatusCode: 403, Code: 7, Method: "GenerateContent", Message: "Your Google AI subscription does not include access to this model."}
}

func (f *subscriptionFixture) Generate(_ context.Context, r aistudio.GenerateRequest) (<-chan aistudio.Event, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attempts = append(f.attempts, r.AccountID)
	fail := len(f.attempts) <= f.failures
	if fail && !f.late {
		return nil, denialRPC()
	}
	out := make(chan aistudio.Event, 2)
	if f.png != nil {
		out <- aistudio.Event{Kind: aistudio.EventMedia, Part: aistudio.Part{InlineData: &aistudio.Blob{MIME: "image/png", Data: f.png}, ThoughtSignature: "signature-for-test"}}
	} else {
		out <- aistudio.Event{Kind: aistudio.EventText, Part: aistudio.Part{Text: "ok"}}
	}
	if fail {
		out <- aistudio.Event{Kind: aistudio.EventError, Err: denialRPC()}
	} else {
		out <- aistudio.Event{Kind: aistudio.EventFinish, FinishReason: "STOP"}
	}
	close(out)
	return out, nil
}

func subscriptionService(t *testing.T, n, failures int) (*trackedService, *subscriptionFixture) {
	t.Helper()
	var accounts []*aistudio.Account
	for i := range n {
		id := fmt.Sprintf("account%02d@example.test", i)
		accounts = append(accounts, &aistudio.Account{ID: id, State: aistudio.AccountReady, Config: aistudio.AccountConfig{Enabled: true, Label: id}, Models: []aistudio.Model{
			{ID: "gemini-3.8-flash", Methods: []string{"generateContent"}, Capabilities: map[string]bool{"chat_model": true}},
			{ID: "gemini-4-neon", Methods: []string{"generateContent"}, Capabilities: map[string]bool{"chat_model": true}},
			{ID: "gemini-nano-banana-3", Methods: []string{"generateContent"}, Capabilities: map[string]bool{"image_route": true}},
		}})
	}
	p := aistudio.NewAccountPool(accounts, 2)
	requests := newRequestRegistry()
	t.Cleanup(requests.close)
	workers := &accountWorkerManager{pool: p, dispatch: newDispatchQueue()}
	f := &subscriptionFixture{PooledService: aistudio.NewPooledService(p, aistudio.NewClient(aistudio.ClientOptions{})), failures: failures}
	s := newTrackedService(t.Context(), f, p, requests, workers, time.Minute)
	s.readyWarmAccountIDs = p.EnabledAccounts
	s.models = accounts[0].Models
	s.state.Store(serviceRunning)
	s.dataContext = t.Context()
	return s, f
}

func TestSubscriptionSwitchBudget(t *testing.T) {
	for _, tc := range []struct {
		failures, attempts int
		wantOK             bool
	}{
		{4, 5, true}, {20, 21, true}, {21, 21, false},
	} {
		t.Run(fmt.Sprint(tc.failures), func(t *testing.T) {
			s, f := subscriptionService(t, 24, tc.failures)
			s.SetRequestPolicy(nil, nil, "final", 1)
			s.SetSwitchPolicy(time.Hour, 0, false)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			ctx = aistudio.ContextWithRequestQueuePolicy(ctx, func() bool { return true })
			events, err := s.Generate(ctx, aistudio.GenerateRequest{Contents: []aistudio.Content{{Role: "user", Parts: []aistudio.Part{{Text: "input"}}}}, ID: "id", Model: "gemini-3.8-flash"})
			if err != nil {
				t.Fatal(err)
			}
			var finished bool
			for ev := range events {
				if ev.Err != nil {
					err = ev.Err
				}
				if ev.Kind == aistudio.EventFinish {
					finished = true
				}
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if finished != tc.wantOK || (err == nil) != tc.wantOK || len(f.attempts) != tc.attempts {
				t.Fatalf("calls %v finished=%t err=%v", f.attempts, finished, err)
			}
			if !tc.wantOK {
				var denied *accountsUnavailableError
				if !errors.As(err, &denied) || denied.HTTPStatus() != 503 {
					t.Fatalf("expected permission 503: %v", err)
				}
			}
			seen := map[string]bool{}
			for _, id := range f.attempts {
				if seen[id] {
					t.Fatal("repeated account", id)
				}
				seen[id] = true
			}
			assertNoDispatchWaiter(t, s)
		})
	}
}

func TestSubscriptionSwitchHTTP(t *testing.T) {
	for _, path := range []string{"generateContent", "streamGenerateContent?alt=sse"} {
		t.Run(path, func(t *testing.T) {
			s, f := subscriptionService(t, 3, 1)
			handler := api.NewHandler(s, api.Config{APIKeys: func() string { return "" }, RequestQueueDisabled: func() bool { return true }})
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1beta/models/gemini-3.8-flash:"+path, strings.NewReader(`{"contents":[{"role":"user","parts":[{"text":"request"}]}]}`))
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			if w.Code != 200 || !strings.Contains(w.Body.String(), "ok") || strings.Contains(w.Body.String(), "PERMISSION_DENIED") || len(f.attempts) != 2 {
				t.Fatalf("%d %s calls=%v", w.Code, w.Body.String(), f.attempts)
			}
			status := s.pool.AdminStatus()
			for _, a := range status {
				if a.ID == f.attempts[0] && strings.Join(a.CallableModels, ",") != "gemini-4-neon,gemini-nano-banana-3" {
					t.Fatal("model isolation", a.CallableModels)
				}
			}
		})
	}
}

func TestSubscriptionNoSwitchAfterOutputOrPin(t *testing.T) {
	for _, mode := range []string{"pinned", "streamed", "unary", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			s, f := subscriptionService(t, 3, 1)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			req := aistudio.GenerateRequest{Contents: []aistudio.Content{{Role: "user", Parts: []aistudio.Part{{Text: "input"}}}}, ID: "x", Model: "gemini-3.8-flash", Unary: mode == "unary"}
			if mode == "pinned" {
				req.AccountID = "account01@example.test"
			}
			if mode == "disabled" {
				cfg := config.Default()
				cfg.SubscriptionSwitches = 0
				s.ApplyHotConfig(cfg)
			}
			f.late = mode == "streamed" || req.Unary
			events, err := s.Generate(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			var text string
			for e := range events {
				text += e.Text
				if e.Err != nil {
					err = e.Err
				}
			}
			if mode == "unary" {
				if text != "ok" || err != nil || len(f.attempts) != 2 {
					t.Fatal("unary replay", text, err, f.attempts)
				}
			} else if err == nil || len(f.attempts) != 1 {
				t.Fatal("unexpected replay", err, f.attempts)
			}
			_, _, err = s.pool.TryAcquireFor(ctx, aistudio.AccountSelection{ModelID: req.Model, AccountID: f.attempts[0], Method: "generateContent"})
			var cooling *aistudio.AllCoolingError
			if !errors.As(err, &cooling) {
				t.Fatalf("not excluded: %v", err)
			}
		})
	}
}

func TestSubscriptionIndependentLimits(t *testing.T) {
	s, _ := subscriptionService(t, 3, 0)
	s.SetRequestPolicy(nil, nil, "final", 1)
	s.SetSwitchPolicy(0, 1, true)
	s.pool.SetSubscriptionSwitches(2)
	var ordinary, quota, subscription, highDemand int
	count := func(err error) bool { return s.countSwitchFailure(&ordinary, &quota, &subscription, &highDemand, err) }
	busy := &aistudio.RPCError{StatusCode: http.StatusServiceUnavailable, Code: 14, Message: "high demand"}
	s.SetHighDemandSwitchLimit(1, true)
	if !count(busy) || count(busy) || highDemand != 2 || ordinary != 0 || quota != 0 || subscription != 0 {
		t.Fatal(ordinary, quota, subscription, highDemand)
	}
	generic := &aistudio.RPCError{StatusCode: 403, Code: 7, Message: "Permission denied"}
	if !count(generic) || !count(denialRPC()) || !count(denialRPC()) || count(denialRPC()) || count(generic) || ordinary != 2 || subscription != 3 || quota != 0 {
		t.Fatal(ordinary, quota, subscription)
	}
	s.SetHighDemandSwitchLimit(0, true)
	ordinary, highDemand = 0, 0
	if count(busy) || ordinary != 0 || highDemand != 1 {
		t.Fatal("zero limit should return the first upstream 503", ordinary, highDemand)
	}
	s.SetHighDemandSwitchLimit(0, false)
	if !count(busy) || count(generic) || ordinary != 2 || highDemand != 1 {
		t.Fatal("shared limit should charge ordinary switches", ordinary, highDemand)
	}
}

func TestSubscriptionPrefersVerifiedAndKeepsBindings(t *testing.T) {
	s, f := subscriptionService(t, 4, 1)
	ids := s.pool.EnabledAccounts()
	model := "gemini-4-neon"
	for _, i := range []int{2, 3} {
		if _, err := s.pool.MarkModelAccessVerifiedIfGeneration(ids[i], model, s.pool.ModelAccessGeneration(ids[i]), time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	ctx := aistudio.ContextWithAccountScope(t.Context(), ids[:3])
	events, err := s.Generate(ctx, aistudio.GenerateRequest{ID: "prefer", Model: model, Contents: []aistudio.Content{{Role: "user", Parts: []aistudio.Part{{Text: "test"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	for event := range events {
		if event.Err != nil {
			t.Fatal(event.Err)
		}
	}
	if len(f.attempts) != 2 || f.attempts[0] != ids[0] || f.attempts[1] != ids[2] {
		t.Fatal(f.attempts)
	}
}

func TestSubscriptionAllDeniedFailsFast(t *testing.T) {
	s, f := subscriptionService(t, 1, 10)
	model := "gemini-4-neon"
	for i := range 3 {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		ctx = aistudio.ContextWithRequestQueuePolicy(ctx, func() bool { return i == 1 })
		stream, err := s.Generate(ctx, aistudio.GenerateRequest{ID: fmt.Sprint(i), Model: model, Contents: []aistudio.Content{{Role: "user", Parts: []aistudio.Part{{Text: "test"}}}}})
		if err == nil {
			for event := range stream {
				if event.Err != nil {
					err = event.Err
				}
			}
		}
		cancel()
		var unavailable interface{ HTTPStatus() int }
		if !errors.As(err, &unavailable) || unavailable.HTTPStatus() != 503 || errors.Is(err, aistudio.ErrAccountSlotsUnavailable) || len(f.attempts) != 1 {
			t.Fatalf("%d: %v calls=%v", i, err, f.attempts)
		}
	}
	groups, err := s.workers.classifyBootstrapCandidates(t.Context(), nil)
	if err != nil || len(groups.StandbyReady) == 0 {
		t.Fatalf("unrelated model unavailable for startup: %+v %v", groups, err)
	}
}
