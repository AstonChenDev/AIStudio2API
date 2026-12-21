package app

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/aistudio"
	"github.com/Mag1cFall/AIStudio2API/internal/api"
	"github.com/Mag1cFall/AIStudio2API/internal/config"
)

type routingLog struct {
	api.AdminService
	entry api.AccessLog
}

func (*routingLog) RecordAccessStart(api.AccessLog)       {}
func (l *routingLog) RecordAccessLog(entry api.AccessLog) { l.entry = entry }

// routingProbe 在真实选号后模拟上游，记录每次尝试的账户、模型与思考参数。
type routingProbe struct {
	*aistudio.PooledService
	mu    sync.Mutex
	calls []aistudio.GenerateRequest
	fail  error
	late  bool
}

func (p *routingProbe) Generate(_ context.Context, r aistudio.GenerateRequest) (<-chan aistudio.Event, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, r)
	if r.Model == "gemini-3.8-flash" && !p.late {
		return nil, p.fail
	}
	out := make(chan aistudio.Event, 2)
	out <- aistudio.Event{Kind: aistudio.EventText, Part: aistudio.Part{Text: "ok"}}
	if p.late {
		out <- aistudio.Event{Kind: aistudio.EventError, Err: p.fail}
	} else {
		out <- aistudio.Event{Kind: aistudio.EventFinish, FinishReason: "STOP"}
	}
	close(out)
	return out, nil
}

func routingRequest(t *testing.T, s *trackedService, model string, stream bool) (*httptest.ResponseRecorder, api.AccessLog) {
	t.Helper()
	log := new(routingLog)
	handler := api.NewHandler(s, api.Config{Admin: log, APIKeys: func() string { return "" }, RequestQueueDisabled: func() bool { return true }})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	body := `{"model":"` + model + `","messages":[{"role":"user","content":"hello"}]`
	if stream {
		body += `,"stream":true`
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", strings.NewReader(body+"}")))
	assertNoDispatchWaiter(t, s)
	return response, log.entry
}

func TestGroupAndModelFailover(t *testing.T) {
	const flash, neon = "gemini-3.8-flash", "gemini-4-neon"
	busy := &aistudio.RPCError{StatusCode: 503, Code: 14, Method: "GenerateContent", Message: "upstream unavailable"}
	quota := &aistudio.RPCError{StatusCode: 429, Code: 8, Method: "GenerateContent", Message: "daily limit exceeded"}
	for _, tc := range []struct {
		name, model, source, mode string
		failure                   error
		want                      []string
		effort                    string
		late                      bool
	}{
		{"group quota before member fallback", "pool", flash, "first", quota, []string{flash, neon}, "medium", false},
		{"group subscription", "pool", flash, "first", denialRPC(), []string{flash, neon}, "medium", false},
		{"group explicit fallback", "pool", "pool", "first", busy, []string{flash, neon}, "medium", false},
		{"group final fallback", "pool", "pool", "final", busy, []string{flash, flash, neon}, "medium", false},
		{"model first", flash, flash, "first", busy, []string{flash, neon}, "medium", false},
		{"model final", flash, flash, "final", busy, []string{flash, flash, neon}, "medium", false},
		{"model explicit effort", flash + "(high)", flash, "first", busy, []string{flash, neon}, "high", false},
		{"no stream replay", "pool", "pool", "first", busy, []string{flash}, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, f := subscriptionService(t, 2, 0)
			probe := &routingProbe{PooledService: f.PooledService, fail: tc.failure, late: tc.late}
			s.service = probe
			s.catalog = nil // 模拟账户不运行后台目录刷新。
			s.SetSwitchPolicy(0, 0, true)
			s.SetRequestPolicy(nil, []config.ModelAlias{{Alias: tc.source, Model: neon}, {Alias: neon, Model: flash}}, tc.mode, 1)
			s.SetModelGroups([]config.ModelGroup{{Name: "pool", Models: []string{flash, neon}}})
			response, log := routingRequest(t, s, tc.model, tc.late)
			probe.mu.Lock()
			defer probe.mu.Unlock()
			var got []string
			for _, call := range probe.calls {
				got = append(got, call.Model)
			}
			if !slices.Equal(got, tc.want) || response.Code != 200 {
				t.Fatalf("calls=%q status=%d body=%s", got, response.Code, response.Body)
			}
			if tc.late {
				if log.FailoverTo != "" || !strings.Contains(response.Body.String(), "ok") {
					t.Fatalf("late error replayed or lost output: %s", response.Body)
				}
				return
			}
			if last := probe.calls[len(probe.calls)-1]; last.Config.ReasoningEffort != tc.effort || log.Model != neon {
				t.Fatalf("effort=%q logged=%q", last.Config.ReasoningEffort, log.Model)
			}
			if tc.model == "pool" {
				var result struct {
					Model string `json:"model"`
				}
				if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil || result.Model != neon || log.ModelGroup != "pool" {
					t.Fatalf("group=%q response=%s err=%v", log.ModelGroup, response.Body, err)
				}
				if tc.source == flash {
					if log.FailoverTo != "" || probe.calls[0].AccountID != probe.calls[1].AccountID {
						t.Fatal("group member consumed account switch or failover")
					}
					return
				}
			}
			if log.FailoverFrom != tc.source || log.FailoverTo != neon || log.FailoverMode != tc.mode {
				t.Fatalf("transfer %q -> %q (%q)", log.FailoverFrom, log.FailoverTo, log.FailoverMode)
			}
		})
	}
}

func TestGroupAndFallbackFullReturnHTTP503(t *testing.T) {
	s, _ := subscriptionService(t, 1, 0)
	s.pool.SetPerAccountConcurrency(1)
	lease, err := s.pool.AcquireFor(t.Context(), aistudio.AccountSelection{ModelID: "gemini-3.8-flash"})
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	s.SetModelGroups([]config.ModelGroup{{Name: "pool", Models: []string{"gemini-3.8-flash", "gemini-4-neon"}}})
	for _, model := range []string{"pool", "gemini-3.8-flash"} {
		for _, mode := range []string{"first", "final"} {
			s.SetRequestPolicy(nil, []config.ModelAlias{{Alias: model, Model: "gemini-4-neon"}}, mode, 3)
			response, log := routingRequest(t, s, model, true)
			if response.Code != 503 || !strings.Contains(response.Body.String(), aistudio.ErrAccountSlotsUnavailable.Error()) || log.FailoverTo != "gemini-4-neon" || len(log.Attempts) != 0 || len(log.UpstreamCalls) != 0 {
				t.Fatalf("model=%s mode=%s code=%d failover=%q attempts=%v body=%s", model, mode, response.Code, log.FailoverTo, log.Attempts, response.Body)
			}
		}
	}
}
