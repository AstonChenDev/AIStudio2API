package app

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/aistudio"
	"github.com/Mag1cFall/AIStudio2API/internal/api"
	"github.com/Mag1cFall/AIStudio2API/internal/camoufoxnative"
	"github.com/Mag1cFall/AIStudio2API/internal/config"
)

const (
	decisionSource = "gemini-decision-2"
	decisionBackup = "gemini-decision-1"
)

// decisionProbe 用模拟 Worker 代替浏览器和网络，保留账户池、协议编解码及上游调用统计。
type decisionProbe struct {
	calls []decisionCall
	fail  func(context.Context, decisionCall) error
}

type decisionCall struct {
	Model, AccountID, Body string
}

func (p *decisionProbe) Worker(context.Context, string, string) (aistudio.ProtectedPreparer, error) {
	return p, nil
}

func (*decisionProbe) Prepare(_ context.Context, req aistudio.ProtectedRequest) (aistudio.PreparedProtectedRequest, error) {
	return aistudio.PreparedProtectedRequest{Headers: req.Headers.Clone(), Body: req.Body}, nil
}

func (*decisionProbe) BrowserStorageState(context.Context) (aistudio.StorageState, error) {
	return aistudio.StorageState{}, nil
}

func (p *decisionProbe) SendProtected(ctx context.Context, req aistudio.ProtectedRequest) (*aistudio.RPCResponse, error) {
	lease, _ := aistudio.AccountLeaseFromContext(ctx)
	call := decisionCall{Model: lease.ModelID(), AccountID: lease.Account().ID, Body: string(req.Body)}
	p.calls = append(p.calls, call)
	if sent := camoufoxnative.ProtectedSent(ctx); sent != nil {
		sent()
	}
	if p.fail != nil {
		if err := p.fail(ctx, call); err != nil {
			return nil, err
		}
	}
	return &aistudio.RPCResponse{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {aistudio.JSONProtobufContentType}},
		Body:       io.NopCloser(strings.NewReader(`[[["check",[0.9,null,null,[null,0.9]]]],[8,null,null,null,null,null,null,null,null,8]]`)),
	}, nil
}

func decisionFailoverService(t *testing.T, mode string) (*trackedService, *decisionProbe) {
	t.Helper()
	probe := new(decisionProbe)
	transport := aistudio.NewWorkerProtectedTransport(aistudio.WorkerProtectedTransportOptions{Workers: probe})
	client := aistudio.NewClient(aistudio.ClientOptions{Protected: transport})
	page := camoufoxnative.PageCatalog{
		Logging: []byte("[]"), Tier: []byte("[]"),
		Models: []byte(`[[["models/gemini-decision-2",null,null,"D2",null,null,null,["createDecision"]],
                         ["models/gemini-decision-1",null,null,"D1",null,null,null,["createDecision"]],
                         ["models/chat",null,null,"Chat",null,null,null,["generateContent"]]]]`),
	}
	var accounts []*aistudio.Account
	for _, id := range []string{"a", "b"} {
		_, models, err := client.ApplyPageCatalog(t.Context(), id, page)
		if err != nil {
			t.Fatal(err)
		}
		accounts = append(accounts, &aistudio.Account{ID: id, Config: aistudio.AccountConfig{Label: id, Enabled: true}, State: aistudio.AccountReady, Models: models})
	}
	pool := aistudio.NewAccountPool(accounts, 1)
	requests := newRequestRegistry()
	t.Cleanup(requests.close)
	t.Cleanup(func() {
		for _, a := range pool.Status() {
			if a.ActiveRequests != 0 {
				t.Errorf("%s leaked %d leases", a.ID, a.ActiveRequests)
			}
		}
	})
	workers := &accountWorkerManager{pool: pool, dispatch: newDispatchQueue()}
	s := newTrackedService(t.Context(), aistudio.NewPooledService(pool, client), pool, requests, workers, time.Second)
	pool.SetShortQuotaObserver(nil) // 测试账户使用固定目录，429 后不向外部刷新。
	s.state.Store(serviceRunning)
	s.dataContext = t.Context()
	s.SetRequestPolicy(nil, []config.ModelAlias{{Alias: decisionSource, Model: decisionBackup}, {Alias: decisionBackup, Model: decisionSource}}, mode, 1)
	return s, probe
}

func decisionHTTP(t *testing.T, ctx context.Context, s *trackedService, model string, noQueue bool) (*httptest.ResponseRecorder, api.AccessLog) {
	t.Helper()
	log := new(routingLog)
	handler := api.NewHandler(s, api.Config{Admin: log, APIKeys: func() string { return "" }, RequestQueueDisabled: func() bool { return noQueue }})
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	body := `{"model":"` + model + `","input":"yes","questions":{"check":{"type":"noul","instructions":"Is this yes?"}}}`
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1beta/decisions", strings.NewReader(body)))
	assertNoDispatchWaiter(t, s)
	return resp, log.entry
}

func holdDecisionSlots(t *testing.T, pool *aistudio.AccountPool, id string) {
	t.Helper()
	ctx := aistudio.ContextWithRequestQueuePolicy(t.Context(), func() bool { return true })
	for range 2 {
		lease, err := pool.AcquireFor(ctx, aistudio.AccountSelection{AccountID: id, ModelID: decisionSource, Method: "createDecision"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = lease.Release() })
	}
}

func TestDecisionFailoverNoQueue(t *testing.T) {
	for _, mode := range []string{"first", "final"} {
		t.Run(mode, func(t *testing.T) {
			s, probe := decisionFailoverService(t, mode)
			s.pool.SetModelAccounts(map[string][]string{decisionSource: {"a"}, decisionBackup: {"b"}})
			holdDecisionSlots(t, s.pool, "a")
			resp, log := decisionHTTP(t, t.Context(), s, "models/"+decisionSource, true)
			if resp.Code != 200 || !strings.Contains(resp.Body.String(), `"noul":0.9`) || log.Status != 200 || log.Error != "" || log.Usage == nil || log.Usage.TotalTokens != 8 {
				t.Fatalf("code=%d body=%s log=%+v", resp.Code, resp.Body, log)
			}
			if log.Model != decisionBackup || log.Account != "b" || log.FailoverFrom != decisionSource || log.FailoverTo != decisionBackup || log.FailoverMode != mode || log.FailoverDelay <= 0 {
				t.Fatalf("unexpected failover log: %+v", log)
			}
			if len(probe.calls) != 1 || probe.calls[0].Model != decisionBackup || probe.calls[0].AccountID != "b" {
				t.Fatalf("calls: %+v", probe.calls)
			}
			holdDecisionSlots(t, s.pool, "b")
			resp, log = decisionHTTP(t, t.Context(), s, decisionSource, true)
			if resp.Code != 503 || !strings.Contains(resp.Body.String(), aistudio.ErrAccountSlotsUnavailable.Error()) || log.FailoverTo != decisionBackup || len(probe.calls) != 1 || len(log.Attempts) != 0 || len(log.UpstreamCalls) != 0 {
				t.Fatalf("both full: code=%d body=%s log=%+v", resp.Code, resp.Body, log)
			}
		})
	}
}

func TestDecisionFailoverTiming(t *testing.T) {
	busy := &aistudio.RPCError{Method: "CreateDecision", StatusCode: 503, Code: 14, Message: "upstream unavailable"}
	for _, tc := range []struct {
		name, mode string
		noQueue    bool
		want       []string
	}{
		{"first", "first", true, []string{decisionSource, decisionBackup}},
		{"first queued", "first", false, []string{decisionSource, decisionBackup}},
		{"final", "final", true, []string{decisionSource, decisionSource, decisionBackup}},
		{"final queued", "final", false, []string{decisionSource, decisionSource, decisionBackup}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, probe := decisionFailoverService(t, tc.mode)
			probe.fail = func(_ context.Context, r decisionCall) error {
				if r.Model == decisionSource {
					return busy
				}
				return nil
			}
			resp, log := decisionHTTP(t, t.Context(), s, decisionSource, tc.noQueue)
			var models []string
			for _, r := range probe.calls {
				models = append(models, r.Model)
				if !strings.Contains(r.Body, r.Model) || !strings.Contains(r.Body, `"yes"`) || !strings.Contains(r.Body, `"check"`) || !strings.Contains(r.Body, "Is this yes?") {
					t.Fatalf("input changed: %+v", r)
				}
			}
			row := requestRow(log, time.Now())
			if row.State != "completed" || row.Error != "" || row.FailoverFrom != decisionSource || row.FailoverTo != decisionBackup || row.TotalTokens != 8 || len(row.UpstreamCalls) != len(tc.want) {
				t.Fatalf("ledger: %+v", row)
			}
			for i, call := range row.UpstreamCalls {
				wantState := "failed"
				if i == len(tc.want)-1 {
					wantState = "completed"
				}
				if call.Model != tc.want[i] || call.State != wantState {
					t.Fatalf("upstream calls: %+v", row.UpstreamCalls)
				}
			}
			if !slices.Equal(models, tc.want) || resp.Code != 200 || log.Status != 200 || log.Error != "" || log.FailoverMode != tc.mode || log.Model != decisionBackup {
				t.Fatalf("models=%v code=%d body=%s log=%+v", models, resp.Code, resp.Body, log)
			}
		})
	}
}

func TestDecisionFailoverGuards(t *testing.T) {
	for _, tc := range []struct {
		name    string
		failure error
		status  int
	}{
		{"success", nil, 200},
		{"invalid", &aistudio.RPCError{Method: "CreateDecision", StatusCode: 400, Code: 3, Message: "invalid question"}, 400},
		{"blocked", &aistudio.PromptFeedbackError{Reason: "safety", Message: "blocked"}, 400},
		{"cancelled", context.Canceled, 499},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, p := decisionFailoverService(t, "first")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			p.fail = func(context.Context, decisionCall) error {
				if tc.failure == context.Canceled {
					cancel()
				}
				return tc.failure
			}
			_, log := decisionHTTP(t, ctx, s, decisionSource, true)
			if len(p.calls) != 1 || log.Status != tc.status || log.Model != decisionSource || log.FailoverTo != "" {
				t.Fatalf("calls=%d log=%+v", len(p.calls), log)
			}
		})
	}
}

func TestDecisionFailoverInvalidBackupPreservesRetries(t *testing.T) {
	for _, target := range []string{"", "chat", "missing", "models/" + decisionSource, decisionBackup} {
		t.Run("target="+target, func(t *testing.T) {
			s, p := decisionFailoverService(t, "first")
			s.visibility.Store(modelVisibilityOf(config.Config{HideModels: decisionBackup}))
			var rules []config.ModelAlias
			if target != "" {
				rules = []config.ModelAlias{{Alias: decisionSource, Model: target}}
			}
			s.SetRequestPolicy(nil, rules, "first", 1)
			p.fail = func(context.Context, decisionCall) error {
				if len(p.calls) == 1 {
					return &aistudio.RPCError{Method: "CreateDecision", StatusCode: 503, Message: "busy"}
				}
				return nil
			}
			resp, log := decisionHTTP(t, t.Context(), s, decisionSource, true)
			if resp.Code != 200 || len(p.calls) != 2 || p.calls[1].Model != decisionSource || p.calls[0].AccountID == p.calls[1].AccountID || log.FailoverTo != "" {
				t.Fatalf("calls=%v log=%+v", p.calls, log)
			}
		})
	}
}

func TestDecisionFailoverBackupRetriesWithoutLoop(t *testing.T) {
	s, p := decisionFailoverService(t, "first")
	p.fail = func(_ context.Context, r decisionCall) error {
		if r.Model == decisionSource {
			return &aistudio.RPCError{Method: "CreateDecision", StatusCode: 503, Message: "source busy"}
		}
		return &aistudio.RPCError{Method: "CreateDecision", StatusCode: 429, Code: 8, Message: "backup quota"}
	}
	resp, log := decisionHTTP(t, t.Context(), s, decisionSource, true)
	if len(p.calls) != 3 || p.calls[0].Model != decisionSource || p.calls[1].Model != decisionBackup || p.calls[2].Model != decisionBackup || p.calls[1].AccountID == p.calls[2].AccountID {
		t.Fatalf("calls: %+v", p.calls)
	}
	if resp.Code != 429 || !strings.Contains(resp.Body.String(), "backup quota") || log.Status != 429 || log.Model != decisionBackup || log.FailoverTo != decisionBackup || strings.Contains(log.Error, "source busy") {
		t.Fatalf("body=%s log=%+v", resp.Body, log)
	}
}

func TestDecisionFailoverAccountScope(t *testing.T) {
	for _, scope := range []string{"api key", "pinned"} {
		t.Run(scope, func(t *testing.T) {
			s, p := decisionFailoverService(t, "first")
			ctx := aistudio.ContextWithAccountScope(t.Context(), []string{"a"})
			if scope == "pinned" {
				ctx = aistudio.ContextWithAccount(t.Context(), "a")
			}
			holdDecisionSlots(t, s.pool, "a")
			resp, log := decisionHTTP(t, ctx, s, decisionSource, true)
			if resp.Code != 503 || len(p.calls) != 0 || log.FailoverTo != decisionBackup {
				t.Fatalf("scope escaped: calls=%v log=%+v", p.calls, log)
			}
		})
	}
}

func TestDecisionFailoverBackupFullAfterSourceError(t *testing.T) {
	s, p := decisionFailoverService(t, "first")
	s.pool.SetModelAccounts(map[string][]string{decisionSource: {"a"}, decisionBackup: {"b"}})
	holdDecisionSlots(t, s.pool, "b")
	p.fail = func(context.Context, decisionCall) error {
		return &aistudio.RPCError{Method: "CreateDecision", StatusCode: 503, Message: "source busy"}
	}
	resp, log := decisionHTTP(t, t.Context(), s, decisionSource, true)
	row := requestRow(log, time.Now())
	if row.State != "failed" || row.Account != "" || row.Channel != "" || len(row.UpstreamCalls) != 1 || row.UpstreamCalls[0].Account != "a" || row.UpstreamCalls[0].State != "failed" {
		t.Fatalf("ledger: %+v", row)
	}
	if resp.Code != 503 || len(p.calls) != 1 || log.FailoverTo != decisionBackup || !strings.Contains(resp.Body.String(), aistudio.ErrAccountSlotsUnavailable.Error()) {
		t.Fatalf("body=%s log=%+v", resp.Body, log)
	}
}

func TestDecisionFailoverFreshTimeoutAndPolicySnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, p := decisionFailoverService(t, "first")
		s.SetRequestPolicy([]config.ModelAlias{{Alias: "check", Model: decisionSource}}, []config.ModelAlias{{Alias: decisionSource, Model: decisionBackup}}, "first", 1)
		p.fail = func(ctx context.Context, r decisionCall) error {
			if r.Model == decisionSource {
				s.SetRequestPolicy(nil, nil, "final", 1)
				<-ctx.Done()
			}
			return ctx.Err()
		}
		resp, log := decisionHTTP(t, t.Context(), s, "check", true)
		if resp.Code != 200 || len(p.calls) != 2 || log.FailoverMode != "first" || log.FailoverFrom != decisionSource || log.Model != decisionBackup || log.FailoverDelay != time.Second {
			t.Fatalf("body=%s log=%+v", resp.Body, log)
		}
	})
}
