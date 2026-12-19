package app

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/Mag1cFall/AIStudio2API/internal/aistudio"
	"github.com/Mag1cFall/AIStudio2API/internal/api"
	"github.com/Mag1cFall/AIStudio2API/internal/config"
)

// 在真实 HTTP 解析和模型映射之后截取请求，避免向上游发起调用。
type thinkingProbe struct {
	aistudio.Service
	got *aistudio.GenerationConfig
}

func (p *thinkingProbe) ValidateGenerateRequest(request aistudio.GenerateRequest) error {
	p.got = &request.Config
	return errors.New("stop before dispatch")
}

func TestThinkingDefaults(t *testing.T) {
	service, pool := requestQueueTestService(t)
	var models []aistudio.Model
	for _, id := range []string{"gemini-4-neon", "gemini-4-hydrogen", "gemini-4-neon-build", "gemini-helium", "gemini-helium-build", "gemini-3.1-pro"} {
		models = append(models, aistudio.Model{ID: id, Methods: []string{"generateContent"}, DefaultThinkingLevel: "HIGH"})
	}
	if err := pool.SetCatalog("target@example.test", aistudio.BenefitTierFree, models); err != nil {
		t.Fatal(err)
	}
	service.replaceModelSnapshot(models)
	service.visibility.Store(&modelVisibility{buildChatModels: true})
	service.SetRequestPolicy([]config.ModelAlias{{Alias: "alias", Model: "gemini-4-hydrogen"}}, nil, "final", 1)
	for _, m := range service.catalogModels() {
		want := "MEDIUM"
		if m.ID == "gemini-3.1-pro" {
			want = "HIGH"
		}
		if m.DefaultThinkingLevel != want {
			t.Errorf("%s default = %q, want %q", m.ID, m.DefaultThinkingLevel, want)
		}
	}
	probe := &thinkingProbe{Service: service.service}
	service.service = probe
	handler := api.NewHandler(service, api.Config{APIKeys: func() string { return "" }})
	const chat = "/v1/chat/completions"
	const messages = `"messages":[{"role":"user","content":"hi"}]}`
	const gemini = "/v1beta/models/gemini-4-hydrogen:generateContent"
	const helium = "/v1beta/models/gemini-helium:generateContent"
	const contents = `{"contents":[{"parts":[{"text":"hi"}]}],"generationConfig":{"thinkingConfig":`
	for _, tc := range []struct {
		name, path, body, effort string
		budget                   *int64
		auto                     bool
	}{
		{"neon", chat, `{"model":"gemini-4-neon",` + messages, "medium", nil, false},
		{"helium", chat, `{"model":"gemini-helium",` + messages, "medium", nil, false},
		{"helium build search", chat, `{"model":"gemini-helium-build-search",` + messages, "medium", nil, false},
		{"helium high", chat, `{"model":"gemini-helium","reasoning_effort":"high",` + messages, "high", nil, false},
		{"helium minimal", helium, contents + `{"thinkingLevel":"MINIMAL"}}}`, "MINIMAL", nil, false},
		{"helium budget", helium, contents + `{"thinkingBudget":0}}}`, "", new(int64), false},
		{"helium dynamic", helium, contents + `{"thinkingBudget":-1}}}`, "", nil, true},
		{"hydrogen", gemini, contents + `{"includeThoughts":false}}}`, "medium", nil, false},
		{"alias", chat, `{"model":"alias",` + messages, "medium", nil, false},
		{"search", chat, `{"model":"gemini-4-neon-search",` + messages, "medium", nil, false},
		{"build", chat, `{"model":"gemini-4-neon-build",` + messages, "medium", nil, false},
		{"other", chat, `{"model":"gemini-3.1-pro",` + messages, "", nil, false},
		{"chat high", chat, `{"model":"gemini-4-neon","reasoning_effort":"high",` + messages, "high", nil, false},
		{"responses", "/v1/responses", `{"model":"gemini-4-hydrogen","input":"hi","reasoning":{"effort":"low"}}`, "low", nil, false},
		{"suffix", chat, `{"model":"gemini-4-neon(xhigh)","reasoning_effort":"low",` + messages, "xhigh", nil, false},
		{"auto suffix", chat, `{"model":"gemini-4-neon(auto)",` + messages, "", nil, true},
		{"chat auto", chat, `{"model":"gemini-4-neon","extra_body":{"google":{"thinking_config":{"thinking_budget":-1}}},` + messages, "", nil, true},
		{"gemini high", gemini, contents + `{"thinkingLevel":"HIGH"}}}`, "HIGH", nil, false},
		{"budget", gemini, contents + `{"thinkingBudget":16384}}}`, "", new(int64(16384)), false},
		{"zero", gemini, contents + `{"thinkingBudget":0}}}`, "", new(int64), false},
		{"dynamic", gemini, contents + `{"thinkingBudget":-1}}}`, "", nil, true},
		{"adaptive", "/v1/messages", `{"model":"gemini-4-neon","max_tokens":32,"thinking":{"type":"adaptive"},` + messages, "", nil, true},
		{"disabled", "/v1/messages", `{"model":"gemini-4-neon","max_tokens":32,"thinking":{"type":"disabled"},` + messages, "none", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probe.got = nil
			resp := httptest.NewRecorder()
			handler.ServeHTTP(resp, httptest.NewRequestWithContext(t.Context(), http.MethodPost, tc.path, strings.NewReader(tc.body)))
			got := probe.got
			if got == nil {
				t.Fatalf("request did not reach validation: %s", resp.Body.String())
			}
			if got.ReasoningEffort != tc.effort || !reflect.DeepEqual(got.ThinkingBudget, tc.budget) || got.AutoThinking != tc.auto {
				t.Fatalf("got %+v, want effort=%q budget=%v auto=%v", got, tc.effort, tc.budget, tc.auto)
			}
		})
	}
}
