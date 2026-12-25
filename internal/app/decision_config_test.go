package app

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/Mag1cFall/AIStudio2API/internal/aistudio"
	"github.com/Mag1cFall/AIStudio2API/internal/config"
)

// TestDecisionConfigRoundTrip 通过与管理端相同的配置保存、重载和真实决策入口确认新上限。
func TestDecisionConfigRoundTrip(t *testing.T) {
	s, _ := decisionFailoverService(t, "first")
	path := filepath.Join(t.TempDir(), ".env")
	cfg := config.Default()
	cfg.DisableRequestQueue = true
	if err := cfg.Save(path); err != nil {
		t.Fatal(err)
	}
	admin := &runtimeAdmin{configPath: path, requests: s.requests, pool: s.pool, service: s}
	ctx := aistudio.ContextWithAccount(t.Context(), "a")
	value, err := admin.RuntimeConfig(ctx)
	if err != nil || value.DecisionConcurrency == nil || *value.DecisionConcurrency != 2 {
		t.Fatal("missing default", err)
	}
	// 旧管理页省略字段时必须保留新值，显式传入零或负数时拒绝保存。
	for _, bad := range []int{0, -1} {
		value.DecisionConcurrency = &bad
		if _, err := admin.UpdateRuntimeConfig(ctx, value); err == nil {
			t.Fatalf("accepted invalid capacity %d", bad)
		}
	}
	holdDecisionSlots(t, s.pool, "a")
	check := func(ctx context.Context, want int) {
		t.Helper()
		if resp, _ := decisionHTTP(t, ctx, s, decisionSource, true); resp.Code != want {
			t.Fatalf("decision HTTP %d, want %d: %s", resp.Code, want, resp.Body)
		}
	}
	check(ctx, 503)
	for _, limit := range []*int{new(3), nil, new(1)} {
		value.DecisionConcurrency = limit
		updated, err := admin.UpdateRuntimeConfig(ctx, value)
		if err != nil {
			t.Fatal(err)
		}
		want := 3
		if limit != nil {
			want = *limit
		}
		raw, err := json.Marshal(updated)
		var response struct {
			Concurrency int `json:"decision_per_account_concurrency"`
		}
		if err != nil || json.Unmarshal(raw, &response) != nil || response.Concurrency != want {
			t.Fatalf("updated decision limit %d, want %d", response.Concurrency, want)
		}
		saved, err := config.Load(path)
		if err != nil || saved.DecisionConcurrency != want || saved.PerAccountConcurrency != cfg.PerAccountConcurrency || !saved.DisableRequestQueue {
			t.Fatalf("saved capacity=%d regular=%d queue disabled=%v, err=%v", saved.DecisionConcurrency, saved.PerAccountConcurrency, saved.DisableRequestQueue, err)
		}
		s.ApplyHotConfig(saved)
		if want > 2 {
			check(ctx, 200)
		} else {
			check(ctx, 503)
		}
	}
}
