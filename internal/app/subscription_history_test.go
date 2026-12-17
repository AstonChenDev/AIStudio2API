package app

import (
	"errors"
	"fmt"
	"github.com/Mag1cFall/AIStudio2API/internal/aistudio"
	"github.com/Mag1cFall/AIStudio2API/internal/api"
	"github.com/Mag1cFall/AIStudio2API/internal/requestdb"
	"path/filepath"
	"testing"
	"time"
)

// 使用真实 SQLite 写入和重开，避免用请求最终账号代替中途失败的账号。
func TestSubscriptionLedgerStartup(t *testing.T) {
	svc, _ := subscriptionService(t, 7, 0)
	ids := svc.pool.EnabledAccounts()
	model := "gemini-4-neon"
	file := filepath.Join(t.TempDir(), "requests.db")
	open := func() *requestdb.Store {
		st, err := requestdb.Open(file, func(level, msg string, args ...any) { t.Errorf("ledger: %s %s", level, msg) })
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	db := open()
	now := time.Now().UTC().Truncate(time.Millisecond)
	denied := denialRPC()
	rows := []requestdb.Row{
		{Account: ids[1], Status: 200, State: "completed", Time: now.Add(-5 * time.Hour), Attempts: []api.RequestAttempt{
			{Account: ids[0], Error: denied.Error()},
			{Account: ids[1], Error: denied.Error()},
			{Account: ids[2], Error: denied.Error()},
			{Account: ids[3], Error: denied.Error(), Superseded: true},
		}},
		{Account: ids[2], Status: 200, State: "completed", Time: now.Add(-2 * time.Hour)},
		{Account: ids[3], Status: 503, State: "failed", Time: now.Add(-25 * time.Hour), Error: denied.StatusError()},
		{Account: ids[4], Status: 503, State: "failed", Time: now.Add(-4 * time.Hour), Error: denied.StatusError()},
		{Account: ids[5], Status: 503, State: "failed", Time: now.Add(-4 * time.Hour), Error: "AI Studio GenerateContent 返回 PERMISSION_DENIED、协议错误码 7: other"},
		{Account: ids[6], Status: 499, State: "canceled", Time: now.Add(-3 * time.Hour), Attempts: []api.RequestAttempt{{Account: ids[6], Error: denied.Error()}}},
		{Account: ids[6], Status: 200, State: "failed", Time: now.Add(-time.Hour)},
	}
	for i, row := range rows {
		row.ID = fmt.Sprint(i)
		row.Model = model
		row.Path = "/v1beta/models/" + model + ":generateContent"
		db.Record(row)
	}
	db.Record(requestdb.Row{ID: "tokens-only", Path: "/v1beta/models/" + model + ":countTokens", Model: model, Account: ids[4], Status: 200, State: "completed", Time: now.Add(-time.Hour)})
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	defer db.Close()
	manager := &runtimeManager{ledger: db, requests: svc.requests}
	target := &runtimeGeneration{service: svc}
	manager.seedAccountUsage(t.Context(), target)
	manager.seedAccountUsage(t.Context(), target)
	for i, id := range ids {
		for _, m := range []string{model, "gemini-3.8-flash"} {
			lease, _, err := svc.pool.TryAcquireFor(t.Context(), aistudio.AccountSelection{ModelID: m, AccountID: id, Method: "generateContent"})
			var cooling *aistudio.AllCoolingError
			if m == model && (i == 0 || i == 4 || i == 6) {
				if !errors.As(err, &cooling) || lease != nil {
					t.Fatalf("missing ban %s: %v", id, err)
				}
				if i == 0 && !cooling.Until.Equal(rows[0].Time.Add(24*time.Hour)) {
					t.Fatal("wrong expiry", cooling.Until)
				}
			} else if err != nil || lease == nil {
				t.Fatalf("unrelated ban %s %s: %v", id, m, err)
			}
			if lease != nil {
				_ = lease.Release()
			}
		}
	}
	admin := &runtimeAdmin{pool: svc.pool, service: svc, requests: svc.requests, lifecycle: t.Context()}
	list, err := admin.Cooldowns(t.Context())
	if err != nil || len(list) != 3 {
		t.Fatalf("admin list %+v: %v", list, err)
	}
	if err = admin.ClearCooldown(t.Context(), list[0].AccountID, list[0].Scope); err != nil {
		t.Fatal(err)
	}
	manager.seedAccountUsage(t.Context(), target)
	if list, err = admin.Cooldowns(t.Context()); err != nil || len(list) != 2 {
		t.Fatalf("cleared entry resurrected: %+v %v", list, err)
	}
}
