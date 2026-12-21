package requestdb

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"testing"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/api"
)

// TestLedgerUsageAndBodies 验证关闭前排队的记录落盘、当前与上一周期分开汇总、正文只保留最近条数
func TestLedgerUsageAndBodies(t *testing.T) {
	path := filepath.Join(t.TempDir(), "requests.db")
	logs := func(level, message string, attrs ...any) { t.Errorf("%s %s %v", level, message, attrs) }
	store, err := Open(path, logs)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	store.Record(Row{ID: "a", Time: now.Add(-time.Hour), Model: "flash", State: "completed", Duration: 2 * time.Second, InputTokens: 10, TotalTokens: 30})
	store.Record(Row{ID: "b", Time: now.Add(-2 * time.Hour), Model: "flash", State: "failed", Status: 429, Duration: 4 * time.Second})
	store.Record(Row{ID: "c", Time: now.Add(-3 * time.Hour), Model: "pro", State: "completed", Duration: 6 * time.Second, TotalTokens: 5})
	store.Record(Row{ID: "old", Time: now.Add(-30 * time.Hour), Model: "pro", State: "completed", Duration: time.Second})
	for index := range bodyRetention + 2 {
		store.SaveBody(api.RequestBody{ID: fmt.Sprintf("body-%d", index), Time: now, Request: "in", Response: "out"})
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(path, logs)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	report, err := store.Usage(context.Background(), api.UsageQuery{
		From: now.Add(-24 * time.Hour), To: now, Bucket: time.Hour, Location: time.UTC, Stack: "model",
	})
	if err != nil {
		t.Fatal(err)
	}
	totals := report.Totals
	if totals.Requests != 3 || totals.Failed != 1 || totals.RateLimited != 1 || totals.TotalTokens != 35 || report.Previous.Requests != 1 {
		t.Fatalf("totals=%+v previous=%+v", totals, report.Previous)
	}
	if len(report.Buckets) != 25 || math.Abs(totals.Duration.P95MS-6000) > 60 || totals.Duration.AvgMS != 4000 {
		t.Fatalf("buckets=%d duration=%+v", len(report.Buckets), totals.Duration)
	}
	bucketed := int64(0)
	for _, bucket := range report.Buckets {
		bucketed += bucket.Requests
	}
	models := report.Groups["model"]
	if bucketed != 3 || len(models) != 2 || models[0].Key != "flash" || models[0].Requests != 2 {
		t.Fatalf("bucketed=%d models=%+v", bucketed, models)
	}
	if _, err := store.RequestBody(context.Background(), "body-1"); !errors.Is(err, api.ErrRequestBodyNotFound) {
		t.Fatalf("超出保留条数的正文仍存在: %v", err)
	}
	body, err := store.RequestBody(context.Background(), fmt.Sprintf("body-%d", bodyRetention+1))
	if err != nil || body.Request != "in" || body.Response != "out" {
		t.Fatalf("body=%+v err=%v", body, err)
	}
}

func TestLedgerFailoverSummary(t *testing.T) {
	path := filepath.Join(t.TempDir(), "requests.db")
	store, err := Open(path, func(string, string, ...any) {})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	store.Record(Row{
		ID: "failover-ok", Time: now.Add(-time.Minute), Model: "gemini-4-hydrogen", State: "completed", Status: 200,
		FailoverFrom: "gemini-4-hydrogen", FailoverTo: "gemini-helium", FailoverMode: "first", FailoverDelay: 3 * time.Second,
		Attempts: []api.RequestAttempt{{FailoverTo: "gemini-helium", FailoverMode: "first", FailoverDelayMS: 3000}},
	})
	store.Record(Row{
		ID: "failover-failed", Time: now.Add(-30 * time.Second), Model: "gemini-4-hydrogen", State: "failed", Status: 503,
		FailoverFrom: "gemini-4-hydrogen", FailoverTo: "gemini-helium", FailoverMode: "final", FailoverDelay: time.Second,
		Attempts: []api.RequestAttempt{{FailoverTo: "gemini-helium", FailoverMode: "final", FailoverDelayMS: 1000}},
	})
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(path, func(string, string, ...any) {})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	report, err := store.Usage(context.Background(), api.UsageQuery{
		From: now.Add(-time.Hour), To: now, Bucket: time.Hour, Location: time.UTC, Stack: "model",
	})
	if err != nil {
		t.Fatal(err)
	}
	if report.Failover.Requests != 2 || report.Failover.Succeeded != 1 || report.Failover.Failed != 1 || report.Failover.AvgDelayMS != 2000 {
		t.Fatalf("failover=%+v", report.Failover)
	}
	if len(report.Failover.Pairs) != 2 || report.Failover.Pairs[0].From != "gemini-4-hydrogen" || report.Failover.Pairs[0].To != "gemini-helium" || report.Failover.Pairs[0].Mode != "final" {
		t.Fatalf("failover pairs=%+v", report.Failover.Pairs)
	}
}

// TestLedgerTimeZoneChange 验证服务器时区改变后重新打开账本时按新时区重建本地日汇总，小时汇总与原始记录不变
func TestLedgerTimeZoneChange(t *testing.T) {
	local := time.Local
	t.Cleanup(func() { time.Local = local })
	logs := func(level, message string, attrs ...any) {
		if level != "INFO" {
			t.Errorf("%s %s %v", level, message, attrs)
		}
	}
	path := filepath.Join(t.TempDir(), "requests.db")
	time.Local = time.FixedZone("UTC+8", 8*60*60)
	store, err := Open(path, logs)
	if err != nil {
		t.Fatal(err)
	}
	midnight := time.Now().UTC().Truncate(24 * time.Hour).Add(-48 * time.Hour)
	// at 在 UTC+8 是 midnight 当日 23:30，在 UTC+9 是次日 00:30
	at := midnight.Add(15*time.Hour + 30*time.Minute)
	store.Record(Row{ID: "a", Time: at, Model: "flash", State: "completed", Duration: 2 * time.Second, InputTokens: 10, TotalTokens: 30})
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	zone := time.FixedZone("UTC+9", 9*60*60)
	time.Local = zone
	store, err = Open(path, logs)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	usage := func(from, to time.Time, bucket time.Duration) api.UsageReport {
		t.Helper()
		report, err := store.Usage(context.Background(), api.UsageQuery{From: from, To: to, Bucket: bucket, Location: zone, Stack: "model"})
		if err != nil {
			t.Fatal(err)
		}
		return report
	}
	// day 是 at 在 UTC+9 所在本地日的起点
	day := midnight.Add(15 * time.Hour)
	if report := usage(day, day.Add(24*time.Hour), 24*time.Hour); report.Totals.Requests != 1 || report.Totals.TotalTokens != 30 || report.Previous.Requests != 0 {
		t.Fatalf("本地日 totals=%+v previous=%+v", report.Totals, report.Previous)
	}
	if report := usage(day, day.Add(time.Hour), time.Hour); report.Totals.Requests != 1 || report.Totals.Duration.AvgMS != 2000 {
		t.Fatalf("小时 totals=%+v", report.Totals)
	}
	if report := usage(at.Add(-time.Minute), at.Add(time.Minute), time.Minute); report.Totals.Requests != 1 || report.Totals.InputTokens != 10 {
		t.Fatalf("原始记录 totals=%+v", report.Totals)
	}
}

// 同一账户先被一个成员拒绝，另一个成员成功。重启恢复时需要区分两者的订阅状态与使用时间。
func TestGroupMemberLedgerRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "requests.db")
	open := func() *Store {
		store, err := Open(path, func(level, message string, args ...any) {
			if level == "ERROR" {
				t.Errorf("%s %v", message, args)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		return store
	}
	const account = "a@example.test"
	const denied = "AI Studio GenerateContent 返回 HTTP 403、协议错误码 7: Your Google AI subscription does not include access to this model."
	now := time.Now().UTC().Truncate(time.Millisecond)
	at := now.Add(-time.Second)
	store := open()
	store.Record(Row{
		ID: "group", Time: at, Model: "neon", ModelGroup: "daily", Account: account, Channel: "playground", State: "completed", Status: 200,
		Attempts: []api.RequestAttempt{{Account: account, Model: "flash", Channel: "playground", Error: denied}},
		UpstreamCalls: []api.UpstreamCall{
			{Account: account, Model: "flash", Channel: "playground", State: "failed"},
			{Account: account, Model: "neon", Channel: "playground", State: "completed"},
		},
		HasBreakdown: true, InputAudioTokens: 11, OutputImageTokens: 17, OutputImageCount: 2, Searched: true,
	})
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = open()
	defer store.Close()
	history, err := store.SubscriptionHistory(t.Context(), now)
	if err != nil {
		t.Fatal(err)
	}
	if len(history) != 2 {
		t.Errorf("subscription history=%+v", history)
	}
	for _, h := range history {
		if (h.Model == "flash") != h.DeniedAt.Equal(at) || (h.Model == "neon") != h.SucceededAt.Equal(at) {
			t.Errorf("member history=%+v", h)
		}
	}
	seed, err := store.AccountUsageSeed(t.Context(), at.Add(-time.Minute))
	if err != nil || len(seed.Entries) != 2 || seed.QuotaDayRequests[account] != 2 {
		t.Errorf("seed=%+v err=%v", seed, err)
	}
	page, err := store.Records(t.Context(), api.UsageRecordQuery{From: at, To: now, Limit: 1})
	if err != nil || len(page.Items) != 1 || page.Items[0].ModelGroup != "daily" || page.Items[0].Model != "neon" {
		t.Fatalf("records=%+v err=%v", page, err)
	}
	from, to := localDay(at.UnixMilli())
	for _, source := range []source{fromRequests, fromHours, fromDays} {
		var entries int
		err = store.scan(t.Context(), segment{from: from, to: to, source: source}, nil, func(v *entry) {
			entries++
			if v.inputAudioTokens != 11 || v.outputImageTokens != 17 || v.outputImageCount != 2 || v.searches != 1 || v.capacityRejected != 0 || v.breakdown != 1 {
				t.Errorf("source %v entry=%+v", source, v)
			}
		})
		if entries != 1 || err != nil {
			t.Fatalf("source %v entries=%d err=%v", source, entries, err)
		}
	}
}
