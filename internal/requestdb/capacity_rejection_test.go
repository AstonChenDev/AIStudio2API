package requestdb

import (
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/api"
	"github.com/Mag1cFall/AIStudio2API/internal/sqlitedb"
)

func TestCapacityRejectionsInUsageAndHistoricalRollups(t *testing.T) {
	path := filepath.Join(t.TempDir(), "requests.db")
	log := func(level, message string, args ...any) {
		if level != "INFO" {
			t.Errorf("%s %s %v", level, message, args)
		}
	}
	store, err := Open(path, log)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Add(-time.Hour)
	dayStart, nextDay := localDay(now.UnixMilli())
	store.Record(Row{
		ID: "ok", Time: now, Status: http.StatusOK, State: "completed", InputTokens: 7, TotalTokens: 10,
		LastOutput: 900 * time.Millisecond, FirstOutputTokens: 2, OutputChunks: 3,
		ReasoningChunks: 1, MaxChunkGap: 150 * time.Millisecond,
	})
	store.Record(Row{ID: "canceled", Time: now, Status: 499, State: "cancelled"})

	failure := Row{Time: now, Model: "flash", Status: http.StatusServiceUnavailable, State: "failed", Error: capacityRejectionMessage}
	capacity := failure
	capacity.ID = "capacity"
	capacity.NonStream = true
	capacity.UpstreamCalls = []api.UpstreamCall{}
	store.Record(capacity)
	store.Record(capacity)

	upstream := failure
	upstream.ID, upstream.Error = "upstream", "AI Studio GenerateContent returned HTTP 503"
	upstream.UpstreamCalls = []api.UpstreamCall{{Account: "a", State: "failed"}}
	store.Record(upstream)

	failedOver := failure
	failedOver.ID = "failover-with-upstream"
	failedOver.UpstreamCalls = []api.UpstreamCall{{Account: "a", State: "failed"}}
	store.Record(failedOver)

	attempted := failure
	attempted.ID = "account-attempt"
	attempted.Attempts = []api.RequestAttempt{{}}
	attempted.UpstreamCalls = []api.UpstreamCall{}
	store.Record(attempted)

	legacy := failure
	legacy.ID = "unknown-upstream-history"
	store.Record(legacy)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	assertUsage := func(store *Store) {
		t.Helper()
		for _, source := range []source{fromRequests, fromHours, fromDays} {
			var totals aggregate
			if err := store.scan(t.Context(), segment{from: dayStart, to: nextDay, source: source}, nil, totals.add); err != nil {
				t.Fatal(err)
			}
			stats := totals.stats()
			if stats.Requests != 7 || stats.Succeeded != 1 || stats.Failed != 4 || stats.Canceled != 1 || stats.CapacityRejected != 1 || stats.TotalTokens != 10 {
				t.Fatalf("source %v statistics: %+v", source, stats)
			}
		}
		pairs, err := store.usagePairAttempts(t.Context(), api.UsageQuery{
			From: time.UnixMilli(dayStart), To: time.UnixMilli(nextDay),
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(pairs) != 1 || pairs[0].Requests != 2 || pairs[0].Failed != 2 || pairs[0].CapacityRejected != 0 {
			t.Fatalf("upstream calls: %+v", pairs)
		}
		page, err := store.Records(t.Context(), api.UsageRecordQuery{
			From: time.UnixMilli(dayStart), To: time.UnixMilli(nextDay), Limit: 20,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Items) != 7 {
			t.Fatalf("got %d records", len(page.Items))
		}
		for _, item := range page.Items {
			if item.CapacityRejected != (item.ID == capacity.ID) || item.NonStream != (item.ID == capacity.ID) {
				t.Fatalf("record %s capacity=%v nonStream=%v", item.ID, item.CapacityRejected, item.NonStream)
			}
			if item.ID == "ok" && (item.LastOutputMS != 900 || item.FirstOutputTokens != 2 ||
				item.OutputChunks != 3 || item.ReasoningChunks != 1 || item.MaxChunkGapMS != 150) {
				t.Fatalf("output metrics: %+v", item)
			}
		}
	}

	store, err = Open(path, log)
	if err != nil {
		t.Fatal(err)
	}
	assertUsage(store)
	// 先等待后台清理退出，再单独构造旧账本，避免清理与删表并发。
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, _, err := sqlitedb.Open(path, schema, statementCache, rollupTables...)
	if err != nil {
		t.Fatal(err)
	}
	// 旧账本的请求汇总没有容量拒绝列，也没有单独的上游调用汇总表。
	if _, err := db.Exec(`DROP TABLE attempt_hours; DROP TABLE attempt_days`); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"hours", "days"} {
		if _, err := db.Exec(`ALTER TABLE ` + table + ` DROP COLUMN capacity_rejected`); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = Open(path, log)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	assertUsage(store)
}

// v0.4.0 二开账本已区分容量拒绝，升级后补齐搜索列，既有请求不回填搜索次数。
func TestCapacityRejectionsUpgradeWithSearches(t *testing.T) {
	path := filepath.Join(t.TempDir(), "requests.db")
	log := func(level, message string, args ...any) {
		if level != "INFO" {
			t.Errorf("%s %s %v", level, message, args)
		}
	}
	now := time.Now().Truncate(time.Millisecond)
	start, end := localDay(now.UnixMilli())
	store, err := Open(path, log)
	if err != nil {
		t.Fatal(err)
	}
	store.Record(Row{ID: "old", Time: now, Status: 200, State: "completed"})
	rejected := Row{ID: "capacity", Time: now, Status: 503, State: "failed", Error: capacityRejectionMessage, UpstreamCalls: []api.UpstreamCall{}}
	store.Record(rejected)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, _, err := sqlitedb.Open(path, schema, statementCache, rollupTables...)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`ALTER TABLE requests DROP COLUMN search;
		ALTER TABLE hours DROP COLUMN searches;
		ALTER TABLE days DROP COLUMN searches`)
	if closeErr := db.Close(); err != nil || closeErr != nil {
		t.Fatal(err, closeErr)
	}

	store, err = Open(path, log)
	if err != nil {
		t.Fatal(err)
	}
	store.Record(rejected) // 升级前的 ID 不重复累计。
	store.Record(Row{ID: "search", Time: now, Status: 200, State: "completed", Searched: true})
	store.Record(Row{ID: "upstream", Time: now, Status: 503, State: "failed", Error: "high demand"})
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(path, log)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for _, source := range []source{fromRequests, fromHours, fromDays} {
		var totals aggregate
		if err := store.scan(t.Context(), segment{from: start, to: end, source: source}, nil, totals.add); err != nil {
			t.Fatal(err)
		}
		stats := totals.stats()
		if stats.Requests != 4 || stats.Succeeded != 2 || stats.CapacityRejected != 1 || stats.Failed != 1 || stats.Searches != 1 {
			t.Fatalf("source %v: %+v", source, stats)
		}
	}
	// 同毫秒内的两条 503 按 ID 翻页，确认游标与容量拒绝标记使用正确的参数。
	query := api.UsageRecordQuery{From: time.UnixMilli(start), To: time.UnixMilli(end), Limit: 1, Status: 503}
	first, err := store.Records(t.Context(), query)
	if err != nil || len(first.Items) != 1 || first.Items[0].ID != "upstream" || first.Items[0].CapacityRejected || first.NextCursor == "" {
		t.Fatalf("first page: %+v, %v", first, err)
	}
	query.Before = &api.UsageCursor{Time: first.Items[0].Time, ID: first.Items[0].ID}
	last, err := store.Records(t.Context(), query)
	if err != nil || len(last.Items) != 1 || last.Items[0].ID != rejected.ID || !last.Items[0].CapacityRejected || last.NextCursor != "" {
		t.Fatalf("last page: %+v, %v", last, err)
	}
}
