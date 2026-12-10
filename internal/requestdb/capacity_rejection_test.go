package requestdb

import (
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/api"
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
	store.Record(Row{ID: "ok", Time: now, Status: http.StatusOK, State: "completed", InputTokens: 7, TotalTokens: 10})
	store.Record(Row{ID: "canceled", Time: now, Status: 499, State: "cancelled"})

	failure := Row{Time: now, Model: "flash", Status: http.StatusServiceUnavailable, State: "failed", Error: capacityRejectionMessage}
	capacity := failure
	capacity.ID = "capacity"
	capacity.UpstreamCalls = []api.UpstreamCall{}
	store.Record(capacity)
	store.Record(capacity)

	upstream := failure
	upstream.ID, upstream.Error = "upstream", "AI Studio GenerateContent returned HTTP 503"
	upstream.UpstreamCalls = []api.UpstreamCall{{}}
	store.Record(upstream)

	failedOver := failure
	failedOver.ID = "failover-with-upstream"
	failedOver.UpstreamCalls = []api.UpstreamCall{{}}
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
			if item.CapacityRejected != (item.ID == capacity.ID) {
				t.Fatalf("record %s capacity flag: %v", item.ID, item.CapacityRejected)
			}
		}
	}

	store, err = Open(path, log)
	if err != nil {
		t.Fatal(err)
	}
	assertUsage(store)
	for _, table := range rollupTables {
		if _, err := store.db.Exec(`ALTER TABLE ` + table + ` DROP COLUMN capacity_rejected`); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = Open(path, log)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	assertUsage(store)
}
