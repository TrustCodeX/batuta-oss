package main

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

func TestPostgresRetentionBatchBoundaries(t *testing.T) {
	db, dsn := notificationDB(t)
	store, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	store.retentionDir = t.TempDir()
	now := time.Now().UTC()
	cutoff := time.Date(2025, 1, 2, 3, 4, 5, 123456789, time.UTC)
	if err := store.update(func(s *State) error {
		add := func(id string) *Run {
			r := &Run{ID: id, Status: "COMPLETED", Created: cutoff, Updated: cutoff}
			s.Runs[id] = r
			return r
		}
		// An oversize component must neither split nor starve independent runs.
		for i := 0; i <= maxRunRemoval; i++ {
			add(fmt.Sprintf("a%03d", i)).Previous = fmt.Sprintf("a%03d", (i+1)%(maxRunRemoval+1))
		}
		add("b").Tasks = map[string][]*Task{"work": {{Child: "c"}, {Children: []string{"d", "missing"}}}}
		add("c")
		add("d").Updated = cutoff.Add(time.Nanosecond)
		add("slot")
		s.Schedules["schedule"] = Schedule{Name: "schedule", Enabled: true, Last: &cutoff}
		s.ScheduleExecutions[fingerprint([]any{"schedule", cutoff.UnixNano()})] = ScheduleExecution{Run: "slot"}
		for i := 0; i < maxRunRemoval-1; i++ {
			add(fmt.Sprintf("x%03d", i))
		}
		add("y").Parent = "z"
		add("z").Previous = "y"
		add("zz").Updated = cutoff.In(time.FixedZone("offset", -10800))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	first, err := store.pruneRuns(cutoff, now)
	if err != nil || len(first.IDs) != maxRunRemoval || first.IDs[0] != "x000" || first.IDs[maxRunRemoval-1] != "zz" {
		t.Fatalf("first batch %v %v", first, err)
	}
	second, err := store.pruneRuns(cutoff, now)
	if err != nil || len(second.IDs) != 2 || second.IDs[0] != "y" || second.IDs[1] != "z" {
		t.Fatalf("second batch %v %v", second, err)
	}
	third, err := store.pruneRuns(cutoff, now)
	if err != nil || len(third.IDs) != 0 {
		t.Fatalf("unexpected deletion %v %v", third, err)
	}
	var remaining, audits int
	if err := db.QueryRow(`SELECT count(*) FILTER (WHERE bucket='runs'), count(*) FILTER (WHERE bucket='audit' AND payload->>'action'='run.delete') FROM batuta_record`).Scan(&remaining, &audits); err != nil || remaining != maxRunRemoval+5 || audits != maxRunRemoval+2 {
		t.Fatalf("remaining=%d audits=%d err=%v", remaining, audits, err)
	}
}

// Set BATUTA_TEST_RETENTION_100K=1 to exercise the large fixture.
// The decoded history exceeds the size of one PostgreSQL JSONB object.
func TestPostgresRetentionLargeHistory(t *testing.T) {
	if os.Getenv("BATUTA_TEST_RETENTION_100K") != "1" {
		t.Skip("set BATUTA_TEST_RETENTION_100K=1 for the large PostgreSQL fixture")
	}
	db, dsn := notificationDB(t)
	store, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	store.retentionDir = t.TempDir()
	_, err = db.Exec(`INSERT INTO batuta_record(bucket,record_key,payload,run_created_at)
 SELECT 'runs',md5(i::text),jsonb_build_object('id',md5(i::text),'status','COMPLETED',
 'input',jsonb_build_object('value',repeat('x',3000)),
 'createdAt','2024-01-01T00:00:00Z','updatedAt','2024-01-02T00:00:00Z'),
 '2024-01-01T00:00:00Z'::timestamptz FROM generate_series(1,100000) i`)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	started := time.Now()
	result, err := store.pruneRuns(now.AddDate(0, 0, -90), now)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("pruned %d of 100000 runs in %v", len(result.IDs), time.Since(started))
	archive := readDeletionExport(t, store.retentionDir, result.Archive)
	if len(archive.Runs) != maxRunRemoval || len(result.IDs) != maxRunRemoval {
		t.Fatal("incomplete batch")
	}
	for i, r := range archive.Runs {
		if r.ID != result.IDs[i] || r.Input["value"] != strings.Repeat("x", 3000) {
			t.Fatalf("invalid export entry %d", i)
		}
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM batuta_record WHERE bucket='runs'").Scan(&n); err != nil || n != 100000-maxRunRemoval {
		t.Fatalf("remaining=%d err=%v", n, err)
	}
}
