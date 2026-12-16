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
	if sample, err := store.retentionBacklog(t.Context(), cutoff); err != nil || sample.String() != "100+ mais_antiga=2025-01-02T03:04:05.123456789Z" {
		t.Fatalf("unexpected backlog: %v %v", sample, err)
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

// Set BATUTA_TEST_RETENTION_100K=1 or BATUTA_TEST_RETENTION_1M=1 to exercise the large fixture.
// The decoded history exceeds the size of one PostgreSQL JSONB object.
func TestPostgresRetentionLargeHistory(t *testing.T) {
	size := 100000
	if os.Getenv("BATUTA_TEST_RETENTION_1M") == "1" {
		size = 1000000
	} else if os.Getenv("BATUTA_TEST_RETENTION_100K") != "1" {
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
 SELECT 'runs',md5(i::text),jsonb_build_object('id',md5(i::text),'status','COMPLETED','definition',jsonb_build_object('name','demo','version',1),
 'input',jsonb_build_object('value',repeat('x',3000)),
 'createdAt','2024-01-01T00:00:00Z','updatedAt','2024-01-02T00:00:00Z'),
 '2024-01-01T00:00:00Z'::timestamptz FROM generate_series(1,$1::int) i`, size)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("ANALYZE batuta_record"); err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	searchStarted := time.Now()
	page := parse[Object](t, call(t, h, "GET", "/api/workflow/search?size=10", testAdmin, "", 200))
	if page["totalHits"] != float64(size) || len(page["results"].([]any)) != 10 {
		t.Fatal("incomplete search page")
	}
	t.Logf("searched %d runs in %v", size, time.Since(searchStarted))
	now := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	started := time.Now()
	result, err := store.pruneRuns(now.AddDate(0, 0, -90), now)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("pruned %d of %d runs in %v (writer fence %v)", len(result.IDs), size, time.Since(started), result.WriteTime)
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
	if err := db.QueryRow("SELECT count(*) FROM batuta_record WHERE bucket='runs'").Scan(&n); err != nil || n != size-maxRunRemoval {
		t.Fatalf("remaining=%d err=%v", n, err)
	}
}

func TestPostgresRetentionRevalidatesAfterExport(t *testing.T) {
	for _, tc := range []struct{ name, change string }{
		{"new child", `INSERT INTO batuta_record(bucket,record_key,payload) VALUES('runs','child','{"id":"child","parentId":"root","status":"RUNNING"}')`},
		{"changed payload", `UPDATE batuta_record SET payload=payload||'{"output":{"value":2}}' WHERE bucket='runs'`},
		{"schedule", `INSERT INTO batuta_record(bucket,record_key,payload) VALUES('schedules','s','{"enabled":true,"lastRunId":"root"}')`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, dsn := notificationDB(t)
			store, err := openPostgres(dsn, "")
			if err != nil {
				t.Fatal(err)
			}
			defer store.close()
			store.retentionDir = t.TempDir()
			now := time.Now().UTC()
			if err = store.update(func(s *State) error {
				s.Runs["root"] = &Run{ID: "root", Status: "COMPLETED", Created: now, Updated: now}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			// Keep a writer open. Preparation must complete without waiting on it.
			writer, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Rollback()
			if _, err = writer.Exec("SELECT revision FROM batuta_revision WHERE id=1 FOR UPDATE"); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { _, err := store.pruneRuns(now, now); done <- err }()
			deadline := time.Now().Add(3 * time.Second)
			for {
				files, err := os.ReadDir(store.retentionDir)
				if err != nil {
					t.Fatal(err)
				}
				if len(files) == 1 && strings.HasSuffix(files[0].Name(), ".json.gz") {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("archive not prepared before writer lock")
				}
				time.Sleep(5 * time.Millisecond)
			}
			if other, err := store.pruneRuns(now, now); err != nil || !other.Busy || len(other.IDs) != 0 {
				t.Fatalf("concurrent prune %v %v", other, err)
			}
			if _, err = writer.Exec(tc.change); err != nil {
				t.Fatal(err)
			}
			if err = writer.Commit(); err != nil {
				t.Fatal(err)
			}
			if err = <-done; err == nil {
				t.Fatal("stale export committed")
			}
			if files, err := os.ReadDir(store.retentionDir); err != nil || len(files) != 0 {
				t.Fatalf("stale archive %v %v", files, err)
			}
			var remains bool
			if err = db.QueryRow("SELECT EXISTS (SELECT FROM batuta_record WHERE bucket='runs' AND record_key='root')").Scan(&remains); err != nil || !remains {
				t.Fatalf("root removed %v", err)
			}
		})
	}
}

func TestRetentionBackoff(t *testing.T) {
	full := runRemoval{IDs: make([]string, maxRunRemoval)}
	if retentionDelay(1, full, nil) != 5*time.Second || retentionDelay(5, full, nil) != time.Hour || retentionDelay(1, runRemoval{}, nil) != time.Hour || retentionDelay(1, full, os.ErrInvalid) != time.Hour {
		t.Fatal("unexpected batch scheduling")
	}
	full.WriteTime = 250 * time.Millisecond
	if retentionDelay(1, full, nil) != time.Hour {
		t.Fatal("slow writer should back off")
	}
}

// A replica waiting for the migration lock must not hold a snapshot that
// prevents the index builder from finishing.
func TestPostgresConcurrentHistoryMigration(t *testing.T) {
	db, _ := notificationDB(t)
	if _, err := db.Exec("DROP INDEX batuta_expiry_v1,batuta_backlinks_v1,batuta_start_v1,batuta_status_type_v1"); err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	for range 2 {
		go func() { results <- ensureHistoryIndexes(db) }()
	}
	timeout := time.After(10 * time.Second)
	for range 2 {
		select {
		case err := <-results:
			if err != nil {
				t.Fatal(err)
			}
		case <-timeout:
			t.Fatal("concurrent index migration stalled")
		}
	}
}
