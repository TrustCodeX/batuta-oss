package main

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestPostgresGranularRuns(t *testing.T) {
	db, dsn := notificationDB(t)
	open := func(mode string) *Store {
		t.Setenv("BATUTA_GRANULAR_RUNS", mode)
		s, err := openPostgres(dsn, "")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.close() })
		return s
	}
	a, b := open("true"), open("false")
	h := (&api{a, testAdmin, testWorker}).router()
	call(t, h, "PUT", "/api/workflows/simple/1", testAdmin, `{"steps":[{"id":"work","type":"WORKER","queue":"job"}]}`, 201)
	first := parse[Run](t, call(t, h, "POST", "/api/workflows/simple/1/start", testAdmin, "{}", 201))
	other := first
	for runShard(first.ID) == runShard(other.ID) {
		other = parse[Run](t, call(t, h, "POST", "/api/workflows/simple/1/start", testAdmin, "{}", 201))
	}
	refresh := func() {
		if err := b.refreshPostgres(); err != nil {
			t.Fatal(err)
		}
	}
	refresh()
	before := b.pg.revision
	old := b.state.Runs[other.ID]
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.Exec("SELECT revision FROM batuta_revision WHERE id=1 FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	c := parse[Claim](t, call(t, h, "POST", "/api/worker/poll/job", testWorker, `{"workerId":"test"}`, 200))
	refresh()
	if c.RunID != first.ID || last(b.state.Runs[c.RunID], "work").Lease != c.Task.Lease || old != b.state.Runs[other.ID] {
		t.Fatal("claim or clean shard not preserved")
	}
	path := "/api/worker/tasks/" + c.Task.ID + "/complete"
	call(t, h, "POST", path, testWorker, fmt.Sprintf(`{"lease":%q,"output":{}}`, c.Task.Lease), 204)
	// A replay of a committed outcome cannot need the global writer lock.
	call(t, h, "POST", path, testWorker, fmt.Sprintf(`{"lease":%q,"output":{}}`, c.Task.Lease), 204)
	call(t, h, "POST", path, testWorker, fmt.Sprintf(`{"lease":%q,"output":{"different":true}}`, c.Task.Lease), 409)
	call(t, h, "POST", "/api/worker/tasks/unknown/complete", testWorker, `{"lease":"gone"}`, 404)
	refresh()
	if b.state.Runs[c.RunID] != nil || old != b.state.Runs[other.ID] || b.pg.revision != before {
		t.Fatal("stale completion or global cache flush")
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(revisionScrape(t, a), `mode="run_shard",operation="queue_claim"`) {
		t.Fatal("missing granular claim metric")
	}
}

// A full writer can prepare a cache hit while a remote worker has an
// uncommitted lease. It must revalidate the generations after the fence.
func TestPostgresGranularRevalidate(t *testing.T) {
	t.Setenv("BATUTA_GRANULAR_RUNS", "true")
	db, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	h := (&api{s, testAdmin, testWorker}).router()
	call(t, h, "PUT", "/api/workflows/simple/1", testAdmin, `{"steps":[{"id":"work","type":"WORKER","queue":"job"}]}`, 201)
	run := parse[Run](t, call(t, h, "POST", "/api/workflows/simple/1/start", testAdmin, "{}", 201))
	if err = s.refreshPostgres(); err != nil {
		t.Fatal(err)
	}
	before := s.pg.revision
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	trace := s.pg.revisionMetrics.trace(tx, "test", "settle")
	if err = trace.lockRuns(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	var pid int
	if err = tx.QueryRow("SELECT pg_backend_pid()").Scan(&pid); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(`UPDATE batuta_record SET payload=jsonb_set(payload,'{status}','"COMPLETED"'::jsonb) WHERE bucket='runs' AND record_key=$1`, run.ID); err != nil {
		t.Fatal(err)
	}
	if err = publishRuns(t.Context(), tx, []string{run.ID}); err != nil {
		t.Fatal(err)
	}
	calls := 0
	done := make(chan error, 1)
	go func() {
		done <- s.updateActive(func(st *State) error {
			calls++
			if st.Runs[run.ID] != nil {
				return fmt.Errorf("stale cached run survived the fence")
			}
			return nil
		})
	}()
	for deadline := time.Now().Add(3 * time.Second); ; {
		var waiting bool
		if err = db.QueryRow("SELECT EXISTS(SELECT FROM pg_stat_activity WHERE $1::int=ANY(pg_blocking_pids(pid)))", pid).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("full writer bypassed uncommitted run change")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err = <-done; err != nil || calls != 1 || s.pg.revision != before {
		t.Fatalf("err=%v calls=%d revision=%d want %d", err, calls, s.pg.revision, before)
	}
}

func TestPostgresGranularRollbackAndBatch(t *testing.T) {
	db, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	check := func(want int) {
		t.Helper()
		var n int
		if err := db.QueryRow("SELECT sum(epoch) FROM batuta_run_epoch").Scan(&n); err != nil || n != want {
			t.Fatalf("sum=%d want %d, err=%v", n, want, err)
		}
	}
	for _, commit := range []bool{false, true} {
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		ids := []string{"ação", "b", "ação"}
		if err = publishRuns(t.Context(), tx, ids); err != nil {
			t.Fatal(err)
		}
		check(0)
		if commit {
			if err = tx.Commit(); err != nil {
				t.Fatal(err)
			}
			check(2)
		} else {
			if err = tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			check(0)
		}
	}
}
