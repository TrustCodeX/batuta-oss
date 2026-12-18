package main

import (
	"context"
	"fmt"
	"sync"
	"testing"
)

func TestWorkerGroupIsolation(t *testing.T) {
	var g workerGroup[int, int]
	var wg sync.WaitGroup
	var values [400]int
	for i := range values {
		values[i] = i
		wg.Go(func() {
			key := i % 3
			g.join(key, &values[i], func(batch []*int) {
				if len(batch) > workerBatchSize {
					t.Errorf("oversize batch %d", len(batch))
				}
				for _, v := range batch {
					if *v%3 != key {
						t.Errorf("mixed keys %d and %d", key, *v)
					}
					*v += 1000
				}
			})
			if values[i] != 1000+i {
				t.Errorf("bad result %d", values[i])
			}
		})
	}
	wg.Wait()
}

func TestWorkerBatchLeases(t *testing.T) {
	t.Setenv("BATUTA_GRANULAR_RUNS", "true")
	t.Setenv("BATUTA_WORKER_BATCHES", "true")
	db, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	a := &api{s, testAdmin, testWorker}
	h := a.router()
	call(t, h, "PUT", "/api/workflows/simple/1", testAdmin, `{"steps":[{"id":"work","type":"WORKER","queue":"job"}]}`, 201)
	for range workerBatchSize {
		call(t, h, "POST", "/api/workflows/simple/1/start", testAdmin, "{}", 201)
	}
	var claims [workerBatchSize]*Claim
	var wg sync.WaitGroup
	for i := range claims {
		wg.Go(func() {
			worker := fmt.Sprintf("worker%d", i)
			got, fallback, err := s.pollPostgres(t.Context(), "job", "", worker, 1, false, nil)
			if err != nil || fallback || len(got) != 1 || got[0].Task.Worker != worker {
				t.Errorf("poll %d: %+v %v %v", i, got, fallback, err)
				return
			}
			claims[i] = got[0]
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	seen := map[string]bool{}
	for _, c := range claims {
		if seen[c.RunID] || c.Task.Lease == "" {
			t.Fatal("duplicate claim or missing lease")
		}
		seen[c.RunID] = true
	}
	// A bad lease cannot complete a sibling or invalidate a valid result.
	for i, c := range claims {
		wg.Go(func() {
			lease := c.Task.Lease
			if i == 0 {
				lease = "invalid"
			}
			err := a.settleTask(t.Context(), c.Task.ID, "complete", taskUpdate{Lease: lease})
			if (err != nil) != (i == 0) {
				t.Errorf("settlement %d: %v", i, err)
			}
		})
	}
	wg.Wait()
	var count int
	if err = db.QueryRow("SELECT count(*) FROM batuta_active_run").Scan(&count); err != nil || count != 1 {
		t.Fatalf("live %d err=%v", count, err)
	}
	// Invalid authorization and valid replay are both checked after a batch.
	c := claims[0]
	wrong := context.WithValue(t.Context(), principalContextKey{}, principal{Worker: workerAuthorization{ID: "not-owner"}})
	if err = a.settleTask(wrong, c.Task.ID, "complete", taskUpdate{Lease: c.Task.Lease}); err == nil {
		t.Fatal("wrong credential accepted")
	}
	for _, c := range claims {
		wg.Go(func() {
			if err := a.settleTask(t.Context(), c.Task.ID, "complete", taskUpdate{Lease: c.Task.Lease}); err != nil {
				t.Errorf("replay: %v", err)
			}
		})
	}
	wg.Wait()
	if err = db.QueryRow("SELECT count(*) FROM batuta_record WHERE bucket='runs' AND payload->>'status'='COMPLETED'").Scan(&count); err != nil || count != workerBatchSize {
		t.Fatalf("completed %d err=%v", count, err)
	}
}

func TestBatchRollback(t *testing.T) {
	t.Setenv("BATUTA_GRANULAR_RUNS", "true")
	t.Setenv("BATUTA_WORKER_BATCHES", "true")
	db, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	a := &api{s, testAdmin, testWorker}
	h := a.router()
	call(t, h, "PUT", "/api/workflows/simple/1", testAdmin, `{"steps":[{"id":"work","type":"WORKER","queue":"job"}]}`, 201)
	for range 2 {
		call(t, h, "POST", "/api/workflows/simple/1/start", testAdmin, "{}", 201)
	}
	p := queuePollRequest{queue: "job", count: 2, worker: "one", workers: []string{"one", "two"}}
	claims, _, err := p.claim(t.Context(), s.pg)
	if err != nil || len(claims) != 2 {
		t.Fatalf("claims=%d err=%v", len(claims), err)
	}
	if _, err = db.Exec(`CREATE FUNCTION reject_batch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'forced failure'; END $$;
 CREATE TRIGGER reject_batch BEFORE UPDATE ON batuta_run_epoch FOR EACH ROW EXECUTE FUNCTION reject_batch()`); err != nil {
		t.Fatal(err)
	}
	var jobs []*settleJob
	for _, c := range claims {
		jobs = append(jobs, &settleJob{id: c.Task.ID, apply: func(st *State) error {
			st.Runs[c.RunID].Status = "COMPLETED"
			return nil
		}})
	}
	if err = s.commitSettlements(workerAuthorization{}, jobs); err == nil {
		t.Fatal("missing rollback")
	}
	var n int
	if err = db.QueryRow("SELECT count(*) FROM batuta_active_run").Scan(&n); err != nil || n != 2 {
		t.Fatalf("active=%d err=%v", n, err)
	}
}
