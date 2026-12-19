package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestConcurrentBatchStarts(t *testing.T) {
	for _, k := range []string{"BATUTA_GRANULAR_RUNS", "BATUTA_BATCHED_AUDIT", "BATUTA_START_BATCHES"} {
		t.Setenv(k, "true")
	}
	db, dsn := notificationDB(t)
	var replicas []*api
	for range 2 {
		s, err := openPostgres(dsn, "")
		if err != nil {
			t.Fatal(err)
		}
		defer s.close()
		if !s.pg.startBatches {
			t.Fatal("batches disabled")
		}
		replicas = append(replicas, &api{s, testAdmin, testWorker})
	}
	call(t, replicas[0].router(), "PUT", "/api/workflows/simple/1", testAdmin, `{"steps":[{"id":"work","type":"WORKER","queue":"job"}]}`, 201)
	actor := principal{Role: "admin"}
	var wg sync.WaitGroup
	var mu sync.Mutex
	ids := map[string]string{}
	created := 0
	for i := range 80 {
		wg.Go(func() {
			key := fmt.Sprint(i % 13)
			r, status, err := replicas[i%2].startWorkflow(actor, "simple", 1, key, startRequest{Correlation: key})
			if err != nil || r == nil || r.Correlation != key || (status != 201 && status != 200) {
				t.Errorf("start %d: %v status=%d", i, err, status)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if old := ids[key]; old != "" && old != r.ID {
				t.Errorf("duplicate: %s", key)
			}
			ids[key] = r.ID
			if status == 201 {
				created++
			}
		})
	}
	wg.Wait()
	if len(ids) != 13 || created != 13 {
		t.Fatalf("ids=%d created=%d", len(ids), created)
	}
	if _, _, err := replicas[0].startWorkflow(actor, "simple", 1, "0", startRequest{Correlation: "changed"}); err == nil {
		t.Fatal("accepted conflicting input")
	}
	var runs, keys, audit, live, queue int
	if err := db.QueryRow(`SELECT count(*) FILTER(WHERE bucket='runs'),count(*) FILTER(WHERE bucket='idempotency'),
 count(*) FILTER(WHERE bucket='audit' AND audit_batched),(SELECT count(*) FROM batuta_active_run),
 (SELECT count(*) FROM batuta_worker_queue) FROM batuta_record`).Scan(&runs, &keys, &audit, &live, &queue); err != nil {
		t.Fatal(err)
	}
	if runs != 13 || keys != 13 || audit != 13 || live != 13 || queue != 13 {
		t.Fatalf("runs=%d keys=%d audit=%d live=%d queue=%d", runs, keys, audit, live, queue)
	}
}

func TestStartBatchIsolation(t *testing.T) {
	for _, k := range []string{"BATUTA_GRANULAR_RUNS", "BATUTA_BATCHED_AUDIT", "BATUTA_START_BATCHES"} {
		t.Setenv(k, "true")
	}
	db, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	a := &api{s, testAdmin, testWorker}
	call(t, a.router(), "PUT", "/api/workflows/simple/1", testAdmin, `{"steps":[{"id":"work","type":"WORKER","queue":"job"}]}`, 201)
	group := startGroupKey{"simple", 1}
	job := func(value string) *startJob {
		return &startJob{apply: func(local *State) error {
			d, _ := local.definition("simple", 1, false)
			now := time.Now().UTC()
			r := local.start(d, Object{"value": value}, "", "", "", now)
			local.advance(r, now)
			return nil
		}}
	}
	invalid := errors.New("bad input")
	rejected := &startJob{apply: func(*State) error { return invalid }}
	valid := job("normal")
	if err = s.commitStarts(group, []*startJob{valid, rejected}); err != nil || valid.err != nil || !valid.handled || rejected.err != invalid {
		t.Fatalf("validation %v %#v %#v", err, valid, rejected)
	}
	bad, good := job("\x00"), job("good")
	if err = s.commitStarts(group, []*startJob{bad, good}); err != nil || bad.handled || good.handled {
		t.Fatalf("data exception %v", err)
	}
	if _, err = db.Exec(`CREATE FUNCTION reject_start() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'forced failure'; END $$;
 CREATE TRIGGER reject_start BEFORE UPDATE ON batuta_run_epoch FOR EACH ROW EXECUTE FUNCTION reject_start()`); err != nil {
		t.Fatal(err)
	}
	if err = s.commitStarts(group, []*startJob{job("a"), job("b")}); err == nil {
		t.Fatal("missing rollback")
	}
	var n int
	if err = db.QueryRow("SELECT count(*) FROM batuta_worker_queue").Scan(&n); err != nil || n != 1 {
		t.Fatalf("queue=%d err=%v", n, err)
	}
}

func TestPublishHints(t *testing.T) {
	var stats notificationStats
	ok := func(context.Context, string) error { return nil }
	for _, n := range []int{1, 2, 9, 32} {
		if err := publishHints(t.Context(), "bench", n, 4, &stats, ok); err != nil {
			t.Fatal(err)
		}
	}
	if stats.published.Load() != 44 {
		t.Fatal(stats.published.Load())
	}
	failed := errors.New("broker unavailable")
	if err := publishHints(t.Context(), "bench", 32, 4, &stats, func(context.Context, string) error { return failed }); err != failed || stats.published.Load() != 44 {
		t.Fatal(err)
	}
}
