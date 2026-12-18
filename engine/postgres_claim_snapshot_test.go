package main

import (
	"testing"
	"time"
)

// Under READ COMMITTED the queue snapshot can predate the canonical record
// returned by LockRows. A stale attempt must not consume the only LIMIT slot.
func TestClaimSkipsStaleQueueSnapshot(t *testing.T) {
	db, _ := notificationDB(t)
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	_, err = tx.Exec(`
CREATE TEMP TABLE batuta_record (LIKE batuta_record INCLUDING DEFAULTS);
CREATE TEMP TABLE batuta_worker_queue (LIKE batuta_worker_queue);
INSERT INTO batuta_record (bucket, record_key, payload) VALUES
('runs', 'a', '{"tasks":{"step":[{"id":"claimed","status":"IN_PROGRESS"}]}}'),
('runs', 'b', '{"tasks":{"step":[{"id":"replacement","status":"QUEUED"}]}}'),
('runs', 'c', '{"tasks":{"step":[{"id":"ready","status":"QUEUED"}]}}');
INSERT INTO batuta_worker_queue (task_id,run_id,ref,queue,domain,kind,ready_at,priority) VALUES
('claimed','a','step','job','','WORKER','epoch',3),
('expired','b','step','job','','WORKER','epoch',2),
('ready','c','step','job','','WORKER','epoch',1);`)
	if err != nil {
		t.Fatal(err)
	}
	var id, runID, ref string
	var payload []byte
	err = tx.QueryRow(postgresClaimCandidates, "job", "", false, time.Now(), 1, "").
		Scan(&id, &runID, &ref, &payload)
	if err != nil || id != "ready" {
		t.Fatalf("got %q, want ready, err=%v", id, err)
	}
}
