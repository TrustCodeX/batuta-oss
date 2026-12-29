package main

import (
	"testing"
)

// Console settings must not depend on the size of the run history. A finished
// run that cannot be decoded makes any full-state mutation fail.
func TestConfigurationWritesSkipRunHistory(t *testing.T) {
	db, dsn := notificationDB(t)
	store, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	h := (&api{store, testAdmin, testWorker}).router()
	call(t, h, "PUT", "/api/workflows/work/1", testAdmin, `{"steps":[{"id":"one","type":"WORKER","queue":"x"}]}`, 201)
	if _, err = db.Exec(`INSERT INTO batuta_record(bucket,record_key,payload)
 VALUES ('runs','unreadable','{"id":5,"status":"COMPLETED"}')`); err != nil {
		t.Fatal(err)
	}
	if store.update(func(*State) error { return nil }) == nil {
		t.Fatal("the fixture must break full-state mutations")
	}

	for _, c := range []struct {
		method, path, body string
		status             int
	}{
		{"PUT", "/api/projects/payments", `{"name":"Payments"}`, 200},
		{"PUT", "/api/workflows/work/project", `{"project":"payments"}`, 204},
		{"PUT", "/api/workflows/work/concurrency", `{"limit":2}`, 200},
		{"PUT", "/api/queues/x/pause", `{"paused":true}`, 200},
		{"PUT", "/api/triggers/order", `{"event":"order.created","workflow":"work"}`, 200},
		{"DELETE", "/api/triggers/order", "", 204},
		{"PUT", "/api/webhooks/order", `{"event":"order.created","enabled":true}`, 200},
		{"POST", "/api/webhooks/order/rotate", "", 200},
		{"DELETE", "/api/webhooks/order", "", 204},
		{"POST", "/api/event", `{"name":"order","event":"order.created","actions":[{"action":"start_workflow","start_workflow":{"name":"work"}}]}`, 200},
		{"DELETE", "/api/event/order", "", 200},
		{"PUT", "/api/schedules/daily", `{"workflow":"work","cron":"0 0 9 * * *","timezone":"UTC","enabled":true}`, 200},
		{"PUT", "/api/scheduler/schedules/daily/pause", "", 200},
		{"PUT", "/api/scheduler/bulk/resume", `["daily"]`, 200},
		{"DELETE", "/api/scheduler/schedules/daily", "", 200},
		{"DELETE", "/api/schedules/daily", "", 204},
	} {
		call(t, h, c.method, c.path, testAdmin, c.body, c.status)
	}

	var projects, members, history, audits int
	if err = db.QueryRow(`SELECT count(*) FILTER (WHERE bucket='projects' AND record_key='payments'),
 count(*) FILTER (WHERE bucket='workflowProjects' AND record_key='work'),
 count(*) FILTER (WHERE bucket='runs' AND record_key='unreadable'),
 count(*) FILTER (WHERE bucket='audit' AND payload->>'action'='project.save')
 FROM batuta_record`).Scan(&projects, &members, &history, &audits); err != nil {
		t.Fatal(err)
	}
	if projects != 1 || members != 1 || history != 1 || audits != 1 {
		t.Fatalf("projects=%d members=%d history=%d audits=%d", projects, members, history, audits)
	}
}
