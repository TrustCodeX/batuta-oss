package main

import (
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func TestAuditEntriesFollowCommittedAdministrativeActions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	store, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	wf := "/api/workflows/journal/1"
	definition := `{"steps":[{"id":"approve","type":"HUMAN"}]}`
	call(t, h, "PUT", wf, testAdmin, definition, 201)
	call(t, h, "PUT", wf, testAdmin, definition, 409)
	call(t, h, "GET", "/api/audit", testWorker, "", 401)
	start := func(want int) Run {
		t.Helper()
		req := httptest.NewRequest("POST", wf+"/start", strings.NewReader(`{"input":{"clientValue":"restricted-data"}}`))
		req.Header.Set("Authorization", "Bearer "+testAdmin)
		req.Header.Set("Idempotency-Key", "restricted-key")
		out := httptest.NewRecorder()
		h.ServeHTTP(out, req)
		if out.Code != want {
			t.Fatalf("start returned %d", out.Code)
		}
		return parse[Run](t, out.Body.Bytes())
	}
	run := start(201)
	if duplicate := start(200); duplicate.ID != run.ID {
		t.Fatal("idempotent start used another execution")
	}
	task := last(&run, "approve")
	call(t, h, "POST", "/api/tasks/"+task.ID+"/resolve", testAdmin, `{"output":{"decision":"restricted-payload"}}`, 200)
	call(t, h, "POST", "/api/tasks/"+task.ID+"/resolve", testAdmin, `{"output":{"decision":"already-done"}}`, 409)
	call(t, h, "POST", wf+"/archive", testAdmin, "", 204)
	call(t, h, "POST", wf+"/archive", testAdmin, "", 204)
	if newStore, err := openStore(path); err != nil {
		t.Fatal(err)
	} else {
		h = (&api{newStore, testAdmin, testWorker}).router()
	}
	result := call(t, h, "GET", "/api/audit", testAdmin, "", 200)
	if strings.Contains(string(result), "restricted") || strings.Contains(string(result), testAdmin) {
		t.Fatal("audit exposed confidential payload or credential")
	}
	total := parse[struct{ Total int }](t, result)
	if total.Total != 4 {
		t.Fatalf("audit should count only committed mutations, got %d", total.Total)
	}
	actions := parse[struct {
		Items []AuditEntry
		Total int
	}](t, call(t, h, "GET", "/api/audit?runId="+run.ID+"&limit=1", testAdmin, "", 200))
	if actions.Total != 2 || len(actions.Items) != 1 || actions.Items[0].Action != "task.approve" ||
		actions.Items[0].Actor != "admin-token" || actions.Items[0].AuthMethod != "token" || actions.Items[0].Target != task.ID {
		t.Fatalf("unexpected audit filter result: %+v", actions)
	}
	call(t, h, "GET", "/api/audit?from=invalid", testAdmin, "", 400)
}
