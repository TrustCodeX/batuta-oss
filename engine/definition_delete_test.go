package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

const deletionAPI = "/api/workflow-deletions"
const deletionBody = `{"items":[{"name":"obsolete","version":1},{"name":"obsolete","version":2}]}`

func TestDefinitionDeletionJobs(t *testing.T) {
	testRetentionStores(t, func(t *testing.T, s *Store) {
		s.retentionDir = t.TempDir()
		h := (&api{s, testAdmin, testWorker}).router()
		body := `{"steps":[{"id":"work","type":"WORKER","queue":"job"}]}`
		path := "/api/workflows/obsolete/"
		call(t, h, "PUT", path+"1", testAdmin, body, 201)
		call(t, h, "PUT", path+"2", testAdmin, body, 201)
		call(t, h, "POST", path+"1/archive", testAdmin, "", 204)
		call(t, h, "POST", deletionAPI, testWorker, deletionBody, 401)
		call(t, h, "POST", deletionAPI, testAdmin, deletionBody, 409)
		call(t, h, "POST", deletionAPI, testAdmin, `{"items":[]}`, 400)
		call(t, h, "POST", deletionAPI, testAdmin, `{"items":[{"name":"obsolete","version":1},{"name":"obsolete","version":1}]}`, 400)
		if pending, err := s.deletionPending(t.Context()); err != nil || pending {
			t.Fatalf("partial enqueue %v %v", pending, err)
		}
		call(t, h, "POST", path+"2/archive", testAdmin, "", 204)
		enqueue := func() []deletionProgress {
			var out struct{ Items []deletionProgress }
			if err := json.Unmarshal(call(t, h, "POST", deletionAPI, testAdmin, deletionBody, 202), &out); err != nil || len(out.Items) != 2 {
				t.Fatalf("enqueue %v %v", out, err)
			}
			return out.Items
		}
		jobs := enqueue()
		if jobs[0].Status != "DELETING" || jobs[0].ID != enqueue()[0].ID {
			t.Fatal("duplicate request")
		}
		call(t, h, "DELETE", path+"1", testAdmin, "", 409)
		if err := s.updateExecution(func(st *State) error {
			j := st.DefinitionDeletions["obsolete/1"]
			j.Lease = "lost"
			j.Updated = time.Now().Add(-2 * time.Minute)
			st.DefinitionDeletions[j.key()] = j
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		dir := s.retentionDir
		s.retentionDir = filepath.Join(dir, "file")
		if err := os.WriteFile(s.retentionDir, nil, 0600); err != nil {
			t.Fatal(err)
		}
		if err := s.processDefinitionDeletions(t.Context()); err != nil {
			t.Fatal(err)
		}
		call(t, h, "GET", path+"1", testAdmin, "", 200)
		var out struct{ Items []deletionProgress }
		if err := json.Unmarshal(call(t, h, "GET", deletionAPI, testAdmin, "", 200), &out); err != nil || len(out.Items) != 2 || out.Items[0].Status != "FAILED" || out.Items[0].Error == "" {
			t.Fatalf("failed status %+v %v", out, err)
		}
		s.retentionDir = dir
		if jobs[0].ID == enqueue()[0].ID {
			t.Fatal("missing retry")
		}
		if err := s.processDefinitionDeletions(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := s.processDefinitionDeletions(t.Context()); err != nil {
			t.Fatal(err)
		}
		for _, j := range enqueue() {
			if j.Status != "COMPLETED" || readDeletionExport(t, dir, j.Archive).Definition.Version != j.Version {
				t.Fatalf("status %+v", j)
			}
			call(t, h, "GET", "/api/workflows/"+j.key(), testAdmin, "", 404)
			call(t, h, "PUT", "/api/workflows/"+j.key(), testAdmin, body, 409)
		}
	})
}

func TestFileDeletionRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.json")
	s, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	s.retentionDir = dir
	h := (&api{s, testAdmin, testWorker}).router()
	call(t, h, "PUT", "/api/workflows/old/1", testAdmin, `{"steps":[{"id":"start","type":"SET"}]}`, 201)
	call(t, h, "POST", "/api/workflows/old/1/archive", testAdmin, "", 204)
	call(t, h, "POST", deletionAPI, testAdmin, `{"items":[{"name":"old","version":1}]}`, 202)
	s.close()
	fresh, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.close()
	fresh.retentionDir = dir
	if err = fresh.processDefinitionDeletions(t.Context()); err != nil {
		t.Fatal(err)
	}
	if fresh.state.DefinitionDeletions["old/1"].Status != "COMPLETED" {
		t.Fatal("did not resume")
	}
}

func TestDefinitionDeletionLimitAndDependencies(t *testing.T) {
	_, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	s.retentionDir = t.TempDir()
	h := (&api{s, testAdmin, testWorker}).router()
	targets := make([]definitionTarget, 101)
	if err = s.updateExecution(func(st *State) error {
		st.Definitions["old"] = map[int]Definition{}
		for i := range targets {
			targets[i] = definitionTarget{"old", i + 1}
			st.Definitions["old"][i+1] = Definition{Name: "old", Version: i + 1, Archived: true}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if os.Getenv("BATUTA_TEST_MILLION_HISTORY") == "true" {
		sql, err := os.ReadFile("../tests/transports/p8.sql")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = s.pg.db.Exec(string(sql)); err != nil {
			t.Fatal(err)
		}
	}
	enqueue := func(n, want int) {
		body, _ := json.Marshal(Object{"items": targets[:n]})
		call(t, h, "POST", deletionAPI, testAdmin, string(body), want)
	}
	enqueue(101, 400)
	started := time.Now()
	enqueue(100, 202)
	t.Logf("Accepted 100 requests in %s", time.Since(started))
	if err = s.updateExecution(func(st *State) error {
		st.Schedules["keep"] = Schedule{Name: "keep", Workflow: "old", Version: 1}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for range 6 {
		if err = s.processDefinitionDeletions(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	var out struct{ Items []deletionProgress }
	if err = json.Unmarshal(call(t, h, "GET", deletionAPI, testAdmin, "", 200), &out); err != nil || len(out.Items) != 100 {
		t.Fatalf("jobs=%d err=%v", len(out.Items), err)
	}
	for _, j := range out.Items {
		if j.Version == 1 && j.Status != "FAILED" || j.Version != 1 && j.Status != "COMPLETED" {
			t.Fatalf("unexpected result %+v", j)
		}
	}
	t.Logf("Checked 100 results after %s (no ticker delay)", time.Since(started))
	call(t, h, "GET", "/api/workflows/old/1", testAdmin, "", 200)
	call(t, h, "GET", "/api/workflows/old/101", testAdmin, "", 200)
}

func TestArchivedProductionDeletionProtected(t *testing.T) {
	var s State
	s.Definitions = map[string]map[int]Definition{"protected": {1: {Name: "protected", Version: 1, Environment: production, Archived: true}}}
	if s.checkDefinitionRemoval("protected", 1) == nil {
		t.Fatal("archived production version must remain protected")
	}
}
