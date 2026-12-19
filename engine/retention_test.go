package main

import (
	"compress/gzip"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testRetentionStores(t *testing.T, check func(*testing.T, *Store)) {
	for _, backend := range []string{"file", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var store *Store
			var err error
			if backend == "postgres" {
				_, dsn := notificationDB(t)
				store, err = openPostgres(dsn, "")
			} else {
				store, err = openStore("")
			}
			if err != nil {
				t.Fatal(err)
			}
			defer store.close()
			check(t, store)
		})
	}
}

func TestRunDeletionArchivesBeforeRemovingAndProtectsRelatedRuns(t *testing.T) {
	testRetentionStores(t, checkRunDeletionArchivesBeforeRemovingAndProtectsRelatedRuns)
}

func checkRunDeletionArchivesBeforeRemovingAndProtectsRelatedRuns(t *testing.T, store *Store) {
	store.retentionDir = t.TempDir()
	handler := (&api{store, testAdmin, testWorker}).router()
	call(t, handler, "PUT", "/api/workflows/cleanup/1", testAdmin, `{"steps":[{"id":"step","type":"SET","input":{"result":"preserved"}}]}`, 201)
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/api/workflows/cleanup/1/start", strings.NewReader(`{}`))
	r.Header.Set("Authorization", "Bearer "+testAdmin)
	r.Header.Set("Idempotency-Key", "cleanup-key")
	handler.ServeHTTP(w, r)
	if w.Code != 201 {
		t.Fatalf("start failed %d %s", w.Code, w.Body)
	}
	var run Run
	if err := json.Unmarshal(w.Body.Bytes(), &run); err != nil {
		t.Fatal(err)
	}
	call(t, handler, "DELETE", "/api/runs/"+run.ID, testWorker, "", 401)
	if err := store.update(func(s *State) error {
		s.Runs["child"] = &Run{ID: "child", Previous: run.ID, Status: "RUNNING"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	call(t, handler, "DELETE", "/api/runs/"+run.ID, testAdmin, "", 409)
	call(t, handler, "POST", "/api/runs/delete", testAdmin, `{"ids":["`+run.ID+`","child"]}`, 409)
	if err := store.update(func(s *State) error {
		s.Runs["child"].Status = "COMPLETED"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(store.retentionDir, "blocked"), []byte("file"), 0600); err != nil {
		t.Fatal(err)
	}
	dir := store.retentionDir
	store.retentionDir = filepath.Join(dir, "blocked")
	call(t, handler, "POST", "/api/runs/delete", testAdmin, `{"ids":["`+run.ID+`","child"]}`, 500)
	call(t, handler, "GET", "/api/runs/"+run.ID, testAdmin, "", 200)
	store.retentionDir = dir
	raw := call(t, handler, "POST", "/api/runs/delete", testAdmin, `{"ids":["`+run.ID+`","child"]}`, 200)
	var result runRemoval
	if err := json.Unmarshal(raw, &result); err != nil {
		t.Fatal(err)
	}
	if len(result.IDs) != 2 || result.Archive == "" {
		t.Fatalf("unexpected result %s", raw)
	}
	archive := readDeletionExport(t, dir, result.Archive)
	if len(archive.Runs) != 2 || archive.Runs[0].ID != run.ID || archive.Runs[0].Tasks["step"][0].Output["result"] != "preserved" {
		t.Fatalf("archive does not preserve execution: %+v", archive)
	}
	call(t, handler, "GET", "/api/runs/"+run.ID, testAdmin, "", 404)
	retry := httptest.NewRequest(http.MethodPost, "/api/workflows/cleanup/1/start", strings.NewReader(`{}`))
	retry.Header.Set("Authorization", "Bearer "+testAdmin)
	retry.Header.Set("Idempotency-Key", "cleanup-key")
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, retry)
	if w.Code != 410 {
		t.Fatalf("removed start key replayed: %d", w.Code)
	}
}

func readDeletionExport(t *testing.T, dir, name string) deletionExport {
	t.Helper()
	file, err := os.Open(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	reader, err := gzip.NewReader(file)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	var archive deletionExport
	if err := json.NewDecoder(reader).Decode(&archive); err != nil {
		t.Fatal(err)
	}
	return archive
}

func TestRetentionExportsOnlyExpiredCompleteFamilies(t *testing.T) {
	testRetentionStores(t, checkRetentionExportsOnlyExpiredCompleteFamilies)
}

func checkRetentionExportsOnlyExpiredCompleteFamilies(t *testing.T, store *Store) {
	store.retentionDir = t.TempDir()
	now := time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)
	cutoff := now.AddDate(0, 0, -90)
	if err := store.update(func(s *State) error {
		for _, run := range []*Run{
			{ID: "old", Updated: cutoff, Status: "COMPLETED"},
			{ID: "protected", Updated: cutoff, Status: "COMPLETED"},
			{ID: "old-parent", Updated: cutoff, Status: "COMPLETED"},
			{ID: "new-child", Parent: "old-parent", Updated: now, Status: "COMPLETED"},
			{ID: "running", Updated: cutoff, Status: "RUNNING"},
		} {
			s.Runs[run.ID] = run
		}
		s.Schedules["live"] = Schedule{Name: "live", Enabled: true, LastRun: "protected"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	out, err := store.pruneRuns(cutoff, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(out.IDs) != 1 || out.IDs[0] != "old" || len(readDeletionExport(t, store.retentionDir, out.Archive).Runs) != 1 {
		t.Fatalf("unexpected purge: %+v", out)
	}
	second, err := store.pruneRuns(cutoff, now)
	if err != nil || len(second.IDs) != 0 {
		t.Fatalf("prune is not repeatable: %+v %v", second, err)
	}
}

func TestArchivedDefinitionRemovalKeepsRunSnapshotAndReservesVersion(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	store.retentionDir = t.TempDir()
	handler := (&api{store, testAdmin, testWorker}).router()
	path := "/api/workflows/obsolete/1"
	body := `{"steps":[{"id":"start","type":"SET"}]}`
	call(t, handler, "PUT", path, testAdmin, body, 201)
	raw := call(t, handler, "POST", path+"/start", testAdmin, `{}`, 201)
	var run Run
	if err := json.Unmarshal(raw, &run); err != nil {
		t.Fatal(err)
	}
	call(t, handler, "DELETE", path, testAdmin, "", 409)
	call(t, handler, "POST", path+"/archive", testAdmin, "", 204)
	call(t, handler, "DELETE", path, testAdmin, "", 200)
	call(t, handler, "GET", path, testAdmin, "", 404)
	call(t, handler, "GET", "/api/runs/"+run.ID+"?view=definition", testAdmin, "", 200)
	call(t, handler, "PUT", path, testAdmin, body, 409)
}

func TestPostgresDeleteDefinitionSkipsHistory(t *testing.T) {
	db, dsn := notificationDB(t)
	store, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	store.retentionDir = t.TempDir()
	h := (&api{store, testAdmin, testWorker}).router()
	path := "/api/workflows/obsolete/1"
	body := `{"steps":[{"id":"start","type":"SET"}]}`
	call(t, h, "PUT", path, testAdmin, body, 201)
	var run Run
	if err = json.Unmarshal(call(t, h, "POST", path+"/start", testAdmin, "{}", 201), &run); err != nil {
		t.Fatal(err)
	}
	call(t, h, "POST", path+"/archive", testAdmin, "", 204)
	// A legacy terminal payload that cannot decode as a current Run makes
	// any accidental full-history scan fail deterministically.
	if _, err = db.Exec(`INSERT INTO batuta_record(bucket,record_key,payload) VALUES
 ('runs','legacy','{"id":"legacy","status":"COMPLETED","input":42}')`); err != nil {
		t.Fatal(err)
	}
	if os.Getenv("BATUTA_TEST_MILLION_HISTORY") == "true" {
		sql, err := os.ReadFile("../tests/transports/p8.sql")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec(string(sql)); err != nil {
			t.Fatal(err)
		}
	}
	started := time.Now()
	var result struct{ Archive string }
	if err = json.Unmarshal(call(t, h, "DELETE", path, testAdmin, "", 200), &result); err != nil {
		t.Fatal(err)
	}
	t.Logf("delete and export: %s", time.Since(started))
	d := readDeletionExport(t, store.retentionDir, result.Archive).Definition
	if d == nil || d.Name != "obsolete" || d.Version != 1 || !d.Archived {
		t.Fatalf("bad export: %+v", d)
	}
	call(t, h, "GET", path, testAdmin, "", 404)
	call(t, h, "GET", "/api/runs/"+run.ID+"?view=definition", testAdmin, "", 200)
	call(t, h, "PUT", path, testAdmin, body, 409)
}
