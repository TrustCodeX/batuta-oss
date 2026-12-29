package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

type catalogResult struct {
	Items                []catalogRow
	Offset, Limit, Total int
}

func TestWorkflowCatalog(t *testing.T) {
	t.Run("file", func(t *testing.T) { s, _ := openStore(""); checkCatalog(t, s) })
	t.Run("postgres", func(t *testing.T) {
		db, dsn := notificationDB(t)
		s, err := openPostgres(dsn, "")
		if err != nil {
			t.Fatal(err)
		}
		defer s.close()
		checkCatalog(t, s)
		// An unrelated unreadable definition or run would break a full-state read.
		_, err = db.Exec(`INSERT INTO batuta_record(bucket,record_key,payload) VALUES
  ('definitions','other','{"1":{"version":1,"steps":"unreadable"}}'),
  ('runs','bad','{"id":42,"status":"COMPLETED"}'),
  ('runs','live','{"id":"live","definition":{"name":"a"},"status":"PAUSED"}'),
  ('runs','child','{"id":"child","definition":{"name":"a"},"parentId":"live","status":"RUNNING"}'),
  ('runs','queued','{"id":"queued","definition":{"name":"a"},"status":"QUEUED"}'),
  ('localUsers','viewer','{"username":"viewer","role":"viewer"}')`)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec(`UPDATE batuta_revision SET revision=revision+1`); err != nil {
			t.Fatal(err)
		}
		s.localAuth = &localConsoleAuth{origin: "https://example.org"}
		s.identity = &consoleOIDC{origin: "https://example.org", secure: true}
		a := &api{s, testAdmin, testWorker}
		h := a.router()
		for _, method := range []string{"oidc", "local"} {
			cookie := strings.Repeat(method, 11)[:43]
			session, _ := json.Marshal(consoleSession{principal{Method: method, Subject: "viewer", Role: "viewer"}, time.Now().Add(time.Hour)})
			if _, err = db.Exec("INSERT INTO batuta_record(bucket,record_key,payload) VALUES ('consoleSessions',$1,$2)", cookieDigest(cookie), session); err != nil {
				t.Fatal(err)
			}
			get := func(path string, want int) {
				r := httptest.NewRequest("GET", path, nil)
				r.AddCookie(&http.Cookie{Name: consoleCookieName(true, false), Value: cookie})
				w := httptest.NewRecorder()
				h.ServeHTTP(w, r)
				if w.Code != want {
					t.Fatalf("%s %s: %d %s", method, path, w.Code, w.Body)
				}
			}
			for _, path := range []string{"/api/workflow-catalog?limit=1", "/api/project-summaries", "/api/workflows/a/1", "/api/workflows/a/versions", "/api/workflows/a/diff?from=1&to=2"} {
				get(path, 200)
			}
			if method == "local" {
				if _, err = db.Exec(`UPDATE batuta_record SET payload=payload||'{"disabled":true}' WHERE bucket='localUsers'`); err != nil {
					t.Fatal(err)
				}
				get("/api/workflow-catalog", 401)
			}
		}
		got := parse[concurrencyView](t, call(t, h, "GET", "/api/workflows/a/concurrency", testAdmin, "", 200))
		if got.Active != 1 || got.Queued != 1 {
			t.Fatal(got)
		}
		call(t, h, "GET", "/api/workflows/missing/concurrency", testAdmin, "", 404)
	})
}

func checkCatalog(t *testing.T, s *Store) {
	t.Helper()
	h := (&api{s, testAdmin, testWorker}).router()
	if err := s.updateActive(func(state *State) error {
		state.Projects["shop"] = Project{ID: "shop", Name: "Vendas"}
		state.Projects["empty"] = Project{ID: "empty", Name: "Empty"}
		state.WorkflowProjects["a"] = "shop"
		for name, envs := range map[string][]string{"a": {"", "dev", "production", "sandbox", "production", "dev", "dev", "sandbox"}, "b": {""}, "c": {"sandbox"}} {
			state.Definitions[name] = map[int]Definition{}
			for i, env := range envs {
				d := Definition{Name: name, Version: i + 1, Environment: env, Archived: i > 5 || name == "c", Steps: []Step{{ID: "private", Type: "NOOP"}}}
				if i == 1 {
					d.Description = "Discount 50%"
				}
				state.Definitions[name][d.Version] = d
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	const path = "/api/workflow-catalog"
	read := func(query string, total int) []catalogRow {
		raw := call(t, h, "GET", path+"?"+query, testAdmin, "", 200)
		result := parse[catalogResult](t, raw)
		if result.Total != total || result.Items == nil || strings.Contains(string(raw), "private") {
			t.Fatalf("%s: %s", query, raw)
		}
		return result.Items
	}
	all := read("limit=1", 2)
	if len(all) != 1 || all[0].Name != "a" || all[0].Project != "shop" || !reflect.DeepEqual(all[0].Versions, map[string]int{"production": 5, "dev": 6, "sandbox": 4, "legacy": 1}) {
		t.Fatal(all)
	}
	for _, q := range []string{"project=shop", "q=VENdas", "q=50%25", "environment=production", "environment=dev&q=discount", "environment=sandbox"} {
		if !reflect.DeepEqual(all, read(q, 1)) {
			t.Fatal(q)
		}
	}
	read("environment=production&q=discount", 0)
	read("q=_", 0)
	read("project=empty", 0)
	if read("project=-", 1)[0].Name != "b" || read("environment=legacy&offset=1", 2)[0].Name != "b" {
		t.Fatal("legacy or unassigned")
	}
	if len(read("offset=2", 2)) != 0 {
		t.Fatal("past end")
	}
	archived := read("archived=true&limit=2", 3)
	if len(archived) != 2 || archived[0].Version != 8 || archived[1].Version != 7 || archived[1].Environment != "dev" {
		t.Fatal(archived)
	}
	read("archived=true&environment=sandbox", 2)
	for _, q := range []string{"project=!", "limit=201", "offset=-1", "environment=test", "archived=1", "q=%00"} {
		call(t, h, "GET", path+"?"+q, testAdmin, "", 400)
	}
	call(t, h, "GET", path, testWorker, "", 401)
	call(t, h, "GET", "/api/project-summaries?workflow=!", testAdmin, "", 400)
	summaries := parse[[]projectSummary](t, call(t, h, "GET", "/api/project-summaries?workflow=a", testAdmin, "", 200))
	if len(summaries) != 2 || summaries[0].Count != 0 || summaries[1].Count != 1 || !summaries[1].Selected {
		t.Fatal(summaries)
	}
	if len(parse[[]Definition](t, call(t, h, "GET", "/api/workflows", testAdmin, "", 200))) != 10 {
		t.Fatal("legacy API changed")
	}
}

func TestCatalog100k(t *testing.T) {
	if os.Getenv("BATUTA_TEST_CATALOG_SCALE") != "true" {
		t.Skip("set BATUTA_TEST_CATALOG_SCALE=true for 100 projects with 1000 workflows each")
	}
	db, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	_, err = db.Exec(`INSERT INTO batuta_record SELECT 'projects','p'||i,jsonb_build_object('id','p'||i,'name','Store '||i) FROM generate_series(0,99) i;
 INSERT INTO batuta_record SELECT 'workflowProjects','workflow-'||i,to_jsonb('p'||(i/1000)) FROM generate_series(0,99999) i;
 INSERT INTO batuta_record SELECT 'definitions','workflow-'||i,jsonb_build_object('1',jsonb_build_object('name','workflow-'||i,'version',1,'environment','dev','steps','[{"id":"a","type":"NOOP"}]'::jsonb)) FROM generate_series(0,99999) i;
 ANALYZE batuta_record`)
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{s, testAdmin, testWorker}).router()
	for _, tc := range []struct {
		query string
		total int
	}{{"", 100000}, {"&offset=99975", 100000}, {"&project=p87", 1000}, {"&environment=dev&q=workflow-99999", 1}, {"&environment=production", 0}, {"&archived=true", 0}} {
		start := time.Now()
		raw := call(t, h, "GET", "/api/workflow-catalog?limit=25"+tc.query, testAdmin, "", 200)
		got := parse[catalogResult](t, raw)
		t.Logf("%s total=%d items=%d bytes=%d duration=%s", tc.query, got.Total, len(got.Items), len(raw), time.Since(start))
		if got.Total != tc.total || len(got.Items) != min(25, tc.total) || len(raw) > 5000 {
			t.Fatal(got)
		}
	}
	summaries := parse[[]projectSummary](t, call(t, h, "GET", "/api/project-summaries", testAdmin, "", 200))
	if len(summaries) != 100 || summaries[0].Count != 1000 {
		t.Fatal(len(summaries))
	}
}
