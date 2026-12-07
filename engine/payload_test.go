package main

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPayloadsAreContentAddressedAndWorkerScoped(t *testing.T) {
	store, _ := openStore("")
	store.payloadDir = t.TempDir()
	h := (&api{store, testAdmin, testWorker}).router()
	payload := `{"order":"B42"}`
	location := parse[Object](t, call(t, h, "POST", "/api/payloads", testAdmin, payload, 201))
	id := location["$payload"].(string)
	identical := parse[Object](t, call(t, h, "POST", "/api/payloads", testAdmin, payload, 201))
	if identical["$payload"] != id {
		t.Fatal(identical)
	}
	other := parse[Object](t, call(t, h, "POST", "/api/payloads", testAdmin, `{"order":"private"}`, 201))
	if raw := string(call(t, h, "GET", "/api/payloads/"+id, testAdmin, "", 200)); raw != payload {
		t.Fatal(raw)
	}
	call(t, h, "GET", "/api/payloads/"+id, testWorker, "", 401)
	call(t, h, "PUT", "/api/workflows/payload/1", testAdmin, `{"steps":[{"id":"process","type":"WORKER","queue":"blob","input":{"file":"${workflow.input.file}"}}]}`, 201)
	call(t, h, "POST", "/api/workflows/payload/1/start", testAdmin, `{"input":{"file":{"$payload":"`+id+`"}}}`, 201)
	claim := parse[Claim](t, call(t, h, "POST", "/api/worker/poll/blob", testWorker, `{"workerId":"blob"}`, 200))
	prefix := "/api/worker/tasks/" + claim.Task.ID
	check := func(method, path, body, lease string, want int) string {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+testWorker)
		r.Header.Set("X-Batuta-Lease", lease)
		response := httptest.NewRecorder()
		h.ServeHTTP(response, r)
		if response.Code != want {
			t.Fatalf("%s: got %d want %d: %s", path, response.Code, want, response.Body)
		}
		return response.Body.String()
	}
	check(http.MethodGet, prefix+"/payload/"+other["$payload"].(string), "", claim.Task.Lease, 403)
	check(http.MethodGet, prefix+"/payload/"+id, "", "wrong", 403)
	if response := check(http.MethodGet, prefix+"/payload/"+id, "", claim.Task.Lease, 200); response != payload {
		t.Fatal(response)
	}
	check(http.MethodPost, prefix+"/payloads", `{"shipped":true}`, claim.Task.Lease, 201)
	call(t, h, "POST", prefix+"/complete", testWorker, `{"lease":"`+claim.Task.Lease+`"}`, 204)
	check(http.MethodGet, prefix+"/payload/"+id, "", claim.Task.Lease, 403)
}

func TestPostgresImportsAndServesPayloads(t *testing.T) {
	dsn := os.Getenv("BATUTA_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("BATUTA_TEST_DATABASE_URL not set")
	}
	connection, err := url.Parse(dsn)
	if err != nil || connection.Host == "" {
		t.Fatal("use a PostgreSQL URL")
	}
	database, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	schema := "batuta_test_" + newID()
	if _, err := database.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	defer database.Exec("DROP SCHEMA " + schema + " CASCADE")
	options := connection.Query()
	options.Set("search_path", schema)
	connection.RawQuery = options.Encode()

	snapshot := filepath.Join(t.TempDir(), "state.json")
	file, err := openStore(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	file.payloadDir = filepath.Join(filepath.Dir(snapshot), "payloads")
	before := (&api{file, testAdmin, testWorker}).router()
	call(t, before, "PUT", "/api/projects/payments", testAdmin, `{"name":"Payments"}`, 200)
	call(t, before, "PUT", "/api/workflows/work/1?project=payments", testAdmin, `{"steps":[{"id":"hold","type":"HUMAN"}]}`, 201)
	run := parse[Run](t, call(t, before, "POST", "/api/workflows/work/1/start", testAdmin, "{}", 201))
	body := "{ \"migrated\": true }\n"
	id := parse[Object](t, call(t, before, "POST", "/api/payloads", testAdmin, body, 201))["$payload"].(string)

	if err := file.update(func(state *State) error {
		state.Conductor["raw"] = map[int]json.RawMessage{1: json.RawMessage(`{"z":1.25e5,"a":9007199254740993}`)}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	t.Setenv("BATUTA_DATABASE_URL", connection.String())
	t.Setenv("BATUTA_IMPORT_SNAPSHOT", snapshot)
	for range 2 {
		if err := storageCommand("import-postgres"); err != nil {
			t.Fatal(err)
		}
	}
	store, err := openPostgres(connection.String(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	after := (&api{store, testAdmin, testWorker}).router()
	if result := string(call(t, after, "GET", "/api/payloads/"+id, testAdmin, "", 200)); result != body {
		t.Fatalf("payload bytes changed %q", result)
	}
	if got := parse[Run](t, call(t, after, "GET", "/api/runs/"+run.ID, testAdmin, "", 200)); got.ID != run.ID {
		t.Fatal("missing migrated execution")
	}
	projects := parse[[]projectView](t, call(t, after, "GET", "/api/projects", testAdmin, "", 200))
	if len(projects) != 1 || len(projects[0].Workflows) != 1 || projects[0].Workflows[0] != "work" {
		t.Fatalf("missing migrated project %+v", projects)
	}
	body = `{"stored":"in postgres"}`
	id = parse[Object](t, call(t, after, "POST", "/api/payloads", testAdmin, body, 201))["$payload"].(string)
	other, err := openPostgres(connection.String(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer other.close()
	if result := string(call(t, (&api{other, testAdmin, testWorker}).router(), "GET", "/api/payloads/"+id, testAdmin, "", 200)); result != body {
		t.Fatalf("second instance could not read payload %q", result)
	}
}
