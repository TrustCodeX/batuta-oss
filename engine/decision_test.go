package main

import (
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func decisionFixture(t *testing.T) string {
	t.Helper()
	body, err := os.ReadFile("../examples/eligibilidade-desconto.json")
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

func TestDecisionPreviewPublicationAndEvaluation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	store, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	const token = "decision-client-test-token"
	store.decisionClient, err = newScopedClientAccess(token, "desconto", "decisões", testAdmin, testWorker)
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	const inside = `{"total":120,"clienteAtivo":true}`
	const outside = `{"total":20,"clienteAtivo":true}`
	fixture := decisionFixture(t)
	base := "/api/decisions/desconto/"
	preview := fmt.Sprintf(`{"definition":%s,"input":%s}`, fixture, inside)
	call(t, h, "POST", "/api/decisions/preview", token, preview, 403)
	result := parse[decisionResult](t, call(t, h, "POST", "/api/decisions/preview", testAdmin, preview, 200))
	if !result.Decision || result.Reason != "VALOR_MINIMO_ATINGIDO" {
		t.Fatal(result)
	}
	call(t, h, "GET", base+"1", testAdmin, "", 404)
	call(t, h, "POST", base+"1/evaluate", token, inside, 404)
	call(t, h, "PUT", base+"1", token, fixture, 403)
	call(t, h, "PUT", base+"1", testAdmin, fixture, 201)
	call(t, h, "PUT", base+"1", testAdmin, fixture, 409)
	call(t, h, "PUT", base+"2", testAdmin, fixture, 201)
	call(t, h, "PUT", "/api/decisions/privada/1", testAdmin, fixture, 201)
	call(t, h, "GET", base+"1", token, "", 403)
	call(t, h, "POST", "/api/decisions/privada/1/evaluate", token, inside, 404)
	call(t, h, "POST", "/api/worker/poll/validacao", token, `{}`, 401)
	call(t, h, "POST", base+"1/evaluate", testWorker, inside, 401)
	call(t, h, "POST", base+"0/evaluate", token, inside, 400)
	call(t, h, "POST", base+"1/evaluate", token, `null`, 400)
	call(t, h, "POST", base+"1/evaluate", token, `{"total":"120","clienteAtivo":true}`, 422)
	call(t, h, "POST", base+"1/evaluate", token, `{"total":120}`, 422)

	resultWithVersion := parse[struct {
		decisionResult
		Name    string
		Version int
	}](t, call(t, h, "POST", base+"1/evaluate", token, outside, 200))
	if resultWithVersion.Decision || resultWithVersion.Reason != "ABAIXO_DO_MINIMO" ||
		resultWithVersion.Name != "desconto" || resultWithVersion.Version != 1 {
		t.Fatal(resultWithVersion)
	}

	reopened, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	h = (&api{reopened, testAdmin, testWorker}).router()
	call(t, h, "POST", base+"2/evaluate", testAdmin, inside, 200)
	list := parse[[]decisionVersion](t, call(t, h, "GET", "/api/decisions", testAdmin, "", 200))
	if len(list) != 3 || list[0].Version != 2 || list[0].PublishedAt.IsZero() {
		t.Fatal(list)
	}
	if len(reopened.state.Runs) != 0 || len(reopened.state.Audit) != 3 {
		t.Fatalf("evaluations wrote state: runs=%d, audits=%d", len(reopened.state.Runs), len(reopened.state.Audit))
	}
	for _, event := range reopened.state.Audit {
		if event.Action != "decision.publish" || event.RunID != "" {
			t.Fatal(event)
		}
	}
}

func TestDecisionRejectsInvalidConfigurationAndResult(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	const base = "/api/decisions/teste/1"
	call(t, h, "PUT", base, testAdmin, `{"rule":{} }`, 400)
	call(t, h, "PUT", base, testAdmin, `{"inputSchema":{"schema":true}}`, 400)
	call(t, h, "PUT", base, testAdmin, `{"inputSchema":{"schema":true},"rule":{"unknown":true}}`, 400)
	call(t, h, "PUT", base, testAdmin, `{"inputSchema":{"schema":{"$ref":"https://external.test/schema"}},"rule":true}`, 400)
	call(t, h, "POST", "/api/decisions/preview", testAdmin,
		`{"definition":{"inputSchema":{"schema":true},"rule":{"if":[true,{"decision":null,"reason":"INVALID"}]}},"input":{}}`, 422)
	call(t, h, "PUT", base, testAdmin, `{"inputSchema":{"schema":true},"rule":false}`, 201)
	call(t, h, "POST", base+"/evaluate", testAdmin, `{}`, 422)
	if _, err := newScopedClientAccess(testAdmin, "teste", "decisões", testAdmin); err == nil {
		t.Fatal("decision credential overlaps the admin token")
	}
}

func TestDecisionPinsRegisteredInputSchema(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	call(t, h, "POST", "/api/schema", testAdmin, `{"name":"pedido","version":1,"schema":{"type":"object","required":["total"]}}`, 201)
	const definition = `{"inputSchema":{"name":"pedido"},"rule":{"decision":true,"reason":"OK"}}`
	call(t, h, "PUT", "/api/decisions/desconto/1", testAdmin, definition, 201)
	call(t, h, "POST", "/api/schema", testAdmin, `{"name":"pedido","version":2,"schema":{"type":"object","required":["cliente"]}}`, 201)
	call(t, h, "PUT", "/api/decisions/desconto/2", testAdmin, definition, 201)
	call(t, h, "POST", "/api/decisions/desconto/1/evaluate", testAdmin, `{"total":100}`, 200)
	call(t, h, "POST", "/api/decisions/desconto/2/evaluate", testAdmin, `{"total":100}`, 422)
}

func TestDecisionReadAcrossPostgresReplicas(t *testing.T) {
	dsn := os.Getenv("BATUTA_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("BATUTA_TEST_DATABASE_URL not set")
	}
	target, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	database, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	schema := "batuta_decision_" + newID()
	if _, err := database.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	defer database.Exec("DROP SCHEMA " + schema + " CASCADE")
	options := target.Query()
	options.Set("search_path", schema)
	target.RawQuery = options.Encode()
	left, err := openPostgres(target.String(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer left.close()
	right, err := openPostgres(target.String(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer right.close()
	a, b := (&api{left, testAdmin, testWorker}).router(), (&api{right, testAdmin, testWorker}).router()
	const base = "/api/decisions/desconto/"
	call(t, b, "POST", base+"1/evaluate", testAdmin, `{}`, 404)
	call(t, a, "PUT", base+"1", testAdmin, decisionFixture(t), 201)
	call(t, b, "PUT", base+"1", testAdmin, decisionFixture(t), 409)
	call(t, b, "GET", base+"2", testAdmin, "", 404)
	call(t, a, "PUT", base+"2", testAdmin, decisionFixture(t), 201)

	definition := decisionFixture(t)
	statuses := make(chan int, 2)
	for _, handler := range []http.Handler{a, b} {
		go func() {
			request := httptest.NewRequest("PUT", base+"3", strings.NewReader(definition))
			request.Header.Set("Authorization", "Bearer "+testAdmin)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			statuses <- response.Code
		}()
	}
	counts := map[int]int{}
	for range 2 {
		counts[<-statuses]++
	}
	if counts[201] != 1 || counts[409] != 1 {
		t.Fatalf("simultaneous publish returned %v", counts)
	}

	// The evaluator works from the persisted decision and leaves scheduler state untouched.
	var before, after int64
	if err = left.pg.db.QueryRow("SELECT revision FROM batuta_revision WHERE id=1").Scan(&before); err != nil {
		t.Fatal(err)
	}
	call(t, b, "POST", base+"2/evaluate", testAdmin, `{"total":100,"clienteAtivo":true}`, 200)
	if err = left.pg.db.QueryRow("SELECT revision FROM batuta_revision WHERE id=1").Scan(&after); err != nil {
		t.Fatal(err)
	}
	if before != after {
		t.Fatalf("evaluation advanced the scheduler revision from %d to %d", before, after)
	}
}
