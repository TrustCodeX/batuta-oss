package main

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"trustcode.me/batuta/engine/rpc"
)

func TestExtensionApprovalLifecycle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	exerciseExtension(t, func() (*Store, error) { return openStore(path) })
}

func TestExtensionPostgres(t *testing.T) {
	dsn := os.Getenv("BATUTA_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("BATUTA_TEST_DATABASE_URL not set")
	}
	conn, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	schema := "extensions_" + newID()
	if _, err = db.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP SCHEMA " + schema + " CASCADE")
	q := conn.Query()
	q.Set("search_path", schema)
	conn.RawQuery = q.Encode()
	exerciseExtension(t, func() (*Store, error) { return openPostgres(conn.String(), "") })
}

func exerciseExtension(t *testing.T, open func() (*Store, error)) {
	var store *Store
	defer func() {
		if store != nil {
			store.close()
		}
	}()
	var h http.Handler
	restart := func() {
		var err error
		if store != nil {
			store.close()
		}
		store, err = open()
		if err != nil {
			t.Fatal(err)
		}
		h = (&api{store, testAdmin, testWorker}).router()
	}
	restart()
	create := func(name string) issuedWorkerCredential {
		return parse[issuedWorkerCredential](t, call(t, h, "POST", "/api/worker-credentials", testAdmin, `{"name":"`+name+`","grants":[{"queue":"notify"}]}`, 201))
	}
	c, other := create("first"), create("second")
	request := func(token string, body any, code int) []byte {
		t.Helper()
		raw, _ := json.Marshal(body)
		return call(t, h, "POST", "/api/worker/extension", token, string(raw), code)
	}
	register := `{"op":"register","manifest":{"name":"Community","id":"chat","version":"1.0.0","actions":[{"id":"ask","type":"HUMAN","label":"Ask","queue":"notify"},{"id":"send","type":"WORKER","label":"Send","queue":"notify"}]}}`
	post := func(token, body string, code int) {
		t.Helper()
		call(t, h, "POST", "/api/worker/extension", token, body, code)
	}
	post(testWorker, register, 403)
	post(c.Token, strings.ReplaceAll(register, "notify", "another"), 403)
	post(c.Token, register, 200)
	post(c.Token, register, 200)
	post(c.Token, strings.ReplaceAll(register, "1.0.0", "2.0.0"), 409)
	post(other.Token, register, 200)
	if viewerCanRead("GET /api/extensions") {
		t.Fatal("catalog visible to viewer")
	}
	wf := "/api/workflows/approval/1"
	def := `{"steps":[{"id":"approval","type":"HUMAN","timeoutSeconds":300,"extension":{"id":"chat","credential":"` + c.ID + `","action":"ask","version":"1.0.0","workspace":"T1","policy":"majority","approvers":["U1","U2","U3"]}}]}`
	call(t, h, "PUT", wf, testAdmin, strings.ReplaceAll(def, "U3", "U2"), 400)
	call(t, h, "PUT", wf, testAdmin, strings.ReplaceAll(def, "1.0.0", "2.0.0"), 400)
	call(t, h, "PUT", wf, testAdmin, def, 201)
	start := func() Run { return parse[Run](t, call(t, h, "POST", wf+"/start", testAdmin, "{}", 201)) }
	run := start()
	claim := func(token string) *rpc.ExtensionResponse {
		return parse[*rpc.ExtensionResponse](t, request(token, Object{"op": "claim"}, 200))
	}
	if claim(other.Token).Task != "" {
		t.Fatal("foreign delivery")
	}
	one, two, three := claim(c.Token), claim(c.Token), claim(c.Token)
	if one.Run != run.ID || one.Workflow != "approval" || one.Version != 1 || one.Step != "approval" || one.Attempt != 1 || one.Deadline == "" || one.Policy != "majority" || one.Participants != 3 {
		t.Fatal("missing approval context")
	}
	if one.Recipient != "U1" || two.Recipient != "U2" || three.Recipient != "U3" || claim(c.Token).Task != "" {
		t.Fatal("claim reservation")
	}
	call(t, h, "POST", "/api/tasks/"+one.Task+"/resolve", testAdmin, "{}", 403)
	vote := func(v *rpc.ExtensionResponse, decision string) Object {
		return Object{"op": "vote", "workspace": v.Workspace, "recipient": v.Recipient, "task": v.Task, "receipt": v.Receipt, "decision": decision}
	}
	for k, value := range map[string]string{"workspace": "T2", "recipient": "U9", "receipt": two.Receipt} {
		bad := vote(one, "approved")
		bad[k] = value
		request(c.Token, bad, 403)
	}
	request(other.Token, vote(one, "approved"), 403)
	request(c.Token, vote(one, "approved"), 200)
	request(c.Token, vote(one, "rejected"), 409)
	restart()
	request(c.Token, vote(two, "rejected"), 200)
	request(c.Token, vote(three, "approved"), 200)
	request(c.Token, vote(three, "approved"), 409)
	result := parse[Run](t, call(t, h, "GET", "/api/runs/"+run.ID, testAdmin, "", 200))
	task := last(&result, "approval")
	if result.Status != "COMPLETED" || task.Decision.Actor != "chat/T1/U3" || len(task.Approval.Votes) != 3 {
		t.Fatal("invalid decision after restart")
	}
	canceled := start()
	pending := claim(c.Token)
	call(t, h, "POST", "/api/runs/"+canceled.ID+"/cancel", testAdmin, "{}", 200)
	request(c.Token, vote(pending, "approved"), 409)
	start()
	late := claim(c.Token)
	if err := store.update(func(s *State) error {
		_, task, _ := s.findTask(late.Task)
		task.Deadline = newTime(time.Now().Add(-time.Minute))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	request(c.Token, vote(late, "approved"), 409)
	worker := "/api/workflows/notification/1"
	call(t, h, "PUT", worker, testAdmin, `{"steps":[{"id":"send","type":"WORKER","queue":"notify","extension":{"id":"chat","credential":"`+c.ID+`","action":"send","version":"1.0.0"}}]}`, 201)
	call(t, h, "POST", worker+"/start", testAdmin, "{}", 201)
	for _, token := range []string{testWorker, other.Token} {
		call(t, h, "POST", "/api/worker/poll/notify", token, `{"workerId":"agent"}`, 204)
	}
	call(t, h, "POST", "/api/worker/poll/notify", c.Token, `{"workerId":"agent"}`, 200)
	call(t, h, "POST", "/api/worker-credentials/"+c.ID+"/revoke", testAdmin, "", 204)
	post(c.Token, register, 401)
	if strings.Contains(string(call(t, h, "GET", "/api/extensions", testAdmin, "", 200)), c.ID) {
		t.Fatal("revoked extension listed")
	}
}

func TestApprovalThresholds(t *testing.T) {
	for _, row := range []struct{ policy, decision, want string }{
		{"all", "rejected", "FAILED"}, {"any", "approved", "COMPLETED"}, {"any", "rejected", "RUNNING"}, {"all", "approved", "RUNNING"}, {"majority", "rejected", "FAILED"},
	} {
		s := emptyState()
		now := time.Now()
		b := &extensionBinding{ID: "example", Workspace: "T", Policy: row.policy, Approvers: []string{"a", "b"}}
		step := Step{ID: "ask", Type: "HUMAN", Extension: b, Timeout: 60}
		run := s.start(Definition{Name: "vote", Version: 1, Steps: []Step{step}}, Object{}, "", "", "", now)
		s.advance(run, now)
		task := last(run, "ask")
		task.Approval.Deliveries = map[string]delivery{"a": {Digest: cookieDigest("receipt")}}
		if err := s.vote(run, task, step, &rpc.ExtensionRequest{Recipient: "a", Decision: row.decision, Receipt: "receipt"}, now, &rpc.ExtensionResponse{}); err != nil || run.Status != row.want {
			t.Errorf("%v got %s %v", row, run.Status, err)
		}
	}
}
