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
	// A single decision can span unrelated installations, even with overlapping local IDs.
	third := create("third")
	post(third.Token, strings.ReplaceAll(register, "chat", "future"), 200)
	mixed := "/api/workflows/mixed/1"
	a := extensionChannel{Credential: c.ID, ID: "chat", Action: "ask", Version: "1.0.0", Workspace: "T1", Approvers: []string{"same"}}
	b := extensionChannel{Credential: third.ID, ID: "future", Action: "ask", Version: "1.0.0", Workspace: "T1", Approvers: []string{"same", "user2"}}
	bind := &extensionBinding{Policy: "majority", Channels: []extensionChannel{a, b}}
	publish := func(want int) {
		body, _ := json.Marshal(Definition{Steps: []Step{{ID: "approve", Type: "HUMAN", Timeout: 300, Extension: bind}}})
		call(t, h, "PUT", mixed, testAdmin, string(body), want)
	}
	bind.Channels[1].Action = "send"
	publish(400)
	bind.Channels[1] = a
	bind.Channels[1].Credential = other.ID
	publish(400)
	bind.Channels[1] = b
	bind.Channels[1].Version = "9.0.0"
	publish(400)
	bind.Channels[1] = b
	bind.Channels[1].Approvers = make([]string, 50)
	for i := range bind.Channels[1].Approvers {
		bind.Channels[1].Approvers[i] = newID()
	}
	publish(400)
	bind.Channels[1] = b
	publish(201)
	for _, cred := range []issuedWorkerCredential{c, third} {
		call(t, h, "PUT", "/api/settings/CHANNEL", testAdmin, `{"workflow":"mixed","credential":"`+cred.ID+`","step":"approve","kind":"env","value":"`+cred.ID+`"}`, 200)
	}
	mixRun := parse[Run](t, call(t, h, "POST", mixed+"/start", testAdmin, "{}", 201))
	first, second := claim(c.Token), claim(third.Token)
	if first.Task == "" || first.Task != second.Task || first.Receipt == second.Receipt || first.Participants != 3 || second.Participants != 3 || first.Settings.Env["CHANNEL"] != c.ID || second.Settings.Env["CHANNEL"] != third.ID {
		t.Fatal("claims not isolated")
	}
	request(c.Token, vote(second, "approved"), 403)
	request(other.Token, vote(first, "approved"), 403)
	delivered := vote(first, "approved")
	delivered["op"] = "delivered"
	request(third.Token, delivered, 409)
	request(c.Token, delivered, 200)
	pendingResult := parse[*rpc.ExtensionResponse](t, request(c.Token, vote(first, "approved"), 200))
	if pendingResult.Outcome != "pending" {
		t.Fatal("premature approval")
	}
	restart()
	request(c.Token, vote(first, "approved"), 409)
	request(third.Token, vote(second, "approved"), 200)
	if claim(third.Token).Task != "" {
		t.Fatal("delivery after decision")
	}
	decided := parse[Run](t, call(t, h, "GET", "/api/runs/"+mixRun.ID, testAdmin, "", 200))
	votes := last(&decided, "approve").Approval.Votes
	if decided.Status != "COMPLETED" || votes["chat/T1/same"] != "approved" || votes["future/T1/same"] != "approved" {
		t.Fatal("missing votes after restart")
	}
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
		b := &extensionBinding{Policy: row.policy, extensionChannel: extensionChannel{ID: "example", Workspace: "T", Approvers: []string{"a", "b"}}}
		step := Step{ID: "ask", Type: "HUMAN", Extension: b, Timeout: 60}
		run := s.start(Definition{Name: "vote", Version: 1, Steps: []Step{step}}, Object{}, "", "", "", now)
		s.advance(run, now)
		task := last(run, "ask")
		task.Approval.Deliveries = map[string]delivery{"a": {Digest: cookieDigest("receipt")}}
		if err := s.vote(run, task, step, b.extensionChannel, &rpc.ExtensionRequest{Recipient: "a", Decision: row.decision, Receipt: "receipt"}, now, &rpc.ExtensionResponse{}); err != nil || run.Status != row.want {
			t.Errorf("%v got %s %v", row, run.Status, err)
		}
	}
}
