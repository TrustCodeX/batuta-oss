package main

import (
	"net/http"
	"path/filepath"
	"testing"
)

const testStepPath = "/api/workflows/test-step"

func TestSingleDraftStep(t *testing.T) {
	store, err := openStore(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	test := func(body string) Object {
		return parse[Object](t, call(t, h, "POST", testStepPath, testAdmin, body, 200))
	}
	step := test(`{"input":{"factor":2},"sources":[{"id":"prev","type":"SET","status":"COMPLETED","output":{"items":[{"value":21}]}},{"id":"save","type":"SET_VARIABLE","status":"COMPLETED","output":{"flag":false}}],"step":{"id":"calc","type":"INLINE","after":["prev","save"],"input":{"value":"${prev.output.items[0].value}","factor":"${workflow.input.factor}","flag":"${workflow.variables.flag}","expression":"$.value * $.factor"}}}`)
	if step["status"] != "COMPLETED" || step["input"].(Object)["flag"] != false || step["output"].(Object)["result"] != float64(42) {
		t.Fatalf("resolved input and output: %v", step)
	}
	literal := test(`{"input":{"a":"${workflow.id}"},"step":{"id":"copy","type":"SET","input":{"text":"${workflow.input.a}"}}}`)
	if literal["output"].(Object)["text"] != "${workflow.id}" {
		t.Fatal("sample was evaluated twice")
	}
	missing := test(`{"step":{"id":"copy","type":"SET","input":{"n":"${prev.output.unknown}"}}}`)
	if missing["status"] != "FAILED" {
		t.Fatal("unavailable output accepted")
	}
	skipped := test(`{"step":{"id":"x","type":"SET","when":{"path":"workflow.input.enabled","equals":true}}}`)
	if skipped["status"] != "SKIPPED" {
		t.Fatal(skipped)
	}
	join := test(`{"sources":[{"id":"a","type":"AGENT","status":"COMPLETED","output":{"decision":"approved"}},{"id":"h","type":"HUMAN","status":"COMPLETED","outcome":"approved","output":{"verified":true}}],"step":{"id":"j","type":"DECISION_JOIN","after":["a","h"],"decisionJoin":{"agent":"a","human":"h","policy":"require_agreement"}}}`)
	if join["status"] != "COMPLETED" || join["output"].(Object)["outcome"] != "approved" {
		t.Fatal(join)
	}
	wait := test(`{"step":{"id":"timer","type":"WAIT","seconds":60}}`)
	if wait["status"] != "COMPLETED" {
		t.Fatal(wait)
	}
	badInput := test(`{"step":{"id":"typed","type":"SET","inputSchema":{"schema":{"type":"object","required":["name"]}}}}`)
	if badInput["status"] != "FAILED" {
		t.Fatal(badInput)
	}
	example := test(`{"step":{"id":"fetch","type":"HTTP"},"example":{"items":[0]}}`)
	if example["example"] != true || example["status"] != "COMPLETED" {
		t.Fatal(example)
	}
	if test(`{"step":{"id":"notify","type":"PUBLISH_EVENT","event":"out"}}`)["status"] != "CONFIRM" {
		t.Fatal("event sent without confirmation")
	}
	if test(`{"step":{"id":"one","type":"WORKER","queue":"test"}}`)["status"] != "CONFIRM" {
		t.Fatal("queued without confirmation")
	}
	call(t, h, "POST", testStepPath, testAdmin, `{"dispatch":true,"step":{"id":"one","type":"WORKER","queue":"test"}}`, 400)
	call(t, h, "POST", testStepPath, testAdmin, `{"step":{"type":"SET","id":"one","after":["one"]}}`, 400)
	call(t, h, "POST", testStepPath, testAdmin, `{"step":{"type":"SET","id":"one"},"sources":[{"type":"SET","id":"one","status":"COMPLETED"}]}`, 400)
	call(t, h, "POST", testStepPath, testWorker, `{"step":{"id":"x","type":"SET"}}`, 401)
	if len(store.state.Runs) != 0 || len(store.state.Definitions) != 0 || len(store.state.Audit) != 0 {
		t.Fatal("draft mutated the store")
	}
}

func TestDispatchSingleStep(t *testing.T) {
	store, err := openStore(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	checkSingleDispatch(t, store, store)
}

func TestPostgresDispatchSingleStep(t *testing.T) {
	_, dsn := notificationDB(t)
	open := func() *Store {
		store, err := openPostgres(dsn, "")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { store.close() })
		return store
	}
	checkSingleDispatch(t, open(), open())
}

func checkSingleDispatch(t *testing.T, store, peer *Store) {
	t.Helper()
	h := (&api{store, testAdmin, testWorker}).router()
	other := (&api{peer, testAdmin, testWorker}).router()
	const body = `{"name":"sales","dispatch":true,"step":{"type":"WORKER","queue":"test","id":"send","retries":3,"after":["fetch"],"input":{"amount":"${fetch.output.total}"}},"sources":[{"type":"HTTP","id":"fetch","status":"COMPLETED","output":{"total":0}}]}`
	var id string
	for _, replica := range []http.Handler{h, other} {
		resp := replayCall(replica, testStepPath, "single", body)
		if resp.Code != 200 {
			t.Fatalf("%d %s", resp.Code, resp.Body)
		}
		result := parse[struct {
			RunID string
			Input Object
		}](t, resp.Body.Bytes())
		if result.Input["amount"] != float64(0) {
			t.Fatal("wrong dispatched input")
		}
		if result.RunID == "" || id != "" && result.RunID != id {
			t.Fatal("dispatched twice")
		}
		id = result.RunID
	}
	run := parse[Run](t, call(t, other, "GET", "/api/runs/"+id, testAdmin, "", 200))
	task := last(&run, "send")
	if !run.Implicit || len(run.Tasks) != 1 || task == nil || task.Input["amount"] != float64(0) || task.Status != "QUEUED" || len(run.Definition.Steps) != 1 || run.Definition.Steps[0].Retries != 0 || len(run.Definition.Steps[0].After) != 0 {
		t.Fatal("unrelated steps or bad input", run)
	}
	if replayCall(h, testStepPath, "single", `{"step":{"id":"send","type":"WORKER","queue":"other"},"dispatch":true}`).Code != 409 {
		t.Fatal("reused key with different arguments")
	}
}
