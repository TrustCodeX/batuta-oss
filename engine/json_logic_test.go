package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestJSONLogicWorkflow(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	definition := `{"name":"check-order","version":1,"steps":[
	  {"id":"eligible","type":"JSON_LOGIC","input":{
	    "rule":{"and":[{">=":[{"var":"total"},100]},{"===":[{"var":"customer.active"},true]}]},
	    "data":"${workflow.input}"
	  }},
	  {"id":"ship","type":"SET","after":["eligible"],"when":{"path":"eligible.output.result","equals":true},
	   "input":{"accepted":true}}
	],"output":{"eligible":"${eligible.output.result}"}}`
	call(t, h, "POST", "/api/workflows/validate", testAdmin, definition, 200)
	call(t, h, "PUT", "/api/workflows/check-order/1", testAdmin, definition, 201)
	for _, test := range []struct {
		input string
		want  bool
		ship  string
	}{
		{`{"total":120,"customer":{"active":true}}`, true, "COMPLETED"},
		{`{"total":90,"customer":{"active":true}}`, false, "SKIPPED"},
	} {
		run := parse[Run](t, call(t, h, "POST", "/api/workflows/check-order/1/start", testAdmin,
			`{"input":`+test.input+`}`, 201))
		if run.Status != "COMPLETED" || run.Output["eligible"] != test.want || last(&run, "ship").Status != test.ship {
			t.Fatalf("status=%s output=%+v ship=%s", run.Status, run.Output, last(&run, "ship").Status)
		}
	}
}

func TestJSONLogicCollectionsAndUnboundedRules(t *testing.T) {
	rule := Object{"map": []any{Object{"var": "numbers"}, Object{"*": []any{Object{"var": ""}, 2}}}}
	result, err := transformJSONLogic(Object{"rule": rule, "data": Object{"numbers": []any{2, 3}}})
	if err != nil {
		t.Fatal(err)
	}
	values, ok := result["result"].([]any)
	if !ok || len(values) != 2 || values[0] != float64(4) || values[1] != float64(6) {
		t.Fatalf("unexpected result: %+v", result)
	}
	for name, input := range map[string]Object{
		"missing rule":      {},
		"unknown operator":  {"rule": Object{"missing_operator": []any{1}}},
		"log":               {"rule": Object{"log": "private"}},
		"nested collection": {"rule": Object{"map": []any{[]any{1}, rule}}},
		"oversize context":  {"rule": rule, "data": strings.Repeat("a", dataLimit+1)},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := transformJSONLogic(input); err == nil {
				t.Fatal("expected a validation or evaluation error")
			}
		})
	}
}

func jsonLogicReviewItems(count int) []any {
	items := make([]any, count)
	for i := range items {
		items[i] = Object{"value": 30, "state": "ready"}
	}
	items[count-1] = Object{"value": 120, "state": "review"}
	return items
}

func TestJSONLogicRoutesAListReturnedByAWorker(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	definition := `{"steps":[
	  {"id":"fetch","type":"WORKER","queue":"orders"},
	  {"id":"decision","type":"JSON_LOGIC","after":["fetch"],"input":{
	    "rule":{"some":[{"var":""},{"and":[{">=":[{"var":"value"},100]},{"===":[{"var":"state"},"review"]}]}]},
	    "data":"${fetch.output.items}"
	  }},
	  {"id":"review","type":"SET","after":["decision"],"when":{"path":"decision.output.result","equals":true}},
	  {"id":"continue","type":"SET","after":["decision"],"when":{"path":"decision.output.result","equals":false}}
	]}`
	call(t, h, "PUT", "/api/workflows/list-decision/1", testAdmin, definition, 201)
	run := parse[Run](t, call(t, h, "POST", "/api/workflows/list-decision/1/start", testAdmin, "{}", 201))
	claim := parse[Claim](t, call(t, h, "POST", "/api/worker/poll/orders", testWorker, `{"workerId":"orders"}`, 200))
	payload, err := json.Marshal(Object{"lease": claim.Task.Lease, "output": Object{"items": jsonLogicReviewItems(1000)}})
	if err != nil {
		t.Fatal(err)
	}
	call(t, h, "POST", "/api/worker/tasks/"+claim.Task.ID+"/complete", testWorker, string(payload), 204)
	run = parse[Run](t, call(t, h, "GET", "/api/runs/"+run.ID, testAdmin, "", 200))
	if run.Status != "COMPLETED" || last(&run, "decision").Output["result"] != true ||
		last(&run, "review").Status != "COMPLETED" || last(&run, "continue").Status != "SKIPPED" {
		t.Fatalf("run did not take the review branch: status=%s reason=%s", run.Status, run.Reason)
	}
}

func BenchmarkJSONLogicDecision(b *testing.B) {
	input := Object{
		"rule": Object{"and": []any{
			Object{">=": []any{Object{"var": "total"}, 100}},
			Object{"===": []any{Object{"var": "active"}, true}},
		}},
		"data": Object{"total": 120, "active": true},
	}
	for b.Loop() {
		out, err := transformJSONLogic(input)
		if err != nil || out["result"] != true {
			b.Fatalf("result=%v error=%v", out, err)
		}
	}
}

func BenchmarkJSONLogicWorkerList(b *testing.B) {
	input := Object{
		"rule": Object{"some": []any{
			Object{"var": ""},
			Object{"and": []any{
				Object{">=": []any{Object{"var": "value"}, 100}},
				Object{"===": []any{Object{"var": "state"}, "review"}},
			}},
		}},
		"data": jsonLogicReviewItems(1000),
	}
	for b.Loop() {
		out, err := transformJSONLogic(input)
		if err != nil || out["result"] != true {
			b.Fatalf("result=%v error=%v", out, err)
		}
	}
}
