package main

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"
)

func TestConductorSwitchAndWorkflowVariables(t *testing.T) {
	store, _ := openStore("")
	h := (&api{store, testAdmin, testWorker}).router()
	body := `{"name":"switch","version":1,"variables":{"label":"initial"},"tasks":[
 {"taskReferenceName":"choice","type":"SWITCH","evaluatorType":"javascript","expression":"$.amount > 10 ? 'large' : 'small'","inputParameters":{"amount":"${workflow.input.amount}"},"decisionCases":{
  "large":[{"taskReferenceName":"setLarge","type":"SET_VARIABLE","inputParameters":{"label":"large"}}],
  "small":[{"taskReferenceName":"setSmall","type":"SET_VARIABLE","inputParameters":{"label":"small"}}]},
  "defaultCase":[{"taskReferenceName":"setDefault","type":"SET_VARIABLE","inputParameters":{"label":"default"}}]},
 {"taskReferenceName":"transform","type":"JSON_JQ_TRANSFORM","inputParameters":{"label":"${workflow.variables.label}","items":"${workflow.input.items}","queryExpression":"{label: .label, first: .items[0]}"}},
 {"taskReferenceName":"inline","type":"INLINE","inputParameters":{"item":"${workflow.input.items[1].id}","expression":"$.item + 1"}}
 ],"outputParameters":{"jq":"${transform.output.result}","inline":"${inline.output.result}","summary":"type: ${workflow.variables.label} | first: ${workflow.input.items[0].id}"}}`
	call(t, h, "POST", "/api/metadata/workflow", testAdmin, body, 201)
	run := parse[Run](t, call(t, h, "POST", "/api/workflows/switch/1/start", testAdmin, `{"input":{"amount":12,"items":[{"id":4},{"id":7}]}}`, 201))
	if run.Status != "COMPLETED" || last(&run, "setLarge").Status != "COMPLETED" || last(&run, "setSmall").Status != "SKIPPED" || last(&run, "setDefault").Status != "SKIPPED" {
		t.Fatalf("status=%s tasks=%+v", run.Status, run.Tasks)
	}
	if run.Output["inline"] != float64(8) || run.Output["summary"] != "type: large | first: 4" || run.Output["jq"].(Object)["label"] != "large" {
		t.Fatal(run.Output)
	}
}

func TestDurableLoopAndFanout(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	store, err := openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	body := `{"name":"branching","version":1,"tasks":[
 {"taskReferenceName":"cycle","type":"DO_WHILE","items":"${workflow.input.values}","loopCondition":"$.cycle.iteration < 2","loopOver":[
   {"taskReferenceName":"step","type":"INLINE","inputParameters":{"value":"${cycle.output.loopItem}","expression":"$.value * 2"}}
 ]},
 {"taskReferenceName":"fork","type":"FORK_JOIN_DYNAMIC","dynamicForkTasksParam":"branches","dynamicForkTasksInputParamName":"branchInputs",
 "inputParameters":{"branches":[{"name":"work","taskReferenceName":"worker1","type":"SIMPLE"},{"name":"work","taskReferenceName":"worker2","type":"SIMPLE"}],
   "branchInputs":{"worker1":{"value":"${cycle.output.1.step.result}"},"worker2":{"value":"${cycle.output.2.step.result}"}}}},
 {"taskReferenceName":"join","type":"JOIN","joinOn":[]}
 ],"outputParameters":{"first":"${join.output.worker1.value}","second":"${join.output.worker2.value}"}}`
	call(t, h, "POST", "/api/metadata/workflow", testAdmin, body, 201)
	run := parse[Run](t, call(t, h, "POST", "/api/workflows/branching/1/start", testAdmin, `{"input":{"values":[2,3,4]}}`, 201))
	if last(&run, "cycle").Iteration != 1 {
		t.Fatal(run)
	}
	store, err = openStore(path)
	if err != nil {
		t.Fatal(err)
	}
	h = (&api{store, testAdmin, testWorker}).router()
	for i := 0; i < 5; i++ {
		if err = store.update(func(s *State) error { s.tick(time.Now().UTC()); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		claim := parse[Claim](t, call(t, h, "POST", "/api/worker/poll/work", testWorker, `{"workerId":"worker"}`, 200))
		payload, _ := json.Marshal(Object{"lease": claim.Task.Lease, "output": claim.Task.Input})
		call(t, h, "POST", "/api/worker/tasks/"+claim.Task.ID+"/complete", testWorker, string(payload), 204)
	}
	if err = store.update(func(s *State) error { s.tick(time.Now().UTC()); return nil }); err != nil {
		t.Fatal(err)
	}
	run = parse[Run](t, call(t, h, "GET", "/api/runs/"+run.ID, testAdmin, "", 200))
	if run.Status != "COMPLETED" || run.Output["first"] != float64(4) || run.Output["second"] != float64(6) {
		t.Fatalf("%s %+v", run.Status, run.Output)
	}
	if loop := last(&run, "cycle"); loop.Iteration != 2 || len(loop.Children) != 2 {
		t.Fatalf("%+v", loop)
	}
}

func TestScriptTimeoutAndIsolation(t *testing.T) {
	if _, err := evaluateJS("while (true) {}", Object{}); err == nil {
		t.Fatal("infinite script was not interrupted")
	}
	data := Object{"id": 2}
	if val, err := evaluateJS("$.id = 9; $.id", data); err != nil || val != float64(9) || data["id"] != 2 {
		t.Fatalf("%v %v %v", val, err, data)
	}
}
