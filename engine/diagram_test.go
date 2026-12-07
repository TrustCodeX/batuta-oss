package main

import (
	"fmt"
	"strings"
	"testing"
)

func TestExternalWorkflowDiagramAndSkip(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	token := "scoped-workflow-client-diagram"
	store.workflowClient, err = newWorkflowClientAccess(token, "diagram-test")
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	def := "/api/workflows/diagram-test/1"
	call(t, h, "PUT", def, testAdmin, `{"steps":[
		{"id":"wait","type":"WAIT","optional":true,"seconds":3600,"input":{"label":"draw"}},
		{"id":"approve","type":"HUMAN"},
		{"id":"next","type":"SET","after":["wait"],"input":{"picked":"${wait.output.route}"}}
	]}`, 201)
	call(t, h, "PUT", "/api/workflows/other/1", testAdmin, `{"steps":[{"id":"wait","type":"WAIT","seconds":3600}]}`, 201)
	call(t, h, "GET", "/api/workflows/other/1/graph/mermaid", token, "", 404)
	call(t, h, "GET", def+"/graph/mermaid?direction=bad", token, "", 400)
	run := parse[Run](t, call(t, h, "POST", def+"/start", testAdmin, "{}", 201))
	path := "/api/runs/" + run.ID
	graph := parse[workflowDiagram](t, call(t, h, "GET", path+"/diagram", token, "", 200))
	if len(graph.Nodes) != 3 || graph.Nodes[0].Status != "WAITING" || len(graph.Edges) != 1 {
		t.Fatalf("unexpected graph: %+v", graph)
	}
	mermaid := string(call(t, h, "GET", path+"/graph/mermaid?direction=LR", token, "", 200))
	if !strings.Contains(mermaid, "flowchart LR") || !strings.Contains(mermaid, "WAITING") ||
		strings.Contains(mermaid, "draw") {
		t.Fatal("Mermaid must expose state and omit the step input")
	}
	wait := path + "/steps/wait"
	details := parse[struct {
		Task    Task
		CanSkip bool
	}](t, call(t, h, "GET", wait, token, "", 200))
	if details.Task.Input["label"] != "draw" || details.CanSkip {
		t.Fatal("details must expose input with skipping disabled")
	}
	body := fmt.Sprintf(`{"attemptId":%q,"reason":"timer liberado","taskOutput":{"route":"manual"}}`, details.Task.ID)
	call(t, h, "POST", wait+"/skip", token, body, 403)
	store.workflowClientStepSkip = true
	call(t, h, "GET", wait+"?attemptId="+last(&run, "approve").ID, token, "", 404)
	call(t, h, "POST", path+"/steps/approve/skip", token,
		fmt.Sprintf(`{"attemptId":%q,"reason":"ignorar"}`, last(&run, "approve").ID), 409)
	call(t, h, "POST", wait+"/skip", token, `{"attemptId":"stale","reason":"stale"}`, 409)
	call(t, h, "POST", wait+"/skip", token, body, 204)
	call(t, h, "POST", wait+"/skip", token, body, 409)
	saved := parse[Run](t, call(t, h, "GET", path, testAdmin, "", 200))
	if last(&saved, "wait").Status != "SKIPPED" || last(&saved, "wait").Input["label"] != "draw" ||
		last(&saved, "next").Output["picked"] != "manual" || last(&saved, "approve").Status != "WAITING" {
		t.Fatal("skip must preserve the input, release the successor and leave the gate pending")
	}
	audit := parse[struct{ Items []AuditEntry }](t, call(t, h, "GET", "/api/audit?action=task.skip", testAdmin, "", 200))
	if len(audit.Items) != 1 || audit.Items[0].Actor != workflowClientRole {
		t.Fatal("skip must record the scoped principal exactly once")
	}
}

func TestMermaidEscapesBranchesAndIncludesLoop(t *testing.T) {
	graph := buildDiagram([]Step{
		{ID: "choose", Type: "SWITCH", Selector: &Selector{Cases: []string{"case \"x\"|\nclick node"}}},
		{ID: "loop", Type: "DO_WHILE", After: []string{"choose"}, When: &Condition{Path: "tasks.choose.output.branch", Equals: 0},
			Loop: &LoopConfig{Body: []Step{{ID: "child", Type: "SET"}}}},
		{ID: "fallback", Type: "SET", AfterAny: []string{"choose"}, When: &Condition{Path: "choose.output.branch", Equals: -1}},
	}, nil, "")
	var out strings.Builder
	writeMermaidGraph(&out, graph)
	script := out.String()
	for _, want := range []string{"#34;x#34;#124; click node", "subgraph n1_loop", "n1_n0", `-.->|"Padrão"|`} {
		if !strings.Contains(script, want) {
			t.Fatalf("missing %q in %s", want, script)
		}
	}
}

func BenchmarkMermaidLarge(b *testing.B) {
	for _, size := range []int{1200, 2000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			steps := make([]Step, size)
			for i := range steps {
				steps[i] = Step{ID: fmt.Sprintf("etapa-%d", i), Type: "SET"}
				if i > 0 {
					steps[i].After = []string{steps[i-1].ID}
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				var out strings.Builder
				writeMermaidGraph(&out, buildDiagram(steps, nil, ""))
			}
		})
	}
}
