package main

import (
	"fmt"
	"testing"
)

func TestWorkflowClientScope(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	const token = "workflow-client-test-token"
	store.workflowClient, err = newWorkflowClientAccess(token, "watcher", testAdmin, testWorker)
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	for _, name := range []string{"watcher", "private"} {
		call(t, h, "PUT", "/api/workflows/"+name+"/1", testAdmin,
			`{"steps":[{"id":"wait","type":"WORKER","queue":"queue"}]}`, 201)
	}
	watcher := call(t, h, "POST", "/api/workflow/watcher", token, `{}`, 200)
	id := string(watcher)
	private := parse[Run](t, call(t, h, "POST", "/api/workflows/private/1/start", testAdmin, `{}`, 201)).ID
	call(t, h, "GET", "/api/metadata/workflow/watcher", token, "", 200)
	call(t, h, "GET", "/api/metadata/workflow/private", token, "", 404)
	call(t, h, "POST", "/api/workflow/private", token, `{}`, 404)
	call(t, h, "POST", "/api/workflow", token, `{"name":"watcher"}`, 403)
	call(t, h, "GET", "/api/workflow/"+id, token, "", 200)
	call(t, h, "GET", "/api/workflow/"+private, token, "", 404)
	call(t, h, "GET", "/api/workflow/"+private+"/tasks", token, "", 403)
	call(t, h, "POST", "/api/workflow/"+private+"/retry", token, "", 404)
	call(t, h, "POST", "/api/workflow/"+id+"/restart", token, "", 403)
	call(t, h, "DELETE", "/api/workflow/"+private, token, "", 404)
	call(t, h, "GET", "/api/runs", token, "", 403)
	call(t, h, "GET", "/api/schedules", token, "", 403)
	call(t, h, "POST", "/api/tasks", token, "{}", 403)
	call(t, h, "GET", "/api/tasks/poll/batch/queue?workerid=fixture", token, "", 401)
	results := parse[struct {
		Results []struct {
			ID string `json:"workflowId"`
		} `json:"results"`
	}](t, call(t, h, "GET", "/api/workflow/search", token, "", 200))
	if len(results.Results) != 1 || results.Results[0].ID != id {
		t.Fatalf("busca fora do escopo: %+v", results)
	}
	call(t, h, "DELETE", "/api/workflow/"+id, token, "", 200)
}

func TestScopedApprovalOnlyReleasesAllowedHumanGates(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	const approval = "approval-client-test-token"
	const workflow = "workflow-client-test-token"
	store.approvalClient, err = newWorkflowClientAccess(approval, "change", testAdmin, testWorker, workflow)
	if err != nil {
		t.Fatal(err)
	}
	store.workflowClient, err = newWorkflowClientAccess(workflow, "change", testAdmin, testWorker, approval)
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	for _, name := range []string{"change", "private"} {
		call(t, h, "PUT", "/api/workflows/"+name+"/1", testAdmin,
			`{"steps":[{"id":"gate","type":"HUMAN","retries":2},{"id":"apply","type":"WORKER","queue":"fixture","after":["gate"]}]}`, 201)
	}
	start := func(name string) (string, string) {
		run := parse[Run](t, call(t, h, "POST", "/api/workflows/"+name+"/1/start", testAdmin, `{}`, 201))
		return run.ID, run.Tasks["gate"][0].ID
	}
	decision := func(run, task, action, value, token string, want int) {
		call(t, h, "POST", "/api/tasks", token, fmt.Sprintf(
			`{"workflowInstanceId":%q,"taskId":%q,"status":%q,"outputData":{"decision":%q}}`, run, task, action, value), want)
	}
	first, gate := start("change")
	private, privateGate := start("private")
	call(t, h, "GET", "/api/workflow/"+first, approval, "", 403)
	call(t, h, "POST", "/api/workflow/change", approval, "{}", 403)
	decision(first, gate, "COMPLETED", "approved", workflow, 403)
	decision(first, gate, "COMPLETED", "approved", testWorker, 403)
	decision(private, privateGate, "COMPLETED", "approved", approval, 404)
	decision(first, privateGate, "COMPLETED", "approved", approval, 404)
	decision(first, gate, "IN_PROGRESS", "approved", approval, 400)
	decision(first, gate, "COMPLETED", "rejected", approval, 400)
	call(t, h, "POST", "/api/worker/poll/fixture", testWorker, `{"workerId":"worker"}`, 204)
	decision(first, gate, "COMPLETED", "approved", approval, 200)
	decision(first, gate, "COMPLETED", "approved", approval, 409)
	claim := parse[struct {
		RunID string
		Task  Task
	}](t, call(t, h, "POST", "/api/worker/poll/fixture", testWorker, `{"workerId":"worker"}`, 200))
	if claim.RunID != first {
		t.Fatalf("wrong execution released: %s", claim.RunID)
	}
	decision(first, claim.Task.ID, "COMPLETED", "approved", approval, 404)
	call(t, h, "POST", "/api/worker/tasks/"+claim.Task.ID+"/complete", testWorker,
		fmt.Sprintf(`{"lease":%q,"output":{"summary":"fixture changed once"}}`, claim.Task.Lease), 204)
	finished := parse[Run](t, call(t, h, "GET", "/api/runs/"+first, testAdmin, "", 200))
	if finished.Status != "COMPLETED" || len(finished.Tasks["apply"]) != 1 {
		t.Fatalf("approved execution did not complete exactly once: %+v", finished)
	}
	second, rejected := start("change")
	decision(second, rejected, "FAILED", "rejected", approval, 200)
	decision(second, rejected, "COMPLETED", "approved", approval, 409)
	failed := parse[Run](t, call(t, h, "GET", "/api/runs/"+second, testAdmin, "", 200))
	if failed.Status != "FAILED" || len(failed.Tasks["gate"]) != 1 || len(failed.Tasks["apply"]) != 0 {
		t.Fatalf("rejected gate released or retried: %+v", failed)
	}
	canceled, stoppedGate := start("change")
	call(t, h, "DELETE", "/api/workflow/"+canceled, workflow, "", 200)
	decision(canceled, stoppedGate, "COMPLETED", "approved", approval, 409)
	call(t, h, "POST", "/api/worker/poll/fixture", testWorker, `{"workerId":"worker"}`, 204)
}

func TestWorkflowClientRejectsWorkerCredentialPrefix(t *testing.T) {
	if _, err := newWorkflowClientAccess("btw_this-could-be-a-worker-credential", "change"); err == nil {
		t.Fatal("client credential accepted a worker token")
	}
}
