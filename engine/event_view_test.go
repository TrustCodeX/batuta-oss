package main

import (
	"strings"
	"testing"
)

func TestSearchEventsAndTraceTriggeredWorkflows(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	call(t, h, "PUT", "/api/workflows/trace/1", testAdmin, `{"steps":[{"id":"wait","type":"HUMAN"}]}`, 201)
	call(t, h, "PUT", "/api/triggers/trace", testAdmin, `{"event":"pedido.recebido","workflow":"trace","enabled":true}`, 200)
	call(t, h, "POST", "/api/event", testAdmin,
		`{"name":"trace-handler","event":"pedido.recebido","active":true,"actions":[{"action":"start_workflow","start_workflow":{"name":"trace"}}]}`, 200)
	eventBody := `{"id":"source-id","name":"pedido.recebido","source":"webhook","originRunId":"fake","correlationId":"p42","payload":{"private":42}}`
	call(t, h, "POST", "/api/events", testAdmin, eventBody, 201)
	call(t, h, "POST", "/api/events", testAdmin, eventBody, 200)
	call(t, h, "POST", "/api/events", testAdmin, `{"name":"another","payload":{"private":43}}`, 201)
	result := call(t, h, "GET", "/api/events/search?name=pedido.recebido&source=api&correlationId=p42&limit=1", testAdmin, "", 200)
	search := parse[struct {
		Items []eventSummary `json:"items"`
		Total int            `json:"total"`
	}](t, result)
	if search.Total != 1 || len(search.Items) != 1 || search.Items[0].Source != "api" || search.Items[0].Origin != "" ||
		strings.Contains(string(result), "private") {
		t.Fatalf("unexpected event summaries: %s", string(result))
	}
	detail := parse[struct {
		Event   Event            `json:"event"`
		Runs    []summary        `json:"runs"`
		Actions []EventExecution `json:"actions"`
	}](t, call(t, h, "GET", "/api/events/source-id/detail", testAdmin, "", 200))
	if detail.Event.Payload["private"] != float64(42) || len(detail.Runs) != 2 || len(detail.Actions) != 1 ||
		detail.Actions[0].Status != "COMPLETED" {
		t.Fatalf("unexpected event detail: %+v", detail)
	}
	for _, run := range detail.Runs {
		loaded := parse[Run](t, call(t, h, "GET", "/api/runs/"+run.ID, testAdmin, "", 200))
		if loaded.TriggerEvent != "source-id" {
			t.Fatalf("execution did not record origin event: %+v", loaded)
		}
	}
	actions := parse[struct {
		Total int `json:"total"`
	}](t, call(t, h, "GET", "/api/events/executions/search?status=COMPLETED&eventId=source-id", testAdmin, "", 200))
	if actions.Total != 1 {
		t.Fatalf("expected one matching event action, found %d", actions.Total)
	}
	call(t, h, "GET", "/api/events/search?limit=201", testAdmin, "", 400)
	call(t, h, "GET", "/api/events/search?source=unknown", testAdmin, "", 400)
	call(t, h, "GET", "/api/events/missing/detail", testAdmin, "", 404)
	call(t, h, "GET", "/api/events/source-id/detail", testWorker, "", 401)
}
