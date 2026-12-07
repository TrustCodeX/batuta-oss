package main

import (
	"testing"
	"time"
)

func TestConductorSchedulerWindowsAndHistory(t *testing.T) {
	store, _ := openStore("")
	h := (&api{store, testAdmin, testWorker}).router()
	call(t, h, "PUT", "/api/workflows/planned/1", testAdmin, `{"steps":[{"id":"ready","type":"SET","input":{"source":"${workflow.input._startedByScheduler}"}}]}`, 201)
	schedule := parse[compatibleSchedule](t, call(t, h, "POST", "/api/scheduler/schedules", testAdmin,
		`{"name":"jobs","cronSchedules":[{"cronExpression":"0 0 10 ? * 2","zoneId":"UTC"},{"cronExpression":"5 11 * * *","zoneId":"UTC"}],"startWorkflowRequest":{"name":"planned","version":1,"correlationId":"fixed"},"runCatchupScheduleInstances":true}`, 200))
	if schedule.NextRun == 0 || len(schedule.Rules) != 2 {
		t.Fatal(schedule)
	}
	if err := store.update(func(s *State) error {
		value := s.Schedules["jobs"]
		sunday := time.Date(2026, 12, 6, 13, 0, 0, 0, time.UTC)
		if err := value.updateNext(sunday); err != nil {
			return err
		}
		if next := *value.Next; next.Weekday() != time.Monday || next.Hour() != 10 {
			t.Fatalf("unexpected Monday schedule: %v", next)
		}
		s.Schedules["jobs"] = value
		s.tick(*value.Next)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	data := parse[Object](t, call(t, h, "GET", "/api/scheduler/search/executions?query=scheduleName%3Djobs", testAdmin, "", 200))
	if data["totalHits"] != float64(1) {
		t.Fatal(data)
	}
	details := data["results"].([]any)[0].(Object)
	run := parse[Run](t, call(t, h, "GET", "/api/runs/"+details["workflowId"].(string), testAdmin, "", 200))
	if run.Correlation != "fixed" || run.Input["_startedByScheduler"] != true {
		t.Fatal(run.Input)
	}
	call(t, h, "PUT", "/api/scheduler/schedules/jobs/pause?reason=operator", testAdmin, "", 200)
	paused := parse[compatibleSchedule](t, call(t, h, "GET", "/api/scheduler/schedules/jobs", testAdmin, "", 200))
	if !paused.Paused || paused.Reason != "operator" || paused.NextRun != 0 {
		t.Fatal(paused)
	}
	call(t, h, "PUT", "/api/scheduler/bulk/resume", testAdmin, `["jobs","missing"]`, 200)
}

func TestConductorEventCompletesYieldAndStoresAction(t *testing.T) {
	store, _ := openStore("")
	h := (&api{store, testAdmin, testWorker}).router()
	call(t, h, "POST", "/api/metadata/workflow", testAdmin, `{"name":"await","version":1,"tasks":[{"type":"YIELD","taskReferenceName":"confirm"}],"outputParameters":{"done":"${confirm.output.accepted}"}}`, 201)
	id := string(call(t, h, "POST", "/api/workflow/await", testAdmin, `{}`, 200))
	call(t, h, "POST", "/api/event", testAdmin, `{"name":"confirm","event":"conductor:result","active":true,"condition":"$.ready === true","actions":[{"action":"complete_task","complete_task":{"workflowId":"${execution.id}","taskRefName":"confirm","output":{"accepted":"${ready}"}}}]}`, 200)
	call(t, h, "POST", "/api/events", testAdmin, `{"name":"result","payload":{"ready":true,"execution":{"id":"`+id+`"}}}`, 201)
	run := parse[Run](t, call(t, h, "GET", "/api/runs/"+id, testAdmin, "", 200))
	if run.Status != "COMPLETED" || run.Output["done"] != true {
		t.Fatal(run)
	}
	history := parse[[]EventExecution](t, call(t, h, "GET", "/api/events/executions?handler=confirm", testAdmin, "", 200))
	if len(history) != 1 || history[0].RunID != id || history[0].Status != "COMPLETED" {
		t.Fatal(history)
	}
}
