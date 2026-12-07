package main

import (
	"testing"
	"time"
)

func TestHumanInboxShowsOnlyActionableDecisions(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	path := "/api/workflows/decisions/1"
	call(t, h, "PUT", path, testAdmin, `{"steps":[{"id":"approve","type":"HUMAN","after":["initial"]},{"id":"initial","type":"SET"}]}`, 201)
	late := parse[Run](t, call(t, h, "POST", path+"/start", testAdmin, `{"priority":90}`, 201))
	soon := parse[Run](t, call(t, h, "POST", path+"/start", testAdmin, `{}`, 201))
	paused := parse[Run](t, call(t, h, "POST", path+"/start", testAdmin, `{}`, 201))
	call(t, h, "POST", "/api/runs/"+paused.ID+"/pause", testAdmin, "", 200)
	expired := parse[Run](t, call(t, h, "POST", path+"/start", testAdmin, `{}`, 201))
	if err := store.update(func(s *State) error {
		now := time.Now().UTC()
		last(s.Runs[soon.ID], "approve").Deadline = newTime(now.Add(5 * time.Minute))
		last(s.Runs[expired.ID], "approve").Deadline = newTime(now.Add(-time.Minute))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	query := "/api/human-tasks?workflow=decisions&type=HUMAN"
	read := func() []pendingDecision {
		result := parse[struct {
			Items []pendingDecision `json:"items"`
			Total int               `json:"total"`
		}](t, call(t, h, "GET", query, testAdmin, "", 200))
		if len(result.Items) != result.Total {
			t.Fatal("unexpected pagination")
		}
		return result.Items
	}
	pending := read()
	if len(pending) != 2 || pending[0].RunID != soon.ID || pending[1].RunID != late.ID {
		t.Fatalf("unexpected decisions or urgency order: %+v", pending)
	}
	call(t, h, "GET", "/api/human-tasks?type=WORKER", testAdmin, "", 400)
	call(t, h, "GET", "/api/human-tasks", testWorker, "", 401)
	call(t, h, "POST", "/api/tasks/"+pending[0].TaskID+"/resolve", testAdmin, `{"output":{"approved":true}}`, 200)
	pending = read()
	if len(pending) != 1 || pending[0].RunID != late.ID {
		t.Fatalf("resolved decision still in inbox: %+v", pending)
	}
}
