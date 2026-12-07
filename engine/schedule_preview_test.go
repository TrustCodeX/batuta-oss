package main

import (
	"net/http"
	"testing"
	"time"
)

func TestSchedulePreviewRespectsTimezoneWindowAndNoWrites(t *testing.T) {
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	h := (&api{store, testAdmin, testWorker}).router()
	path := "/api/schedules/preview"
	body := `{"cron":"0 9 * * *","timezone":"America/New_York","from":"2026-03-07T01:00:00Z","endAt":"2026-03-08T13:00:00Z","limit":5}`
	result := parse[struct {
		Timezone    string      `json:"timezone"`
		Occurrences []time.Time `json:"occurrences"`
	}](t, call(t, h, "POST", path, testAdmin, body, http.StatusOK))
	if result.Timezone != "America/New_York" || len(result.Occurrences) != 2 ||
		result.Occurrences[0].Format(time.RFC3339) != "2026-03-07T14:00:00Z" ||
		result.Occurrences[1].Format(time.RFC3339) != "2026-03-08T13:00:00Z" {
		t.Fatalf("preview does not respect DST or the inclusive end bound: %+v", result)
	}
	call(t, h, "POST", path, testWorker, body, 401)
	call(t, h, "POST", path, testAdmin, `{"cron":"0 9 * * *","timezone":"Local"}`, 400)
	call(t, h, "POST", path, testAdmin, `{"cron":"0 9 * * *","limit":0}`, 400)
	call(t, h, "POST", path, testAdmin, `{"cron":"0 9 * * *","startAt":"2026-03-09T00:00:00Z","endAt":"2026-03-08T00:00:00Z"}`, 400)

	quartz := `{"cronSchedules":[{"cronExpression":"0 0 9 ? * 2","zoneId":"UTC"},{"cronExpression":"0 9 * * MON","zoneId":"UTC"}],"compatible":true,"timezone":"UTC","from":"2026-12-06T00:00:00Z","limit":2}`
	result = parse[struct {
		Timezone    string      `json:"timezone"`
		Occurrences []time.Time `json:"occurrences"`
	}](t, call(t, h, "POST", path, testAdmin, quartz, 200))
	if len(result.Occurrences) != 2 || result.Occurrences[0].Format(time.RFC3339) != "2026-12-07T09:00:00Z" ||
		result.Occurrences[1].Format(time.RFC3339) != "2026-12-14T09:00:00Z" {
		t.Fatalf("preview must combine duplicate rules and honor Quartz weekdays: %+v", result)
	}
	if schedules := parse[[]Schedule](t, call(t, h, "GET", "/api/schedules", testAdmin, "", 200)); len(schedules) != 0 {
		t.Fatal("preview saved a schedule")
	}
	call(t, h, "GET", "/api/schedules/example", testAdmin, "", 404)
	call(t, h, "PUT", "/api/workflows/schedule-preview/1", testAdmin, `{"steps":[{"id":"one","type":"SET"}]}`, 201)
	call(t, h, "PUT", "/api/schedules/example", testAdmin, `{"workflow":"schedule-preview","cron":"0 9 * * *","enabled":true}`, 200)
	saved := parse[Schedule](t, call(t, h, "GET", "/api/schedules/example", testAdmin, "", 200))
	if saved.Name != "example" || saved.Next == nil {
		t.Fatalf("schedule lookup did not return the stored schedule: %+v", saved)
	}
}
