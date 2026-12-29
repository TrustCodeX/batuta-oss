package main

import (
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

type CronRule struct {
	Expression string `json:"cronExpression"`
	Zone       string `json:"zoneId,omitempty"`
}

type compatibleSchedule struct {
	Name        string                 `json:"name"`
	Cron        string                 `json:"cronExpression,omitempty"`
	Zone        string                 `json:"zoneId,omitempty"`
	Rules       []CronRule             `json:"cronSchedules,omitempty"`
	Start       compatibleStartRequest `json:"startWorkflowRequest"`
	CatchUp     bool                   `json:"runCatchupScheduleInstances,omitempty"`
	Paused      bool                   `json:"paused,omitempty"`
	Reason      string                 `json:"pausedReason,omitempty"`
	StartTime   int64                  `json:"scheduleStartTime,omitempty"`
	EndTime     int64                  `json:"scheduleEndTime,omitempty"`
	Description string                 `json:"description,omitempty"`
	Created     int64                  `json:"createTime,omitempty"`
	Updated     int64                  `json:"updatedTime,omitempty"`
	NextRun     int64                  `json:"nextRunTime,omitempty"`
}

type ScheduleExecution struct {
	ID        string    `json:"executionId"`
	Schedule  string    `json:"scheduleName"`
	Workflow  string    `json:"workflowName"`
	Run       string    `json:"workflowId,omitempty"`
	Scheduled time.Time `json:"scheduledAt"`
	Executed  time.Time `json:"executedAt"`
	Status    string    `json:"state"`
	Error     string    `json:"reason,omitempty"`
}

func millis(value *time.Time) int64 {
	if value == nil {
		return 0
	}
	return value.UnixMilli()
}

func timeFromMillis(value int64) *time.Time {
	if value == 0 {
		return nil
	}
	return newTime(time.UnixMilli(value).UTC())
}

func (s Schedule) compatibleView() compatibleSchedule {
	return compatibleSchedule{
		Name: s.Name, Cron: s.Cron, Zone: s.Timezone, Rules: s.CronRules, Description: s.Description,
		CatchUp: s.CatchUp, Paused: !s.Enabled, Reason: s.PausedReason, StartTime: millis(s.StartAt),
		EndTime: millis(s.EndAt), Created: millis(s.Created), Updated: millis(s.Updated), NextRun: millis(s.Next),
		Start: compatibleStartRequest{Name: s.Workflow, Version: s.Version, startRequest: startRequest{
			Input: s.Input, Correlation: s.Correlation, Domains: s.Domains, Priority: s.Priority,
		}},
	}
}

func (a *api) compatibleSchedules(w http.ResponseWriter, r *http.Request) error {
	if r.Method == http.MethodGet {
		return a.show(w, func(s *State) any {
			if name := r.PathValue("name"); name != "" {
				schedule, ok := s.Schedules[name]
				if !ok {
					return nil
				}
				return schedule.compatibleView()
			}
			query := r.URL.Query()
			nameFilter := query.Get("scheduleName")
			workflowFilter := query.Get("workflowName")
			pausedFilter := query.Get("paused")
			items := []compatibleSchedule{}
			for _, value := range s.Schedules {
				if (nameFilter != "" && nameFilter != value.Name) || (workflowFilter != "" && workflowFilter != value.Workflow) ||
					(pausedFilter != "" && pausedFilter != strconv.FormatBool(!value.Enabled)) ||
					!containsAny(strings.ToLower(query.Get("freeText")), value.Name, value.Workflow, value.Description) {
					continue
				}
				items = append(items, value.compatibleView())
			}
			sort.Slice(items, func(i, j int) bool { return items[i].Name < items[j].Name })
			if strings.HasSuffix(r.URL.Path, "/search") {
				start, _ := strconv.Atoi(query.Get("start"))
				size, _ := strconv.Atoi(query.Get("size"))
				if size < 1 || size > 200 {
					size = 100
				}
				start = max(0, min(len(items), start))
				return Object{"totalHits": len(items), "results": items[start:min(len(items), start+size)]}
			}
			return items
		})
	}
	var payload compatibleSchedule
	if err := decode(w, r, &payload); err != nil {
		return err
	}
	if payload.Start.Workflow != nil || payload.Start.ExternalInput != "" || payload.Start.IdempotencyKey != "" {
		return problem(400, "use um workflow registrado, sem payload externo ou chave fixa de idempotência")
	}
	if err := payload.Start.startRequest.validate(); err != nil {
		return err
	}
	if payload.Zone == "" {
		payload.Zone = "UTC"
	}
	for i := range payload.Rules {
		if payload.Rules[i].Zone == "" {
			payload.Rules[i].Zone = "UTC"
		}
	}
	s := Schedule{Name: payload.Name, Cron: payload.Cron, Timezone: payload.Zone, CronRules: payload.Rules,
		Workflow: payload.Start.Name, Version: payload.Start.Version, Input: payload.Start.Input, Enabled: !payload.Paused,
		CatchUp: payload.CatchUp, StartAt: timeFromMillis(payload.StartTime), EndAt: timeFromMillis(payload.EndTime),
		Description: payload.Description, Correlation: payload.Start.Correlation, Domains: payload.Start.Domains,
		Priority: payload.Start.Priority, PausedReason: payload.Reason, Compatible: true,
	}
	if err := a.saveSchedule(authenticatedPrincipal(r), &s); err != nil {
		return err
	}
	respond(w, 200, s.compatibleView())
	return nil
}

func (a *api) compatibleSchedulesSearch(w http.ResponseWriter, r *http.Request) error {
	return a.compatibleSchedules(w, r)
}

func (a *api) compatibleDeleteSchedule(w http.ResponseWriter, r *http.Request) error {
	if err := a.store.updateActive(func(s *State) error { delete(s.Schedules, r.PathValue("name")); return nil }); err != nil {
		return err
	}
	respond(w, 200, nil)
	return nil
}

func toggleSchedule(s *State, name string, enable bool, reason string, now time.Time) error {
	schedule, ok := s.Schedules[name]
	if !ok {
		return problem(404, "agendamento não encontrado")
	}
	schedule.Enabled = enable
	schedule.Updated = newTime(now)
	if enable {
		schedule.PausedReason = ""
	} else {
		schedule.PausedReason = reason
	}
	if err := schedule.updateNext(now); err != nil {
		return problem(400, err.Error())
	}
	s.Schedules[name] = schedule
	return nil
}

func (a *api) compatibleToggleSchedule(w http.ResponseWriter, r *http.Request) error {
	action := r.PathValue("action")
	if action != "resume" && action != "pause" {
		return problem(404, "ação de agendamento desconhecida")
	}
	if err := a.store.updateActive(func(s *State) error {
		return toggleSchedule(s, r.PathValue("name"), action == "resume", r.URL.Query().Get("reason"), time.Now().UTC())
	}); err != nil {
		return err
	}
	respond(w, 200, nil)
	return nil
}

func (a *api) compatibleBulkSchedules(w http.ResponseWriter, r *http.Request) error {
	action := r.PathValue("action")
	if action != "resume" && action != "pause" {
		return problem(404, "ação de agendamento desconhecida")
	}
	var names []string
	if err := decode(w, r, &names); err != nil {
		return err
	}
	if len(names) == 0 || len(names) > 100 {
		return problem(400, "envie entre 1 e 100 agendamentos")
	}
	successful := []string{}
	failed := map[string]string{}
	if err := a.store.updateActive(func(s *State) error {
		now := time.Now().UTC()
		involved := map[string]bool{}
		for _, name := range names {
			if involved[name] {
				continue
			}
			involved[name] = true
			if err := toggleSchedule(s, name, action == "resume", "", now); err != nil {
				failed[name] = err.Error()
			} else {
				successful = append(successful, name)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	respond(w, 200, Object{"bulkSuccessfulResults": successful, "bulkErrorResults": failed})
	return nil
}

func (a *api) previewSchedule(w http.ResponseWriter, r *http.Request) error {
	query := r.URL.Query()
	begin, _ := strconv.ParseInt(query.Get("scheduleStartTime"), 10, 64)
	end, _ := strconv.ParseInt(query.Get("scheduleEndTime"), 10, 64)
	limit, _ := strconv.Atoi(query.Get("limit"))
	if limit < 1 || limit > 5 {
		limit = 5
	}
	when := query.Get("zoneId")
	if when == "" {
		when = "UTC"
	}
	schedule := Schedule{Cron: query.Get("cronExpression"), Timezone: when, Enabled: true, Compatible: true,
		StartAt: timeFromMillis(begin), EndAt: timeFromMillis(end)}
	occurrences, err := schedule.upcoming(time.Now().UTC(), limit)
	if err != nil {
		return problem(400, err.Error())
	}
	times := make([]int64, 0, len(occurrences))
	for _, at := range occurrences {
		times = append(times, at.UnixMilli())
	}
	respond(w, 200, times)
	return nil
}

var scheduledSearchFields = map[string]string{"schedulename": "scheduleName", "workflowname": "workflowName",
	"workflowid": "workflowId", "state": "state", "executionid": "executionId", "scheduledtime": "scheduledTime", "executiontime": "executionTime"}

func (a *api) scheduleExecutions(w http.ResponseWriter, r *http.Request) error {
	matches, err := parseFilter(r.URL.Query().Get("query"), scheduledSearchFields)
	if err != nil {
		return problem(400, err.Error())
	}
	thin := strings.ToLower(r.URL.Query().Get("freeText"))
	return a.showActive(w, func(s *State) any {
		rows := []Object{}
		for _, record := range s.ScheduleExecutions {
			data := Object{"scheduleName": record.Schedule, "workflowName": record.Workflow, "workflowId": record.Run,
				"executionId": record.ID, "scheduledTime": record.Scheduled.UnixMilli(), "executionTime": record.Executed.UnixMilli(),
				"state": record.Status, "reason": record.Error}
			if matches(data) && containsAny(thin, record.Schedule, record.Workflow, record.Run, record.ID) {
				rows = append(rows, data)
			}
		}
		return searchPage(rows, r, scheduledSearchFields, "scheduledTime")
	})
}
