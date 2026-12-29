package main

import (
	"errors"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

const maxScheduleCatchup = 32

type Schedule struct {
	CronRules    []CronRule        `json:"cronSchedules,omitempty"`
	Description  string            `json:"description,omitempty"`
	PausedReason string            `json:"pausedReason,omitempty"`
	Correlation  string            `json:"correlationId,omitempty"`
	Domains      map[string]string `json:"taskToDomain,omitempty"`
	Priority     int               `json:"priority,omitempty"`
	StartAt      *time.Time        `json:"startAt,omitempty"`
	EndAt        *time.Time        `json:"endAt,omitempty"`
	Created      *time.Time        `json:"createdAt,omitempty"`
	Updated      *time.Time        `json:"updatedAt,omitempty"`
	Compatible   bool              `json:"compatible,omitempty"`
	Name         string            `json:"name"`
	Cron         string            `json:"cron"`
	Timezone     string            `json:"timezone"`
	Workflow     string            `json:"workflow"`
	Version      int               `json:"version,omitempty"`
	Input        Object            `json:"input,omitempty"`
	Enabled      bool              `json:"enabled"`
	CatchUp      bool              `json:"catchUp,omitempty"`
	Next         *time.Time        `json:"nextAt,omitempty"`
	Last         *time.Time        `json:"lastScheduledAt,omitempty"`
	LastRun      string            `json:"lastRunId,omitempty"`
	LastError    string            `json:"lastError,omitempty"`
}

var cronParser = cron.NewParser(cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
var weekdayNumber = regexp.MustCompile(`[0-9]+`)

func parseCron(rule CronRule, quartz bool) (cron.Schedule, *time.Location, error) {
	if rule.Zone == "" {
		rule.Zone = "America/Sao_Paulo"
	}
	loc, err := time.LoadLocation(rule.Zone)
	if err != nil || rule.Zone == "Local" {
		return nil, nil, errors.New("use um fuso horário IANA")
	}
	fields := strings.Fields(rule.Expression)
	if len(fields) < 5 || len(fields) > 6 || len(rule.Expression) > 120 {
		return nil, nil, errors.New("use cinco campos cron, ou seis no formato com segundos")
	}
	if quartz && len(fields) == 6 {
		entries := strings.Split(fields[5], ",")
		for i, entry := range entries {
			day, stride, rangeMode := strings.Cut(entry, "/")
			invalid := false
			entries[i] = weekdayNumber.ReplaceAllStringFunc(day, func(token string) string {
				num, _ := strconv.Atoi(token)
				if num < 1 || num > 7 {
					invalid = true
					return token
				}
				return strconv.Itoa(num - 1)
			})
			if invalid {
				return nil, nil, errors.New("o dia da semana Quartz deve estar entre 1 e 7")
			}
			if rangeMode {
				entries[i] += "/" + stride
			}
		}
		fields[5] = strings.Join(entries, ",")
	}
	parsed, err := cronParser.Parse(strings.Join(fields, " "))
	if err != nil {
		return nil, nil, err
	}
	return parsed, loc, nil
}

func (schedule *Schedule) applicableRules() []CronRule {
	if len(schedule.CronRules) > 0 {
		return schedule.CronRules
	}
	return []CronRule{{Expression: schedule.Cron, Zone: schedule.Timezone}}
}

func (schedule *Schedule) updateNext(from time.Time) error {
	schedule.Next = nil
	rules := schedule.applicableRules()
	if len(rules) > 20 {
		return errors.New("o agendamento aceita até 20 expressões")
	}
	if schedule.StartAt != nil && schedule.EndAt != nil && schedule.EndAt.Before(*schedule.StartAt) {
		return errors.New("a janela do agendamento é inválida")
	}
	if schedule.StartAt != nil && from.Before(*schedule.StartAt) {
		from = schedule.StartAt.Add(-time.Nanosecond)
	}
	for _, rule := range rules {
		expression, loc, err := parseCron(rule, schedule.Compatible)
		if err != nil {
			return err
		}
		if !schedule.Enabled {
			continue
		}
		next := expression.Next(from.In(loc))
		if next.IsZero() {
			return errors.New("a expressão cron não tem próxima data")
		}
		if schedule.EndAt != nil && next.After(*schedule.EndAt) {
			continue
		}
		if schedule.Next == nil || next.Before(*schedule.Next) {
			schedule.Next = newTime(next.UTC())
		}
	}
	return nil
}

func (s *State) tickSchedules(now time.Time) {
	due := []Schedule{}
	for _, schedule := range s.Schedules {
		if schedule.Enabled && schedule.Next != nil && !schedule.Next.After(now) {
			due = append(due, schedule)
		}
	}
	sort.Slice(due, func(i, j int) bool {
		if due[i].Next.Equal(*due[j].Next) {
			return due[i].Name < due[j].Name
		}
		return due[i].Next.Before(*due[j].Next)
	})
	budget := maxScheduleCatchup
	for _, schedule := range due {
		for budget > 0 && schedule.Next != nil && !schedule.Next.After(now) {
			scheduled := *schedule.Next
			schedule.Last = newTime(scheduled)
			run, err := s.fireSchedule(&schedule, scheduled, now)
			s.recordSchedule(schedule, scheduled, now, run, err)
			nextFrom := now
			if schedule.CatchUp {
				nextFrom = scheduled
			}
			if err := schedule.updateNext(nextFrom); err != nil {
				schedule.LastError = err.Error()
				schedule.Enabled = false
			}
			budget--
		}
		s.Schedules[schedule.Name] = schedule
		if budget <= 0 {
			break
		}
	}
}

func (s *State) fireSchedule(schedule *Schedule, scheduled, now time.Time) (*Run, error) {
	d, ok := s.definition(schedule.Workflow, schedule.Version, false)
	if !ok {
		schedule.LastError = "workflow ativo não encontrado"
		return nil, problem(404, schedule.LastError)
	}
	input := cloneObject(schedule.Input)
	correlation := schedule.Correlation
	if !schedule.Compatible && correlation == "" {
		correlation = schedule.Name + ":" + scheduled.UTC().Format(time.RFC3339Nano)
	}
	if schedule.Compatible {
		input["_startedByScheduler"], input["_scheduledTime"], input["_executedTime"] = true, scheduled.UnixMilli(), now.UnixMilli()
		input["_executionId"] = fingerprint([]any{schedule.Name, scheduled.UnixNano()})
		input["_schedulerCron"] = schedule.Cron
	}
	if err := schemaViolation(d.InputSchema, input); err != nil {
		schedule.LastError = err.Error()
		return nil, problem(400, err.Error())
	}
	run := s.start(d, input, correlation, "", "", now)
	run.Priority, run.Domains = schedule.Priority, schedule.Domains
	schedule.LastRun = run.ID
	schedule.LastError = ""
	return run, nil
}

func (a *api) schedules(w http.ResponseWriter, r *http.Request) error {
	return a.showActive(w, func(s *State) any {
		schedules := []Schedule{}
		for _, value := range s.Schedules {
			schedules = append(schedules, value)
		}
		sort.Slice(schedules, func(i, j int) bool { return schedules[i].Name < schedules[j].Name })
		return schedules
	})
}

func (a *api) putSchedule(w http.ResponseWriter, r *http.Request) error {
	var value Schedule
	if err := decode(w, r, &value); err != nil {
		return err
	}
	name := r.PathValue("name")
	if value.Name != "" && value.Name != name {
		return problem(400, "nome do agendamento diverge da URL")
	}
	value.Name = name
	if err := a.saveSchedule(authenticatedPrincipal(r), &value); err != nil {
		return err
	}
	respond(w, 200, value)
	return nil
}

func (a *api) saveSchedule(actor principal, value *Schedule) error {
	if !validName.MatchString(value.Name) || !validName.MatchString(value.Workflow) || value.Version < 0 {
		return problem(400, "agendamento inválido")
	}
	if value.Timezone == "" {
		value.Timezone = "America/Sao_Paulo"
	}
	if err := (startRequest{Correlation: value.Correlation, Domains: value.Domains, Priority: value.Priority}).validate(); err != nil {
		return err
	}
	now := time.Now().UTC()
	if err := value.updateNext(now); err != nil {
		return problem(400, err.Error())
	}
	return a.store.updateActive(func(s *State) error {
		definition, ok := s.definition(value.Workflow, value.Version, false)
		if !ok {
			return problem(404, "workflow ativo não encontrado")
		}
		if !value.Compatible {
			if err := schemaViolation(definition.InputSchema, cloneObject(value.Input)); err != nil {
				return problem(400, err.Error())
			}
		}
		previous := s.Schedules[value.Name]
		value.Created, value.Updated = previous.Created, newTime(now)
		if value.Created == nil {
			value.Created = newTime(now)
		}
		value.Last, value.LastRun, value.LastError = previous.Last, previous.LastRun, previous.LastError
		s.Schedules[value.Name] = *value
		s.audit(actor, "schedule.save", "schedule", value.Name, "")
		return nil
	})
}

func (s *State) recordSchedule(schedule Schedule, scheduled, now time.Time, run *Run, err error) {
	id := fingerprint([]any{schedule.Name, scheduled.UnixNano()})
	record := ScheduleExecution{ID: id, Schedule: schedule.Name, Workflow: schedule.Workflow, Scheduled: scheduled, Executed: now, Status: "EXECUTED"}
	if run != nil {
		record.Run = run.ID
	}
	if err != nil {
		record.Status, record.Error = "FAILED", err.Error()
	}
	s.ScheduleExecutions[id] = record
}

func (a *api) deleteSchedule(w http.ResponseWriter, r *http.Request) error {
	if err := a.store.updateActive(func(s *State) error {
		name := r.PathValue("name")
		if _, exists := s.Schedules[name]; exists {
			delete(s.Schedules, name)
			s.audit(authenticatedPrincipal(r), "schedule.delete", "schedule", name, "")
		}
		return nil
	}); err != nil {
		return err
	}
	respond(w, 204, nil)
	return nil
}

func (a *api) runSchedule(w http.ResponseWriter, r *http.Request) error {
	name := r.PathValue("name")
	replay, err := newRunReplay(r, "schedule.trigger", name, nil)
	if err != nil {
		return err
	}
	var run *Run
	status := 201
	err = a.store.update(func(s *State) error {
		var err error
		run, err = s.replayRun(replay)
		if run != nil || err != nil {
			status = 200
			return err
		}
		schedule, ok := s.Schedules[name]
		if !ok {
			return problem(404, "agendamento não encontrado")
		}
		now := time.Now().UTC()
		run, err = s.fireSchedule(&schedule, now, now)
		if err != nil {
			return err
		}
		s.recordSchedule(schedule, now, now, run, err)
		s.Schedules[name] = schedule
		s.advance(run, now)
		s.rememberRun(replay, run)
		s.audit(authenticatedPrincipal(r), "schedule.trigger", "schedule", name, run.ID)
		return nil
	})
	if err != nil {
		return err
	}
	respond(w, status, run)
	return nil
}
