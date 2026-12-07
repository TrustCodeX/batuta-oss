package main

import (
	"net/http"
	"time"
)

func (a *api) getSchedule(w http.ResponseWriter, r *http.Request) error {
	return a.show(w, func(s *State) any {
		schedule, ok := s.Schedules[r.PathValue("name")]
		if !ok {
			return nil
		}
		return schedule
	})
}

func (a *api) previewNativeSchedule(w http.ResponseWriter, r *http.Request) error {
	var request struct {
		Cron       string     `json:"cron"`
		Timezone   string     `json:"timezone"`
		Rules      []CronRule `json:"cronSchedules,omitempty"`
		Compatible bool       `json:"compatible,omitempty"`
		StartAt    *time.Time `json:"startAt,omitempty"`
		EndAt      *time.Time `json:"endAt,omitempty"`
		From       *time.Time `json:"from,omitempty"`
		Limit      *int       `json:"limit,omitempty"`
	}
	if err := decode(w, r, &request); err != nil {
		return err
	}
	limit := 5
	if request.Limit != nil {
		limit = *request.Limit
	}
	if limit < 1 || limit > 20 {
		return problem(400, "limit precisa estar entre 1 e 20")
	}
	location := request.Timezone
	if location == "" {
		location = "America/Sao_Paulo"
	}
	if _, err := time.LoadLocation(location); err != nil || location == "Local" {
		return problem(400, "use um fuso horário IANA")
	}
	from := time.Now().UTC()
	if request.From != nil {
		from = request.From.UTC()
	}
	schedule := Schedule{Cron: request.Cron, Timezone: location, CronRules: request.Rules,
		Compatible: request.Compatible, Enabled: true, StartAt: request.StartAt, EndAt: request.EndAt}
	occurrences, err := schedule.upcoming(from, limit)
	if err != nil {
		return problem(400, err.Error())
	}
	respond(w, 200, Object{"from": from, "timezone": location, "occurrences": occurrences})
	return nil
}

func (s Schedule) upcoming(from time.Time, limit int) ([]time.Time, error) {
	occurrences := make([]time.Time, 0, limit)
	for range limit {
		if err := s.updateNext(from); err != nil {
			return nil, err
		}
		if s.Next == nil || s.Next.Year() > 9999 {
			break
		}
		from = *s.Next
		occurrences = append(occurrences, from)
	}
	return occurrences, nil
}
