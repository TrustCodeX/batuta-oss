package main

import (
	"net/http"
	"sort"
	"time"
)

type eventSummary struct {
	Environment string    `json:"environment,omitempty"`
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Source      string    `json:"source,omitempty"`
	Correlation string    `json:"correlationId,omitempty"`
	Origin      string    `json:"originRunId,omitempty"`
	Created     time.Time `json:"createdAt"`
}

func (a *api) searchEvents(w http.ResponseWriter, r *http.Request) error {
	offset, limit, err := readViewPage(r)
	if err != nil {
		return err
	}
	query := r.URL.Query()
	name, correlation, source := query.Get("name"), query.Get("correlationId"), query.Get("source")
	if (name != "" && !validEventName.MatchString(name)) || len(correlation) > 200 {
		return problem(400, "nome ou correlação do evento inválidos")
	}
	switch source {
	case "", "api", "webhook", "workflow", "nats", "kafka":
	default:
		return problem(400, "origem do evento inválida")
	}
	return a.show(w, func(s *State) any {
		items := []eventSummary{}
		for _, event := range s.Events {
			if (name != "" && event.Name != name) || (correlation != "" && event.Correlation != correlation) ||
				(source != "" && event.Source != source) {
				continue
			}
			items = append(items, eventSummary{
				Environment: event.Environment, ID: event.ID, Name: event.Name, Source: event.Source,
				Correlation: event.Correlation, Origin: event.Origin, Created: event.Created,
			})
		}
		sort.Slice(items, func(i, j int) bool {
			if items[i].Created.Equal(items[j].Created) {
				return items[i].ID < items[j].ID
			}
			return items[i].Created.After(items[j].Created)
		})
		return viewPage(items, offset, limit)
	})
}

func (a *api) eventDetail(w http.ResponseWriter, r *http.Request) error {
	id := r.PathValue("id")
	if !validName.MatchString(id) {
		return problem(400, "ID do evento inválido")
	}
	return a.show(w, func(s *State) any {
		event, exists := s.Events[id]
		if !exists {
			return nil
		}
		runs := []summary{}
		for _, run := range s.Runs {
			if run.TriggerEvent == id {
				runs = append(runs, summarizeRun(run))
			}
		}
		sort.Slice(runs, func(i, j int) bool {
			if runs[i].Created.Equal(runs[j].Created) {
				return runs[i].ID < runs[j].ID
			}
			return runs[i].Created.After(runs[j].Created)
		})
		actions := matchingEventExecutions(s, "", id, "")
		return Object{
			"event": event, "runs": runs[:min(len(runs), 100)], "runsTotal": len(runs),
			"actions": actions[:min(len(actions), 100)], "actionsTotal": len(actions),
		}
	})
}

func (a *api) searchEventExecutions(w http.ResponseWriter, r *http.Request) error {
	offset, limit, err := readViewPage(r)
	if err != nil {
		return err
	}
	query := r.URL.Query()
	handler, id, status := query.Get("handler"), query.Get("eventId"), query.Get("status")
	if (handler != "" && !validEventName.MatchString(handler)) || (id != "" && !validName.MatchString(id)) {
		return problem(400, "handler ou ID do evento inválido")
	}
	switch status {
	case "", "COMPLETED", "FAILED", "SKIPPED":
	default:
		return problem(400, "status da ação inválido")
	}
	return a.show(w, func(s *State) any {
		return viewPage(matchingEventExecutions(s, handler, id, status), offset, limit)
	})
}

func matchingEventExecutions(s *State, handler, id, status string) []EventExecution {
	items := []EventExecution{}
	for _, execution := range s.EventExecutions {
		if (handler != "" && execution.Handler != handler) || (id != "" && execution.EventID != id) ||
			(status != "" && execution.Status != status) {
			continue
		}
		items = append(items, execution)
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].At.Equal(items[j].At) {
			return items[i].ID < items[j].ID
		}
		return items[i].At.After(items[j].At)
	})
	return items
}
