package main

import (
	"net/http"
	"sort"
	"time"
)

type pendingDecision struct {
	External bool       `json:"external,omitempty"`
	TaskID   string     `json:"taskId"`
	RunID    string     `json:"runId"`
	Workflow string     `json:"workflow"`
	Version  int        `json:"version"`
	Ref      string     `json:"ref"`
	Type     string     `json:"type"`
	Attempt  int        `json:"attempt"`
	Priority int        `json:"priority"`
	Created  time.Time  `json:"createdAt"`
	Deadline *time.Time `json:"deadline,omitempty"`
}

func (a *api) humanInbox(w http.ResponseWriter, r *http.Request) error {
	offset, limit, err := readViewPage(r)
	if err != nil {
		return err
	}
	params := r.URL.Query()
	workflow, kind := params.Get("workflow"), params.Get("type")
	if workflow != "" && !validName.MatchString(workflow) {
		return problem(400, "nome de workflow inválido")
	}
	if kind != "" && kind != "HUMAN" && kind != "YIELD" {
		return problem(400, "tipo precisa ser HUMAN ou YIELD")
	}
	return a.show(w, func(s *State) any {
		now := time.Now().UTC()
		items := []pendingDecision{}
		for _, run := range s.Runs {
			if run.Status != "RUNNING" || (workflow != "" && run.Definition.Name != workflow) {
				continue
			}
			for _, step := range run.Definition.Steps {
				task := last(run, step.ID)
				if !signalEligible(task, now) || (task.Type != "HUMAN" && task.Type != "YIELD") ||
					(kind != "" && task.Type != kind) {
					continue
				}
				items = append(items, pendingDecision{External: task.Approval != nil, TaskID: task.ID, RunID: run.ID, Workflow: run.Definition.Name,
					Version: run.Definition.Version, Ref: task.Ref, Type: task.Type, Attempt: task.Attempt,
					Priority: run.Priority + step.Priority, Created: task.Created, Deadline: task.Deadline})
			}
		}
		sort.Slice(items, func(i, j int) bool {
			a, b := items[i], items[j]
			if (a.Deadline == nil) != (b.Deadline == nil) {
				return a.Deadline != nil
			}
			if a.Deadline != nil && !a.Deadline.Equal(*b.Deadline) {
				return a.Deadline.Before(*b.Deadline)
			}
			if a.Priority != b.Priority {
				return a.Priority > b.Priority
			}
			if !a.Created.Equal(b.Created) {
				return a.Created.Before(b.Created)
			}
			return a.TaskID < b.TaskID
		})
		return viewPage(items, offset, limit)
	})
}
