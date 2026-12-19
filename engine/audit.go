package main

import (
	"net/http"
	"sort"
	"strings"
	"time"
)

const maxAuditEntries = 5000

type AuditEntry struct {
	ID         string    `json:"id"`
	At         time.Time `json:"at"`
	Actor      string    `json:"actor"`
	AuthMethod string    `json:"authMethod"`
	Action     string    `json:"action"`
	Resource   string    `json:"resource"`
	Target     string    `json:"target"`
	RunID      string    `json:"runId,omitempty"`
	Decision   *Decision `json:"decision,omitempty"`
}

func (s *State) audit(user principal, action, resource, target, runID string) {
	if user.Role != "admin" && user.Role != "developer" && !(user.Role == workflowClientRole && action == "task.skip") {
		return
	}
	s.appendAudit(AuditEntry{Actor: user.actorLabel(), AuthMethod: user.Method,
		Action: action, Resource: resource, Target: target, RunID: runID}, time.Now().UTC())
}

func (s *State) auditTaskDecision(method, action string, run *Run, task *Task, now time.Time) {
	s.appendAudit(AuditEntry{Actor: task.Decision.Actor, AuthMethod: method,
		Action: action, Resource: "task", Target: task.ID, RunID: run.ID, Decision: task.Decision}, now)
}

func (s *State) appendAudit(entry AuditEntry, now time.Time) {
	if s.Audit == nil {
		s.Audit = map[string]AuditEntry{}
	}
	if len(s.Audit) >= maxAuditEntries {
		var oldest AuditEntry
		for _, entry := range s.Audit {
			if oldest.ID == "" || entry.At.Before(oldest.At) || (entry.At.Equal(oldest.At) && entry.ID < oldest.ID) {
				oldest = entry
			}
		}
		delete(s.Audit, oldest.ID)
	}
	entry.ID, entry.At = newID(), now.UTC()
	s.Audit[entry.ID] = entry
}

func (a *api) auditEntries(w http.ResponseWriter, r *http.Request) error {
	offset, limit, err := readViewPage(r)
	if err != nil {
		return err
	}
	q := r.URL.Query()
	var from, to time.Time
	if raw := q.Get("from"); raw != "" {
		from, err = time.Parse(time.RFC3339, raw)
		if err != nil {
			return problem(400, "from precisa ser um instante RFC3339")
		}
	}
	if raw := q.Get("to"); raw != "" {
		to, err = time.Parse(time.RFC3339, raw)
		if err != nil {
			return problem(400, "to precisa ser um instante RFC3339")
		}
	}
	if !from.IsZero() && !to.IsZero() && !from.Before(to) {
		return problem(400, "from precisa preceder to")
	}
	value, err := a.store.readAudit(func(s *State) any {
		items := []AuditEntry{}
		needle := strings.ToLower(q.Get("q"))
		for _, entry := range s.Audit {
			if (q.Get("action") != "" && q.Get("action") != entry.Action) ||
				(q.Get("actor") != "" && q.Get("actor") != entry.Actor) ||
				(q.Get("resource") != "" && q.Get("resource") != entry.Resource) ||
				(q.Get("runId") != "" && q.Get("runId") != entry.RunID) ||
				(!from.IsZero() && entry.At.Before(from)) || (!to.IsZero() && !entry.At.Before(to)) {
				continue
			}
			search := entry.Action + " " + entry.Resource + " " + entry.Target + " " + entry.Actor + " " + entry.RunID
			if entry.Decision != nil {
				search += " " + entry.Decision.Kind + " " + entry.Decision.Outcome + " " + entry.Decision.Policy
			}
			if needle != "" && !strings.Contains(strings.ToLower(search), needle) {
				continue
			}
			items = append(items, entry)
		}
		sort.Slice(items, func(i, j int) bool {
			if items[i].At.Equal(items[j].At) {
				return items[i].ID < items[j].ID
			}
			return items[i].At.After(items[j].At)
		})
		return viewPage(items, offset, limit)
	})
	return showState(w, value, err)
}
