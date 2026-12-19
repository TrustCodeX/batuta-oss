package main

import (
	"context"
	"encoding/json"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

type runGraphNode struct {
	Signal    string      `json:"signal,omitempty"`
	Ref       string      `json:"ref"`
	Type      string      `json:"type"`
	Queue     string      `json:"queue,omitempty"`
	Status    string      `json:"status"`
	Attempts  int         `json:"attempts"`
	TaskID    string      `json:"taskId,omitempty"`
	StartedAt *time.Time  `json:"startedAt,omitempty"`
	EndedAt   *time.Time  `json:"endedAt,omitempty"`
	Worker    string      `json:"worker,omitempty"`
	Children  []runBranch `json:"children,omitempty"`
}

type runBranch struct {
	ID     string `json:"id"`
	Label  string `json:"label,omitempty"`
	Status string `json:"status,omitempty"`
}

type runGraphEdge struct {
	From string `json:"from"`
	To   string `json:"to"`
	Join string `json:"join"`
}

func executionTerminal(status string) bool {
	switch status {
	case "COMPLETED", "FAILED", "TIMED_OUT", "CANCELED":
		return true
	}
	return false
}

func taskForConsole(task *Task) *Task {
	clean := *task
	if task.Approval != nil {
		clean.Approval = &approvalState{Votes: task.Approval.Votes}
	}
	clean.Lease, clean.Receipt, clean.CredentialID = "", "", ""
	return &clean
}

func runForConsole(run *Run) *Run {
	if run == nil {
		return nil
	}
	view := *run
	view.StartFingerprint = ""
	view.Tasks = make(map[string][]*Task, len(run.Tasks))
	for ref, attempts := range run.Tasks {
		for _, task := range attempts {
			view.Tasks[ref] = append(view.Tasks[ref], taskForConsole(task))
		}
	}
	return &view
}

type attemptSummary struct {
	ID      string     `json:"id"`
	Ref     string     `json:"ref"`
	Status  string     `json:"status"`
	Attempt int        `json:"attempt"`
	Created time.Time  `json:"createdAt"`
	Started *time.Time `json:"startedAt,omitempty"`
	Ended   *time.Time `json:"endedAt,omitempty"`
}

func summarizeAttempt(t *Task) attemptSummary {
	return attemptSummary{t.ID, t.Ref, t.Status, t.Attempt, t.Created, t.Started, t.Ended}
}

func graphDefinition(d Definition) Definition {
	view := Definition{Name: d.Name, Environment: d.Environment, Version: d.Version, Description: d.Description, Layout: d.Layout,
		Restartable: d.Restartable, Steps: make([]Step, len(d.Steps))}
	for i, step := range d.Steps {
		node := Step{ID: step.ID, Type: step.Type, Extension: step.Extension, Queue: step.Queue, Signal: step.Signal, Event: step.Event,
			Seconds: step.Seconds, Workflow: step.Workflow, After: step.After, AfterAny: step.AfterAny}
		var keys []string
		switch step.Type {
		case "WAIT":
			keys = []string{"until", "duration"}
		case "SUB_WORKFLOW", "START_WORKFLOW":
			keys = []string{"name"}
		case "TERMINATE":
			keys = []string{"status"}
		}
		for _, key := range keys {
			switch value := step.Input[key].(type) {
			case string, float64, int:
				if node.Input == nil {
					node.Input = Object{}
				}
				node.Input[key] = value
			}
		}
		if step.Selector != nil {
			node.Selector = &Selector{Cases: step.Selector.Cases}
		}
		if step.Loop != nil {
			body := make([]Step, len(step.Loop.Body))
			for j, item := range step.Loop.Body {
				body[j] = Step{ID: item.ID, Type: item.Type, After: item.After, AfterAny: item.AfterAny}
			}
			node.Loop = &LoopConfig{Body: body}
		}
		if step.When != nil && graphBranchCondition(*step.When) {
			node.When = step.When
		}
		for _, condition := range step.Require {
			if graphBranchCondition(condition) {
				node.Require = append(node.Require, condition)
			}
		}
		view.Steps[i] = node
	}
	return view
}

func graphBranchCondition(condition Condition) bool {
	if !strings.HasSuffix(condition.Path, ".output.branch") {
		return false
	}
	switch condition.Equals.(type) {
	case float64, int:
		return true
	}
	return false
}

func compactRun(r *Run, includeDefinition bool) Object {
	if r == nil {
		return nil
	}
	nodes := make(map[string][]Object, len(r.Tasks))
	workerLogTotal := 0
	for ref, attempts := range r.Tasks {
		for _, task := range attempts {
			workerLogTotal += len(task.Logs)
		}
		if len(attempts) == 0 {
			continue
		}
		task := attempts[len(attempts)-1]
		node := Object{"id": task.ID, "status": task.Status, "attempt": task.Attempt}
		if task.Child != "" {
			node["child"] = task.Child
		}
		if len(task.Children) > 0 {
			node["children"], node["branches"] = task.Children, task.Branches
		}
		if task.Iteration != 0 {
			node["iteration"] = task.Iteration
		}
		if branch, ok := task.Output["branch"]; task.Type == "SWITCH" && ok {
			node["output"] = Object{"branch": branch}
		}
		if status, ok := task.Input["status"].(string); task.Type == "TERMINATE" && ok {
			node["input"] = Object{"status": status}
		}
		nodes[ref] = []Object{node}
	}
	view := Object{
		"id": r.ID, "implicit": r.Implicit, "status": r.Status, "createdAt": r.Created, "startedAt": r.Admitted, "updatedAt": r.Updated,
		"correlationId": r.Correlation, "parentId": r.Parent, "previousId": r.Previous, "triggerEventId": r.TriggerEvent,
		"reasonForIncompletion": r.Reason, "output": r.Output, "signals": r.Signals,
		"tasks": nodes, "historyTotal": len(r.History), "workerLogTotal": workerLogTotal,
	}
	if includeDefinition {
		view["definition"] = graphDefinition(r.Definition)
		view["input"] = r.Input
		view["priority"] = r.Priority
		view["taskToDomain"] = r.Domains
	}
	return view
}

func (a *api) runGraph(w http.ResponseWriter, r *http.Request) error {
	return a.show(w, func(s *State) any {
		run := s.Runs[r.PathValue("id")]
		if run == nil {
			return nil
		}
		nodes := make([]runGraphNode, 0, len(run.Definition.Steps))
		edges := []runGraphEdge{}
		counts := map[string]int{}
		for _, step := range run.Definition.Steps {
			attempts := run.Tasks[step.ID]
			node := runGraphNode{Ref: step.ID, Type: step.Type, Queue: step.Queue, Signal: step.Signal, Status: "PENDING", Attempts: len(attempts)}
			if len(attempts) > 0 {
				task := attempts[len(attempts)-1]
				node.TaskID, node.Status, node.Queue, node.Worker = task.ID, task.Status, task.Queue, task.Worker
				node.StartedAt, node.EndedAt = task.Started, task.Ended
				if task.Child != "" {
					node.Children = append(node.Children, graphBranch(s, task.Child, ""))
				}
				for index, id := range task.Children {
					var label string
					if index < len(task.Branches) {
						label = task.Branches[index]
					}
					node.Children = append(node.Children, graphBranch(s, id, label))
				}
			}
			counts[node.Status]++
			nodes = append(nodes, node)
			for _, from := range step.After {
				edges = append(edges, runGraphEdge{From: from, To: step.ID, Join: "all"})
			}
			for _, from := range step.AfterAny {
				edges = append(edges, runGraphEdge{From: from, To: step.ID, Join: "any"})
			}
		}
		return Object{
			"runId": run.ID, "workflow": run.Definition.Name, "version": run.Definition.Version,
			"status": run.Status, "updatedAt": run.Updated, "nodes": nodes, "edges": edges, "counts": counts,
		}
	})
}

func graphBranch(s *State, id, label string) runBranch {
	branch := runBranch{ID: id, Label: label}
	if child := s.Runs[id]; child != nil {
		branch.Status = child.Status
	}
	return branch
}

func readViewPage(r *http.Request) (offset, limit int, err error) {
	offset, limit = 0, 50
	q := r.URL.Query()
	if raw := q.Get("offset"); raw != "" {
		offset, err = strconv.Atoi(raw)
		if err != nil || offset < 0 {
			return 0, 0, problem(400, "offset inválido")
		}
	}
	if raw := q.Get("limit"); raw != "" {
		limit, err = strconv.Atoi(raw)
		if err != nil || limit < 1 || limit > 200 {
			return 0, 0, problem(400, "limit precisa estar entre 1 e 200")
		}
	}
	return offset, limit, nil
}

func viewPage[T any](items []T, offset, limit int) Object {
	start := min(offset, len(items))
	return Object{"items": items[start:min(start+limit, len(items))], "total": len(items), "offset": offset, "limit": limit}
}

func (a *api) runTasks(w http.ResponseWriter, r *http.Request) error {
	offset, limit, err := readViewPage(r)
	if err != nil {
		return err
	}
	q := r.URL.Query()
	return a.show(w, func(s *State) any {
		run := s.Runs[r.PathValue("id")]
		if run == nil {
			return nil
		}
		if q.Get("view") == "summary" {
			items := make([]attemptSummary, 0, limit)
			total := 0
			ref, status := q.Get("ref"), q.Get("status")
			query := strings.ToLower(strings.TrimSpace(q.Get("q")))
			for _, step := range run.Definition.Steps {
				if ref != "" && ref != step.ID {
					continue
				}
				attempts := run.Tasks[step.ID]
				if q.Get("latest") == "true" && len(attempts) > 0 {
					attempts = attempts[len(attempts)-1:]
				}
				refMatches := strings.Contains(strings.ToLower(step.ID), query)
				for _, task := range attempts {
					if (status != "" && status != task.Status) || (!refMatches && !strings.Contains(task.ID, query)) {
						continue
					}
					if total >= offset && len(items) < limit {
						items = append(items, summarizeAttempt(task))
					}
					total++
				}
			}
			return Object{"items": items, "total": total, "offset": offset, "limit": limit}
		}
		items := []*Task{}
		for _, step := range run.Definition.Steps {
			if ref := q.Get("ref"); ref != "" && ref != step.ID {
				continue
			}
			attempts := run.Tasks[step.ID]
			if q.Get("latest") == "true" && len(attempts) > 0 {
				attempts = attempts[len(attempts)-1:]
			}
			for _, task := range attempts {
				if status := q.Get("status"); status == "" || status == task.Status {
					item := taskForConsole(task)
					item.Logs = nil
					items = append(items, item)
				}
			}
		}
		return viewPage(items, offset, limit)
	})
}

func (a *api) runHistory(w http.ResponseWriter, r *http.Request) error {
	offset, limit, err := readViewPage(r)
	if err != nil {
		return err
	}
	return a.show(w, func(s *State) any {
		run := s.Runs[r.PathValue("id")]
		if run == nil {
			return nil
		}
		return viewPage(run.History, offset, limit)
	})
}

type runWorkerLog struct {
	Log
	TaskID  string `json:"taskId"`
	Ref     string `json:"ref"`
	Attempt int    `json:"attempt"`
	Worker  string `json:"worker,omitempty"`
}

func (a *api) runWorkerLogs(w http.ResponseWriter, r *http.Request) error {
	offset, limit, err := readViewPage(r)
	if err != nil {
		return err
	}
	page := func(run *Run) Object {
		logs := []runWorkerLog{}
		for _, attempts := range run.Tasks {
			for _, task := range attempts {
				for _, log := range task.Logs {
					logs = append(logs, runWorkerLog{Log: log, TaskID: task.ID, Ref: task.Ref, Attempt: task.Attempt, Worker: task.Worker})
				}
			}
		}
		sort.SliceStable(logs, func(i, j int) bool {
			if logs[i].At.Equal(logs[j].At) {
				return logs[i].TaskID < logs[j].TaskID
			}
			return logs[i].At.After(logs[j].At)
		})
		return viewPage(logs, offset, limit)
	}
	id := r.PathValue("id")
	if a.store.pg != nil {
		run, err := a.store.postgresRun(r.Context(), id)
		if err != nil {
			return err
		}
		if run == nil {
			return problem(404, "execução não encontrada")
		}
		respond(w, http.StatusOK, page(run))
		return nil
	}
	return a.show(w, func(s *State) any {
		if run := s.Runs[id]; run != nil {
			return page(run)
		}
		return nil
	})
}

func (a *api) taskAttempt(w http.ResponseWriter, r *http.Request) error {
	return a.show(w, func(s *State) any {
		run, task, _ := s.findTask(r.PathValue("id"))
		if task == nil {
			return nil
		}
		return Object{"runId": run.ID, "task": taskForConsole(task)}
	})
}

func (a *api) taskAttemptLogs(w http.ResponseWriter, r *http.Request) error {
	offset, limit, err := readViewPage(r)
	if err != nil {
		return err
	}
	return a.show(w, func(s *State) any {
		_, task, _ := s.findTask(r.PathValue("id"))
		if task == nil {
			return nil
		}
		logs := task.Logs
		if logs == nil {
			logs = []Log{}
		}
		return viewPage(logs, offset, limit)
	})
}

// notifyWatchers runs after a successful commit.
func (s *Store) notifyWatchers() {
	s.watchMu.Lock()
	defer s.watchMu.Unlock()
	if s.watchSignal != nil {
		close(s.watchSignal)
		s.watchSignal = nil
	}
}

func (s *Store) watchChannel() <-chan struct{} {
	s.watchMu.Lock()
	defer s.watchMu.Unlock()
	if s.watchSignal == nil {
		s.watchSignal = make(chan struct{})
	}
	return s.watchSignal
}

func (s *Store) observeRun(id string, after time.Time, compact bool) (json.RawMessage, <-chan struct{}, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	changed := s.watchChannel()
	if s.pg != nil {
		if err := s.refreshPostgres(); err != nil {
			return nil, nil, err
		}
	}
	run := s.state.Runs[id]
	if run == nil && s.pg != nil {
		var err error
		run, err = s.postgresRun(context.Background(), id)
		if err != nil {
			return nil, nil, err
		}
	}
	if run == nil {
		return nil, nil, problem(404, "execução não encontrada")
	}
	if !run.Updated.Equal(after) {
		var view any
		if compact {
			view = compactRun(run, after.IsZero())
		} else {
			view = runForConsole(run)
		}
		snapshot, err := json.Marshal(view)
		return snapshot, nil, err
	}
	return nil, changed, nil
}

func (a *api) runChanges(w http.ResponseWriter, r *http.Request) error {
	q := r.URL.Query()
	var after time.Time
	var err error
	if raw := q.Get("after"); raw != "" {
		after, err = time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			return problem(400, "after precisa ser um instante RFC3339")
		}
	}
	wait := 10
	if raw := q.Get("wait"); raw != "" {
		wait, err = strconv.Atoi(raw)
		if err != nil || wait < 0 || wait > 10 {
			return problem(400, "wait precisa estar entre 0 e 10 segundos")
		}
	}
	timeout := time.NewTimer(time.Duration(wait) * time.Second)
	defer timeout.Stop()
	var replicated <-chan time.Time
	if a.store.pg != nil {
		// Other replicas share the backing store but do not share local notifications.
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		replicated = ticker.C
	}
	for {
		snapshot, changed, err := a.store.observeRun(r.PathValue("id"), after, q.Get("view") == "compact")
		if err != nil {
			return err
		}
		if snapshot != nil {
			respond(w, http.StatusOK, snapshot)
			return nil
		}
		if wait == 0 {
			respond(w, http.StatusNoContent, nil)
			return nil
		}
		select {
		case <-r.Context().Done():
			return nil
		case <-timeout.C:
			respond(w, http.StatusNoContent, nil)
			return nil
		case <-changed:
		case <-replicated:
		}
	}
}
