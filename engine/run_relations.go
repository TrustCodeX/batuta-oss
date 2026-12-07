package main

import (
	"net/http"
	"sort"
	"time"
)

type runRelation struct {
	summary
	Ref     string `json:"taskRef,omitempty"`
	Attempt int    `json:"attempt,omitempty"`
}

func (a *api) runRelations(w http.ResponseWriter, r *http.Request) error {
	return a.show(w, func(s *State) any {
		run := s.Runs[r.PathValue("id")]
		if run == nil {
			return nil
		}
		ancestors := []summary{}
		visited := map[string]bool{run.ID: true}
		for parent := s.Runs[run.Parent]; parent != nil && !visited[parent.ID] && len(ancestors) < 16; parent = s.Runs[parent.Parent] {
			visited[parent.ID] = true
			ancestors = append(ancestors, summarizeRun(parent))
		}
		bindings := map[string]runRelation{}
		for _, step := range run.Definition.Steps {
			for _, task := range run.Tasks[step.ID] {
				metadata := runRelation{Ref: task.Ref, Attempt: task.Attempt}
				if task.Child != "" {
					bindings[task.Child] = metadata
				}
				for _, child := range task.Children {
					bindings[child] = metadata
				}
			}
		}
		children, reExecutions := []runRelation{}, []summary{}
		for _, related := range s.Runs {
			if related.Parent == run.ID {
				child := bindings[related.ID]
				child.summary = summarizeRun(related)
				children = append(children, child)
			}
			if related.Previous == run.ID {
				reExecutions = append(reExecutions, summarizeRun(related))
			}
		}
		sort.Slice(children, func(i, j int) bool { return runBefore(children[i].summary, children[j].summary) })
		sort.Slice(reExecutions, func(i, j int) bool { return runBefore(reExecutions[i], reExecutions[j]) })
		result := Object{"runId": run.ID, "ancestors": ancestors,
			"children": children[:min(len(children), 100)], "childrenTotal": len(children),
			"reExecutions": reExecutions[:min(len(reExecutions), 100)], "reExecutionsTotal": len(reExecutions)}
		if previous := s.Runs[run.Previous]; previous != nil {
			result["previous"] = summarizeRun(previous)
		}
		return result
	})
}

func runBefore(left, right summary) bool {
	if left.Created.Equal(right.Created) {
		return left.ID < right.ID
	}
	return left.Created.After(right.Created)
}

type workerFailure struct {
	TaskID    string    `json:"taskId"`
	RunID     string    `json:"runId"`
	Workflow  string    `json:"workflow"`
	Ref       string    `json:"ref"`
	Queue     string    `json:"queue"`
	Domain    string    `json:"domain,omitempty"`
	Worker    string    `json:"worker,omitempty"`
	Status    string    `json:"status"`
	RunStatus string    `json:"runStatus"`
	Attempt   int       `json:"attempt"`
	FailedAt  time.Time `json:"failedAt"`
	Error     string    `json:"error,omitempty"`
}

func (a *api) workerFailures(w http.ResponseWriter, r *http.Request) error {
	offset, limit, err := readViewPage(r)
	if err != nil {
		return err
	}
	query := r.URL.Query()
	queue, domain, status := query.Get("queue"), query.Get("domain"), query.Get("status")
	if (queue != "" && !validName.MatchString(queue)) || (domain != "" && !validName.MatchString(domain)) {
		return problem(400, "fila ou domínio inválido")
	}
	if status != "" && status != "FAILED" && status != "TIMED_OUT" {
		return problem(400, "status precisa ser FAILED ou TIMED_OUT")
	}
	return a.show(w, func(s *State) any {
		items := []workerFailure{}
		for _, run := range s.Runs {
			if run.Status != "FAILED" && run.Status != "TIMED_OUT" {
				continue
			}
			for _, step := range run.Definition.Steps {
				task := last(run, step.ID)
				if task == nil || !externalWorkerTask(task.Type) || (task.Status != "FAILED" && task.Status != "TIMED_OUT") ||
					(queue != "" && task.Queue != queue) || (query.Has("domain") && task.Domain != domain) ||
					(status != "" && task.Status != status) {
					continue
				}
				failedAt := run.Updated
				if task.Ended != nil {
					failedAt = *task.Ended
				}
				items = append(items, workerFailure{TaskID: task.ID, RunID: run.ID, Workflow: run.Definition.Name, Ref: task.Ref,
					Queue: task.Queue, Domain: task.Domain, Worker: task.Worker, Status: task.Status, RunStatus: run.Status,
					Attempt: task.Attempt, FailedAt: failedAt, Error: task.Error})
			}
		}
		sort.Slice(items, func(i, j int) bool {
			if items[i].FailedAt.Equal(items[j].FailedAt) {
				return items[i].TaskID < items[j].TaskID
			}
			return items[i].FailedAt.After(items[j].FailedAt)
		})
		return viewPage(items, offset, limit)
	})
}
