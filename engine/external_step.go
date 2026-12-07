package main

import (
	"net/http"
	"strings"
	"time"
)

func (a *api) canExternallySkip(actor principal, run *Run, ref string, task *Task) bool {
	workflowClient := actor.Role == workflowClientRole && a.store.workflowClientStepSkip &&
		actor.allowsWorkflow(run.Definition.Name)
	if (actor.Role != "admin" && !workflowClient) || final(run.Status) || task == nil || task.Status != "WAITING" {
		return false
	}
	for _, step := range run.Definition.Steps {
		if step.ID == ref {
			return step.Optional && (step.Type == "WAIT" || step.Type == "WAIT_SIGNAL" || step.Type == "EVENT")
		}
	}
	return false
}

func (a *api) externalStep(w http.ResponseWriter, r *http.Request) error {
	actor := authenticatedPrincipal(r)
	run, err := a.diagramRun(r.Context(), r.PathValue("id"), actor)
	if err != nil {
		return err
	}
	ref, id := r.PathValue("ref"), r.URL.Query().Get("attemptId")
	var found bool
	for _, step := range run.Definition.Steps {
		if step.ID == ref {
			found = true
			break
		}
	}
	if !found {
		return problem(404, "etapa não encontrada")
	}
	attempts := run.Tasks[ref]
	summaries := make([]Object, 0, len(attempts))
	var selected *Task
	for _, task := range attempts {
		summaries = append(summaries, Object{"id": task.ID, "attempt": task.Attempt, "status": task.Status})
		if id == "" || id == task.ID {
			selected = task
		}
	}
	if id != "" && selected == nil {
		return problem(404, "tentativa não encontrada")
	}
	result := Object{"attempts": summaries, "canSkip": false}
	if selected != nil {
		taskView := Object{
			"id": selected.ID, "status": selected.Status, "attempt": selected.Attempt,
			"input": selected.Input, "output": selected.Output,
		}
		if selected.Decision != nil {
			taskView["decision"] = selected.Decision
		}
		result["task"] = taskView
		result["canSkip"] = last(run, ref) == selected && a.canExternallySkip(actor, run, ref, selected)
	}
	w.Header().Set("Cache-Control", "private, no-store")
	respond(w, 200, result)
	return nil
}

func (a *api) skipExternalStep(w http.ResponseWriter, r *http.Request) error {
	actor := authenticatedPrincipal(r)
	if actor.Role != "admin" && (actor.Role != workflowClientRole || !a.store.workflowClientStepSkip) {
		return problem(403, "ação de ignorar indisponível para este cliente")
	}
	var request struct {
		AttemptID string `json:"attemptId"`
		Reason    string `json:"reason"`
		Output    Object `json:"taskOutput"`
	}
	if err := decode(w, r, &request); err != nil {
		return err
	}
	request.Reason = strings.TrimSpace(request.Reason)
	if !validName.MatchString(request.AttemptID) || request.Reason == "" || len(request.Reason) > 500 {
		return problem(400, "informe a tentativa e um motivo de até 500 bytes")
	}
	ref := r.PathValue("ref")
	err := a.store.updateActive(func(s *State) error {
		run := s.Runs[r.PathValue("id")]
		if run == nil || !actor.allowsWorkflow(run.Definition.Name) {
			return problem(404, "execução ativa não encontrada")
		}
		task := last(run, ref)
		if task == nil || task.ID != request.AttemptID || !a.canExternallySkip(actor, run, ref, task) {
			return problem(409, "a etapa mudou ou não pode ser ignorada")
		}
		now := time.Now().UTC()
		s.cancelChildren(task, now)
		task.finish("SKIPPED", request.Output, "etapa ignorada por operador", now)
		run.note(now, ref+" · ignorada por operador · "+request.Reason)
		s.advance(run, now)
		s.audit(actor, "task.skip", "task", task.ID, run.ID)
		return nil
	})
	if err != nil {
		return err
	}
	respond(w, 204, nil)
	return nil
}
