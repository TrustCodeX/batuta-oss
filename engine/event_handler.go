package main

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"
)

type EventHandler struct {
	Environment string        `json:"environment,omitempty"`
	Name        string        `json:"name"`
	Event       string        `json:"event"`
	Active      bool          `json:"active"`
	Condition   string        `json:"condition,omitempty"`
	Evaluator   string        `json:"evaluatorType,omitempty"`
	Actions     []EventAction `json:"actions"`
}

type EventAction struct {
	Action   string `json:"action"`
	Start    Object `json:"start_workflow,omitempty"`
	Complete Object `json:"complete_task,omitempty"`
	Fail     Object `json:"fail_task,omitempty"`
}

type EventExecution struct {
	ID      string    `json:"id"`
	EventID string    `json:"eventId"`
	Handler string    `json:"handler"`
	Action  int       `json:"actionIndex"`
	Status  string    `json:"status"`
	Message string    `json:"message,omitempty"`
	RunID   string    `json:"runId,omitempty"`
	At      time.Time `json:"at"`
}

func (a *api) eventHandlers(w http.ResponseWriter, r *http.Request) error {
	if r.Method == http.MethodGet {
		return a.show(w, func(s *State) any {
			target := r.PathValue("event")
			activeOnly := target != "" && r.URL.Query().Get("activeOnly") != "false"
			items := []EventHandler{}
			for _, handler := range s.EventHandlers {
				if (target == "" || handler.Event == target) && (!activeOnly || handler.Active) {
					items = append(items, handler)
				}
			}
			sort.Slice(items, func(i, j int) bool { return items[i].Name < items[j].Name })
			return items
		})
	}
	var handler EventHandler
	if err := decode(w, r, &handler); err != nil {
		return err
	}
	if !validEnvironment(handler.Environment) || !validName.MatchString(handler.Name) || !validEventName.MatchString(handler.Event) ||
		len(handler.Actions) < 1 || len(handler.Actions) > 20 || len(handler.Condition) > expressionLimit ||
		(handler.Evaluator != "" && handler.Evaluator != "javascript") {
		return problem(400, "handler de evento inválido")
	}
	for _, action := range handler.Actions {
		switch {
		case action.Action == "start_workflow" && action.Start != nil:
		case action.Action == "complete_task" && action.Complete != nil:
		case action.Action == "fail_task" && action.Fail != nil:
		default:
			return problem(400, "ação do handler desconhecida ou sem configuração")
		}
	}
	if err := a.store.updateActive(func(s *State) error {
		if _, ok := s.EventHandlers[handler.Name]; ok && r.Method == http.MethodPost {
			return problem(409, "handler já cadastrado")
		}
		s.EventHandlers[handler.Name] = handler
		s.audit(authenticatedPrincipal(r), "event-handler.save", "event-handler", handler.Name, "")
		return nil
	}); err != nil {
		return err
	}
	respond(w, 200, nil)
	return nil
}

func (a *api) deleteEventHandler(w http.ResponseWriter, r *http.Request) error {
	if err := a.store.updateActive(func(s *State) error { delete(s.EventHandlers, r.PathValue("name")); return nil }); err != nil {
		return err
	}
	respond(w, 200, nil)
	return nil
}

func (a *api) eventExecutions(w http.ResponseWriter, r *http.Request) error {
	handler, id := r.URL.Query().Get("handler"), r.URL.Query().Get("eventId")
	return a.show(w, func(s *State) any {
		items := matchingEventExecutions(s, handler, id, "")
		return items[:min(len(items), 200)]
	})
}

func (s *State) applyEventHandlers(event Event, origin *Run, now time.Time) {
	var handlers []EventHandler
	for _, handler := range s.EventHandlers {
		if !handler.Active || integrationEnvironment(handler.Environment) != integrationEnvironment(event.Environment) {
			continue
		}
		if handler.Event == event.Name || handler.Event == "conductor:"+event.Name ||
			(origin != nil && handler.Event == "conductor:"+origin.Definition.Name+":"+event.Name) {
			handlers = append(handlers, handler)
		}
	}
	sort.Slice(handlers, func(i, j int) bool { return handlers[i].Name < handlers[j].Name })
	payload := cloneObject(event.Payload)
	payload["eventId"] = event.ID
	if origin != nil {
		payload["workflowInstanceId"] = origin.ID
	}
	for _, handler := range handlers {
		status, message := "COMPLETED", ""
		if handler.Condition != "" {
			result, err := evaluateJS(handler.Condition, payload)
			if err != nil {
				status, message = "FAILED", err.Error()
			} else if enabled, ok := result.(bool); !ok {
				status, message = "FAILED", "condição precisa retornar booleano"
			} else if !enabled {
				status = "SKIPPED"
			}
		}
		for i, action := range handler.Actions {
			record := EventExecution{ID: fingerprint([]any{event.ID, handler.Name, i}), EventID: event.ID,
				Handler: handler.Name, Action: i, Status: status, Message: message, At: now}
			if record.Status == "COMPLETED" {
				var err error
				record.RunID, err = s.applyEventAction(action, payload, event, origin, now)
				if err != nil {
					record.Status, record.Message = "FAILED", err.Error()
				}
			}
			s.EventExecutions[record.ID] = record
		}
	}
}

func (s *State) applyEventAction(action EventAction, payload Object, event Event, origin *Run, now time.Time) (string, error) {
	if action.Action == "start_workflow" {
		config := resolve(action.Start, payload).(Object)
		name, _ := config["name"].(string)
		version, _ := asNumber(config["version"])
		d, ok := s.definitionIn(name, int(version), event.Environment, false)
		if !ok || origin != nil && !s.allowedChild(origin, d) {
			return "", fmt.Errorf("workflow %q não pode ser iniciado pelo evento", name)
		}
		input, _ := config["input"].(Object)
		if input == nil {
			input = Object{}
		}
		if err := schemaViolation(d.InputSchema, input); err != nil {
			return "", err
		}
		correlation, _ := config["correlationId"].(string)
		if correlation == "" {
			correlation = event.Correlation
		}
		request := startRequest{Correlation: correlation}
		if err := request.validate(); err != nil {
			return "", err
		}
		run := s.start(d, input, correlation, event.Origin, "", now)
		run.TriggerEvent = event.ID
		return run.ID, nil
	}
	config := action.Complete
	targetStatus := "COMPLETED"
	if action.Action == "fail_task" {
		config = action.Fail
		targetStatus = "FAILED"
	}
	values := resolve(config, payload).(Object)
	taskID, _ := values["taskId"].(string)
	runID, _ := values["workflowId"].(string)
	ref, _ := values["taskRefName"].(string)
	var run *Run
	var task *Task
	var step Step
	if taskID != "" {
		run, task, step = s.findTask(taskID)
	} else if run = s.Runs[runID]; run != nil {
		task = last(run, ref)
		if task != nil {
			_, _, step = s.findTask(task.ID)
		}
	}
	if task == nil || run == nil || integrationEnvironment(run.Definition.Environment) != integrationEnvironment(event.Environment) || (runID != "" && runID != run.ID) {
		return "", fmt.Errorf("tarefa alvo não encontrada")
	}
	output, _ := values["output"].(Object)
	if output == nil {
		output = cloneObject(values)
		for _, field := range []string{"taskId", "workflowId", "taskRefName", "reasonForIncompletion"} {
			delete(output, field)
		}
	}
	reason, _ := values["reasonForIncompletion"].(string)
	if err := s.signalTask(run, task, step, targetStatus, output, reason, now); err != nil {
		return run.ID, err
	}
	return run.ID, nil
}

func signalEligible(t *Task, now time.Time) bool {
	return t != nil && t.Status == "WAITING" && (t.Deadline == nil || now.Before(*t.Deadline))
}

func (s *State) signalTask(run *Run, t *Task, step Step, target string, output Object, reason string, now time.Time) error {
	if t != nil && t.Approval != nil {
		return problem(403, "decisão reservada à extensão")
	}
	if run.Status != "RUNNING" || !signalEligible(t, now) {
		return problem(409, "tarefa não está aguardando um sinal")
	}
	switch target {
	case "COMPLETED":
		if err := schemaViolation(step.OutputSchema, output); err != nil {
			return problem(400, err.Error())
		}
		t.finish("COMPLETED", output, "", now)
		run.note(now, t.Ref+" · concluída por sinal")
	case "FAILED", "FAILED_WITH_TERMINAL_ERROR":
		if strings.TrimSpace(reason) == "" {
			reason = "falha informada por sinal"
		}
		if target == "FAILED" {
			s.fail(run, t, step, "FAILED", reason, now)
		} else {
			t.finish("FAILED", output, reason, now)
			run.note(now, t.Ref+" · falha terminal")
		}
	default:
		return problem(400, "status de sinal inválido")
	}
	// The scheduler advances on the next pass, outside event dispatch recursion.
	return nil
}

func (a *api) conductorSignal(w http.ResponseWriter, r *http.Request) error {
	var output Object
	if err := decode(w, r, &output); err != nil {
		return err
	}
	var run *Run
	err := a.store.update(func(s *State) error {
		run = s.Runs[r.PathValue("id")]
		if run == nil {
			return problem(404, "workflow não encontrado")
		}
		now := time.Now().UTC()
		var task *Task
		var step Step
		for _, spec := range run.Definition.Steps {
			if spec.Type != "HUMAN" && spec.Type != "YIELD" && spec.Type != "EVENT" && !spec.AsyncComplete {
				continue
			}
			if candidate := last(run, spec.ID); signalEligible(candidate, now) {
				if task != nil {
					return problem(409, "mais de uma tarefa aguarda sinal; informe um taskId")
				}
				task, step = candidate, spec
			}
		}
		if task == nil {
			return problem(409, "nenhuma tarefa aguarda sinal")
		}
		if err := s.signalTask(run, task, step, r.PathValue("status"), output, "", now); err != nil {
			return err
		}
		s.advance(run, now)
		return nil
	})
	if err != nil {
		return err
	}
	respond(w, 200, compatibleRun(run, true))
	return nil
}
