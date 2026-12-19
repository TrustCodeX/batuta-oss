package main

import (
	"net/http"
	"time"
)

// Samples belong to the editor session. Never look up a production run by an
// ID supplied as a sample, or turn sampled tasks into work for the scheduler.
type stepSample struct {
	ID      string `json:"id"`
	Type    string `json:"type"`
	Input   Object `json:"input"`
	Output  Object `json:"output"`
	Status  string `json:"status"`
	Outcome string `json:"outcome,omitempty"`
}

type stepTestRequest struct {
	Environment string       `json:"environment,omitempty"`
	Step        Step         `json:"step"`
	Name        string       `json:"name"`
	Version     int          `json:"version"`
	Input       Object       `json:"input"`
	Variables   Object       `json:"variables"`
	Sources     []stepSample `json:"sources"`
	Loop        Object       `json:"loop"`
	Example     Object       `json:"example"`
	Dispatch    bool         `json:"dispatch"`
}

// Validate the selected draft node in isolation. Unrelated, unfinished
// branches are not part of this request. Placeholders are never executed.
func (q *stepTestRequest) validate() error {
	if !validEnvironment(q.Environment) || q.Environment == production {
		return problem(400, "teste a etapa em dev ou sandbox")
	}
	if q.Name == "" {
		q.Name = "rascunho"
	}
	if q.Version == 0 {
		q.Version = 1
	}
	if len(q.Sources) > maxWorkflowSteps || len(q.Step.After)+len(q.Step.AfterAny) > 2*maxWorkflowSteps {
		return problem(400, "muitas origens para o teste")
	}
	seen := map[string]bool{q.Step.ID: true}
	for _, source := range q.Sources {
		if !validName.MatchString(source.ID) || seen[source.ID] || !validTypes[source.Type] || (source.Status != "COMPLETED" && source.Status != "SKIPPED") {
			return problem(400, "origem de teste inválida ou duplicada: "+source.ID)
		}
		seen[source.ID] = true
	}
	d := Definition{Name: q.Name, Version: q.Version, Steps: []Step{q.Step}}
	refs := map[string]bool{}
	for _, id := range append(append([]string{}, q.Step.After...), q.Step.AfterAny...) {
		if refs[id] {
			continue
		}
		refs[id] = true
		dep := Step{ID: id, Type: "NOOP"}
		if join := q.Step.DecisionJoin; join != nil {
			if id == join.Agent {
				dep.Type, dep.Queue = "AGENT", "test"
			}
			if id == join.Human {
				dep.Type = "HUMAN"
			}
		}
		d.Steps = append(d.Steps, dep)
	}
	if err := validate(d); err != nil {
		return problem(400, err.Error())
	}
	return nil
}

func localStep(kind string) bool {
	switch kind {
	case "SET", "SET_VARIABLE", "NOOP", "TERMINATE", "INLINE", "JSON_JQ_TRANSFORM", "JSON_LOGIC", "SWITCH", "JOIN", "EXCLUSIVE_JOIN", "DECISION_JOIN", "WAIT":
		return true
	}
	return false
}

func (q *stepTestRequest) pin(s *State) error {
	steps := []Step{q.Step}
	if err := s.pinStepSchemas(steps, q.Environment); err != nil {
		return problem(400, err.Error())
	}
	q.Step = steps[0]
	return nil
}

func (q *stepTestRequest) prepare(now time.Time) (*Run, *Task, error) {
	step := q.Step
	// No automatic repeat, delay, failure workflow or downstream nodes.
	step.Retries, step.StartDelay, step.Optional = 0, 0, false
	tmp := emptyState()
	run := tmp.start(Definition{Environment: q.Environment, Name: q.Name, Version: q.Version, Variables: q.Variables, Steps: []Step{step}}, q.Input, "teste", "", "", now)
	run.Scope = Object{"loop": q.Loop}
	for i, source := range q.Sources {
		end := now.Add(time.Duration(i-len(q.Sources)) * time.Nanosecond)
		task := &Task{ID: newID(), Ref: source.ID, Type: source.Type, Status: source.Status, Input: source.Input, Output: source.Output, Ended: &end}
		if source.Type == "SET_VARIABLE" && source.Status == "COMPLETED" {
			run.setVariables(source.Output)
		}
		if source.Type == "HUMAN" || source.Type == "AGENT" {
			kind := "human"
			if source.Type == "AGENT" {
				kind = "agent"
			}
			outcome := source.Outcome
			if outcome == "" {
				outcome, _ = source.Output["decision"].(string)
			}
			if validDecisionOutcome(kind, outcome) {
				task.Decision = &Decision{Kind: kind, Outcome: outcome, Actor: "test"}
			}
		}
		run.Tasks[source.ID] = []*Task{task}
	}
	if (step.Type == "JOIN" || step.Type == "EXCLUSIVE_JOIN" || step.Type == "DECISION_JOIN") && !readyToStart(run, &step) {
		return nil, nil, problem(400, "teste as etapas que alimentam esta junção antes de continuar")
	}
	var missing string
	resolved := resolveWith(step.Input, func(path string) (any, bool) {
		v, ok := run.resolvePath(path)
		if !ok && missing == "" {
			missing = path
		}
		return v, ok
	}).(Object)
	task := run.addResolved(step, resolved, now, now)
	if !step.enabled(run.resolvePath) {
		task.finish("SKIPPED", nil, "Condição não atendida.", now)
	} else if missing != "" {
		task.finish("FAILED", nil, "Campo indisponível: "+missing+". Confira os dados ou teste a etapa de origem.", now)
	} else if err := schemaViolation(step.InputSchema, task.Input); err != nil {
		task.finish("FAILED", nil, err.Error(), now)
	} else if q.Example != nil {
		if err := schemaViolation(step.OutputSchema, q.Example); err != nil {
			return nil, nil, problem(400, err.Error())
		}
		task.finish("COMPLETED", q.Example, "", now)
	} else if localStep(step.Type) {
		tmp.advanceTask(run, task, step, now)
		if step.Type == "WAIT" && task.Status == "WAITING" {
			tmp.advanceTask(run, task, step, waitReady(task, step))
		}
		if task.Status == "COMPLETED" {
			if err := schemaViolation(step.OutputSchema, task.Output); err != nil {
				task.finish("FAILED", nil, err.Error(), now)
			}
		}
	}
	return run, task, nil
}

func (a *api) testStep(w http.ResponseWriter, r *http.Request) error {
	actor := authenticatedPrincipal(r)
	if actor.Role != "admin" && actor.Role != "developer" {
		return problem(403, "operação exige acesso administrativo")
	}
	var q stepTestRequest
	if err := decodeBounded(w, r, &q, workflowDefinitionBodyLimit); err != nil {
		return err
	}
	if err := actor.checkDevelopment(q.Environment); err != nil {
		return err
	}
	if err := q.validate(); err != nil {
		return err
	}
	if !q.Dispatch {
		// Plain transformations need no access to the registry.
		if step := q.Step; step.InputSchema != nil || step.OutputSchema != nil || step.Extension != nil || step.Loop != nil {
			var pinErr error
			if err := a.store.readValidation(r.Context(), func(s *State) { pinErr = q.pin(s) }); err != nil {
				return err
			}
			if pinErr != nil {
				return pinErr
			}
		}
		_, t, err := q.prepare(time.Now().UTC())
		if err != nil {
			return err
		}
		status := t.Status
		if !final(status) {
			status = "CONFIRM"
		}
		respond(w, 200, Object{"status": status, "input": t.Input, "output": t.Output, "error": t.Error, "example": q.Example != nil, "queue": t.Queue})
		return nil
	}
	if q.Example != nil || localStep(q.Step.Type) {
		return problem(400, "esta etapa não requer envio externo")
	}
	replay, err := newRunReplay(r, "step-test", actor.Method+"/"+actor.Subject, q)
	if err != nil {
		return err
	}
	if replay.key == "" {
		return problem(400, "informe Idempotency-Key para executar a ação real")
	}
	var run *Run
	err = a.store.updateRunAction(func(s *State, lookup runLookup) error {
		var err error
		run, err = s.replayRunWith(replay, lookup)
		if err != nil || run != nil {
			return err
		}
		if q.Environment == "" && s.managedWorkflow(q.Name) {
			return problem(409, "indique o ambiente de teste")
		}
		if err := q.pin(s); err != nil {
			return err
		}
		now := time.Now().UTC()
		var task *Task
		run, task, err = q.prepare(now)
		if err != nil {
			return err
		}
		if final(task.Status) {
			return problem(400, task.Error)
		}
		step := &run.Definition.Steps[0]
		step.After, step.AfterAny, step.When, step.Require = nil, nil, nil, nil
		restartable := false
		run.Definition.Name = "step-test-" + run.ID
		run.Definition.Description = "Teste de " + q.Name + " · " + step.ID
		run.Definition.Restartable = &restartable
		run.Definition.Timeout = 900
		run.Definition.Output = Object{"result": "${tasks." + step.ID + ".output}"}
		run.Implicit = true
		run.Tasks = map[string][]*Task{step.ID: {task}}
		s.Runs[run.ID] = run
		s.advance(run, now)
		s.rememberRun(replay, run)
		s.audit(actor, "step.test", "run", run.ID, run.ID)
		return nil
	})
	if err != nil {
		return err
	}
	respond(w, 200, Object{"runId": run.ID, "input": last(run, q.Step.ID).Input})
	return nil
}
