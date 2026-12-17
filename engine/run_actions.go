package main

import (
	"encoding/json"
	"net/http"
	"sort"
	"strconv"
	"time"
)

// Omitted fields inherit the original values. Empty objects, zero and an empty
// correlation are explicit replacements and must survive replay fingerprinting.
type restartRequest struct {
	CancelCurrent bool              `json:"cancelCurrent"`
	Input         Object            `json:"input"`
	Correlation   *string           `json:"correlationId"`
	Priority      *int              `json:"priority"`
	Domains       map[string]string `json:"taskToDomain"`
}

// Reject explicit nulls before canceling. Decoding directly into Go fields
// would silently treat them as omitted parameters or empty domain names.
func decodeRestart(w http.ResponseWriter, r *http.Request) (*restartRequest, error) {
	var fields map[string]json.RawMessage
	if err := decode(w, r, &fields); err != nil {
		return nil, err
	}
	if fields == nil {
		return nil, problem(400, "envie um objeto com os parâmetros de reinício")
	}
	if len(fields) == 0 {
		return nil, nil // Same replay receipt as a bodyless restart.
	}
	var request restartRequest
	var domains map[string]*string
	values := map[string]any{
		"input": &request.Input, "correlationId": &request.Correlation, "priority": &request.Priority,
		"taskToDomain": &domains, "cancelCurrent": &request.CancelCurrent,
	}
	for field, raw := range fields {
		dest := values[field]
		if dest == nil || string(raw) == "null" || json.Unmarshal(raw, dest) != nil {
			return nil, problem(400, "parâmetro de reinício inválido: "+field)
		}
	}
	if domains != nil {
		request.Domains = make(map[string]string, len(domains))
		for queue, domain := range domains {
			if domain == nil {
				return nil, problem(400, "domínio inválido")
			}
			request.Domains[queue] = *domain
		}
	}
	return &request, nil
}

func (s *State) restart(previous *Run, request restartRequest, now time.Time) (*Run, error) {
	if previous.Definition.Restartable != nil && !*previous.Definition.Restartable {
		return nil, problem(409, "a definição não permite reiniciar a execução")
	}
	if request.CancelCurrent && final(previous.Status) {
		return nil, problem(409, "a execução já foi encerrada. Atualize a página antes de reiniciar")
	}
	if !request.CancelCurrent && !final(previous.Status) {
		return nil, problem(409, "para reiniciar, confirme o cancelamento da execução atual")
	}
	params := startRequest{Input: previous.Input, Correlation: previous.Correlation, Priority: previous.Priority, Domains: previous.Domains}
	if request.Input != nil {
		params.Input = request.Input
	}
	if request.Correlation != nil {
		params.Correlation = *request.Correlation
	}
	if request.Priority != nil {
		params.Priority = *request.Priority
	}
	if request.Domains != nil {
		params.Domains = request.Domains
	}
	if err := params.validate(); err != nil {
		return nil, err
	}
	if err := schemaViolation(previous.Definition.InputSchema, params.Input); err != nil {
		return nil, problem(400, err.Error())
	}
	if request.CancelCurrent {
		s.finish(previous, "CANCELED", now)
	}
	next := s.start(previous.Definition, params.Input, params.Correlation, "", previous.ID, now)
	next.Priority, next.Domains = params.Priority, params.Domains
	s.advance(next, now)
	return next, nil
}

type rerunRequest struct {
	WorkflowID  string `json:"reRunFromWorkflowId,omitempty"`
	TaskID      string `json:"reRunFromTaskId,omitempty"`
	Ref         string `json:"taskReferenceName,omitempty"`
	Input       Object `json:"workflowInput,omitempty"`
	TaskInput   Object `json:"taskInput,omitempty"`
	Correlation string `json:"correlationId,omitempty"`
}

func (a *api) rerun(w http.ResponseWriter, r *http.Request) error {
	var request rerunRequest
	if err := decode(w, r, &request); err != nil {
		return err
	}
	id := r.PathValue("id")
	if (request.WorkflowID != "" && request.WorkflowID != id) || len(request.Correlation) > 200 {
		return problem(400, "workflow ou correlação inválidos")
	}
	replay, err := newRunReplay(r, "rerun", id, request)
	if err != nil {
		return err
	}
	var result *Run
	status := 201
	err = a.store.update(func(s *State) error {
		var err error
		result, err = s.replayRun(replay)
		if result != nil || err != nil {
			status = 200
			return err
		}
		previous := s.Runs[id]
		if previous == nil {
			return problem(404, "execução não encontrada")
		}
		if !final(previous.Status) {
			return problem(409, "reexecução exige execução encerrada")
		}
		if previous.Definition.Restartable != nil && !*previous.Definition.Restartable {
			return problem(409, "a definição não permite reexecução")
		}
		if request.TaskID != "" {
			source, task, _ := s.findTask(request.TaskID)
			if task == nil || source.ID != id || (request.Ref != "" && request.Ref != task.Ref) {
				return problem(404, "tarefa de origem não encontrada")
			}
			request.Ref = task.Ref
		}
		steps := map[string]Step{}
		for _, step := range previous.Definition.Steps {
			steps[step.ID] = step
		}
		if request.Ref != "" && steps[request.Ref].ID == "" {
			return problem(404, "referência de etapa não encontrada")
		}
		input := previous.Input
		if request.Input != nil {
			input = request.Input
		}
		if err := schemaViolation(previous.Definition.InputSchema, input); err != nil {
			return problem(400, err.Error())
		}
		correlation := previous.Correlation
		if request.Correlation != "" {
			correlation = request.Correlation
		}
		now := time.Now().UTC()
		result = s.start(previous.Definition, input, correlation, "", previous.ID, now)
		if request.TaskInput != nil && request.Ref != "" {
			result.Overrides = map[string]Object{request.Ref: request.TaskInput}
		}
		if request.Ref != "" && fingerprint(input) == fingerprint(previous.Input) {
			ancestors := map[string]bool{}
			var visit func(string)
			visit = func(ref string) {
				for _, dependencies := range [][]string{steps[ref].After, steps[ref].AfterAny} {
					for _, dep := range dependencies {
						if !ancestors[dep] {
							ancestors[dep] = true
							visit(dep)
						}
					}
				}
			}
			visit(request.Ref)
			copyCompleted(result, previous, ancestors, now)
		}
		s.advance(result, now)
		s.rememberRun(replay, result)
		s.audit(authenticatedPrincipal(r), "run.rerun", "run", previous.ID, result.ID)
		return nil
	})
	if err != nil {
		return err
	}
	if r.URL.Path == "/api/workflow/"+id+"/rerun" {
		respond(w, 200, result.ID)
	} else {
		respond(w, status, result)
	}
	return nil
}

func copyCompleted(next, previous *Run, permitted map[string]bool, now time.Time) {
	copied := map[string]bool{}
	for pass := 0; pass < len(previous.Definition.Steps); pass++ {
		changed := false
		for _, step := range previous.Definition.Steps {
			before := last(previous, step.ID)
			if (permitted != nil && !permitted[step.ID]) || copied[step.ID] || before == nil ||
				(before.Status != "COMPLETED" && before.Status != "SKIPPED") ||
				step.Type == "HUMAN" || step.Type == "WAIT_SIGNAL" || step.Type == "DO_WHILE" || step.Type == "FORK_JOIN_DYNAMIC" {
				continue
			}
			ready := true
			for _, dependencies := range [][]string{step.After, step.AfterAny} {
				for _, dep := range dependencies {
					if !copied[dep] {
						ready = false
					}
				}
			}
			if !ready {
				continue
			}
			copied[step.ID], changed = true, true
			task := next.add(step, now, now)
			task.Input = before.Input
			task.finish(before.Status, before.Output, "resultado reaproveitado de "+previous.ID, now)
			if step.Type == "SET_VARIABLE" && before.Status == "COMPLETED" {
				next.setVariables(before.Output)
			}
		}
		if !changed {
			break
		}
	}
}

func (a *api) skipTask(w http.ResponseWriter, r *http.Request) error {
	var request struct {
		Input  Object `json:"taskInput"`
		Output Object `json:"taskOutput"`
	}
	if r.ContentLength != 0 {
		if err := decode(w, r, &request); err != nil {
			return err
		}
	}
	var run *Run
	err := a.store.update(func(s *State) error {
		run = s.Runs[r.PathValue("id")]
		if run == nil {
			return problem(404, "execução não encontrada")
		}
		if final(run.Status) {
			return problem(409, "execução já encerrada")
		}
		t := last(run, r.PathValue("ref"))
		if t == nil || final(t.Status) {
			return problem(409, "a etapa precisa estar pendente")
		}
		if t.Approval != nil {
			return problem(403, "decisão reservada à extensão")
		}
		if t.Type == "DECISION_JOIN" {
			return problem(409, "uma decisão conjunta não pode ser ignorada")
		}
		now := time.Now().UTC()
		s.cancelChildren(t, now)
		if request.Input != nil {
			t.Input = request.Input
		}
		t.finish("SKIPPED", request.Output, "etapa ignorada por operador", now)
		run.note(now, t.Ref+" · ignorada por operador")
		s.advance(run, now)
		s.audit(authenticatedPrincipal(r), "task.skip", "task", t.ID, run.ID)
		return nil
	})
	if err != nil {
		return err
	}
	if r.Method == http.MethodPut {
		respond(w, 204, nil)
	} else {
		respond(w, 200, run)
	}
	return nil
}

func (a *api) resetCallbacks(w http.ResponseWriter, r *http.Request) error {
	err := a.store.update(func(s *State) error {
		run := s.Runs[r.PathValue("id")]
		if run == nil {
			return problem(404, "execução não encontrada")
		}
		now := time.Now().UTC()
		changed := false
		for _, attempts := range run.Tasks {
			if t := attempts[len(attempts)-1]; externalWorkerTask(t.Type) && t.Status == "QUEUED" && t.Started != nil && t.Ready.After(now) {
				t.Ready = now
				changed = true
			}
		}
		if changed {
			run.touch(now)
			s.audit(authenticatedPrincipal(r), "run.reset-callbacks", "run", run.ID, run.ID)
		}
		s.advance(run, now)
		return nil
	})
	if err != nil {
		return err
	}
	respond(w, 204, nil)
	return nil
}

func (a *api) decide(w http.ResponseWriter, r *http.Request) error {
	if err := a.store.update(func(s *State) error {
		run := s.Runs[r.PathValue("id")]
		if run == nil {
			return problem(404, "execução não encontrada")
		}
		s.advance(run, time.Now().UTC())
		return nil
	}); err != nil {
		return err
	}
	respond(w, 204, nil)
	return nil
}

func (a *api) conductorRunning(w http.ResponseWriter, r *http.Request) error {
	v, err := optionalVersion(r)
	if err != nil {
		return err
	}
	return a.show(w, func(s *State) any {
		ids := []string{}
		for _, run := range s.Runs {
			if !final(run.Status) && run.Definition.Name == r.PathValue("name") && (v == 0 || run.Definition.Version == v) {
				ids = append(ids, run.ID)
			}
		}
		sort.Strings(ids)
		return ids
	})
}

func compatibleRun(run *Run, includeTasks bool) Object {
	view := runView(run)
	view["workflowName"], view["input"], view["output"] = run.Definition.Name, run.Input, run.Output
	if includeTasks {
		view["tasks"] = compatibleTasks(run, nil)
	}
	return view
}

func compatibleTasks(run *Run, filter map[string]bool) []Object {
	tasks := []Object{}
	for _, step := range run.Definition.Steps {
		for _, task := range run.Tasks[step.ID] {
			if len(filter) > 0 && !filter[conductorStatus(task.Status)] {
				continue
			}
			tasks = append(tasks, taskView(task, run.ID, false))
		}
	}
	return tasks
}

func (a *api) conductorRunTasks(w http.ResponseWriter, r *http.Request) error {
	filter := map[string]bool{}
	for _, status := range r.URL.Query()["status"] {
		filter[status] = true
	}
	offset, _ := strconv.Atoi(r.URL.Query().Get("start"))
	count, _ := strconv.Atoi(r.URL.Query().Get("count"))
	if count < 1 || count > 200 {
		count = 15
	}
	return a.show(w, func(s *State) any {
		run := s.Runs[r.PathValue("id")]
		if run == nil {
			return nil
		}
		tasks := compatibleTasks(run, filter)
		offset = max(0, min(offset, len(tasks)))
		return tasks[offset:min(offset+count, len(tasks))]
	})
}

func (a *api) conductorRunStatus(w http.ResponseWriter, r *http.Request) error {
	return a.show(w, func(s *State) any {
		run := s.Runs[r.PathValue("id")]
		if run == nil {
			return nil
		}
		return runView(run)
	})
}

func (a *api) conductorCorrelations(w http.ResponseWriter, r *http.Request) error {
	correlations := []string{r.PathValue("correlation")}
	if r.Method == http.MethodPost {
		if err := decode(w, r, &correlations); err != nil {
			return err
		}
	}
	if len(correlations) > 200 {
		return problem(400, "muitas correlações")
	}
	includeClosed := r.URL.Query().Get("includeClosed") == "true"
	includeTasks := r.URL.Query().Get("includeTasks") == "true"
	return a.show(w, func(s *State) any {
		hits := map[string][]Object{}
		for _, id := range correlations {
			hits[id] = []Object{}
		}
		for _, run := range s.Runs {
			_, wanted := hits[run.Correlation]
			if wanted && run.Definition.Name == r.PathValue("name") && (includeClosed || !final(run.Status)) {
				hits[run.Correlation] = append(hits[run.Correlation], compatibleRun(run, includeTasks))
			}
		}
		for id := range hits {
			sort.Slice(hits[id], func(i, j int) bool { return hits[id][i]["startTime"].(int64) > hits[id][j]["startTime"].(int64) })
		}
		if r.Method == http.MethodGet {
			return hits[correlations[0]]
		}
		return hits
	})
}

func (a *api) compatibleGet(w http.ResponseWriter, r *http.Request) error {
	first, second := r.PathValue("first"), r.PathValue("second")
	if first == "running" {
		r.SetPathValue("name", second)
		return a.conductorRunning(w, r)
	}
	r.SetPathValue("id", first)
	switch second {
	case "tasks":
		return a.conductorRunTasks(w, r)
	case "status":
		return a.conductorRunStatus(w, r)
	default:
		return problem(404, "rota de execução desconhecida")
	}
}

func (a *api) compatiblePut(w http.ResponseWriter, r *http.Request) error {
	first, second := r.PathValue("first"), r.PathValue("second")
	if first == "decide" {
		r.SetPathValue("id", second)
		return a.decide(w, r)
	}
	if second != "pause" && second != "resume" {
		return problem(404, "rota de execução desconhecida")
	}
	r.SetPathValue("id", first)
	r.SetPathValue("action", second)
	return a.conductorAction(w, r)
}
