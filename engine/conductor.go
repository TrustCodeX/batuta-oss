package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

type conductorDefinition struct {
	Environment     string          `json:"environment,omitempty"`
	InputSchema     *SchemaSpec     `json:"inputSchema"`
	OutputSchema    *SchemaSpec     `json:"outputSchema"`
	EnforceSchema   *bool           `json:"enforceSchema"`
	Name            string          `json:"name"`
	Variables       Object          `json:"variables"`
	Version         int             `json:"version"`
	Description     string          `json:"description"`
	Tasks           []conductorStep `json:"tasks"`
	Output          Object          `json:"outputParameters"`
	Restartable     *bool           `json:"restartable"`
	FailureWorkflow string          `json:"failureWorkflow"`
	Timeout         int             `json:"timeoutSeconds"`
}

type conductorStep struct {
	AsyncComplete    bool                       `json:"asyncComplete"`
	LoopCondition    string                     `json:"loopCondition"`
	LoopOver         []conductorStep            `json:"loopOver"`
	Items            json.RawMessage            `json:"items"`
	ForkTasksKey     string                     `json:"dynamicForkTasksParam"`
	ForkInputsKey    string                     `json:"dynamicForkTasksInputParamName"`
	DefaultExclusive string                     `json:"defaultExclusiveJoinTask"`
	StartDelay       int                        `json:"startDelay"`
	Evaluator        string                     `json:"evaluatorType"`
	Expression       string                     `json:"expression"`
	CaseValueParam   string                     `json:"caseValueParam"`
	Cases            map[string][]conductorStep `json:"decisionCases"`
	Default          []conductorStep            `json:"defaultCase"`
	DynamicName      string                     `json:"dynamicTaskNameParam"`
	InlinePolicy     *taskDefinition            `json:"taskDefinition"`
	Name             string                     `json:"name"`
	Ref              string                     `json:"taskReferenceName"`
	Type             string                     `json:"type"`
	Input            Object                     `json:"inputParameters"`
	Optional         bool                       `json:"optional"`
	Fork             [][]conductorStep          `json:"forkTasks"`
	Join             []string                   `json:"joinOn"`
	Child            struct {
		Name    string `json:"name"`
		Version int    `json:"version"`
	} `json:"subWorkflowParam"`
}

type taskDefinition struct {
	InputSchema     *SchemaSpec `json:"inputSchema,omitempty"`
	OutputSchema    *SchemaSpec `json:"outputSchema,omitempty"`
	EnforceSchema   *bool       `json:"enforceSchema,omitempty"`
	ResponseTimeout int         `json:"responseTimeoutSeconds,omitempty"`
	PollTimeout     int         `json:"pollTimeoutSeconds,omitempty"`
	TotalTimeout    int         `json:"totalTimeoutSeconds,omitempty"`
	TimeoutPolicy   string      `json:"timeoutPolicy,omitempty"`
	RetryScale      int         `json:"backoffScaleFactor,omitempty"`
	MaxRetryDelay   int         `json:"maxRetryDelaySeconds,omitempty"`
	InputTemplate   Object      `json:"inputTemplate,omitempty"`
	Concurrent      int         `json:"concurrentExecLimit,omitempty"`
	RateLimit       int         `json:"rateLimitPerFrequency,omitempty"`
	RateWindow      int         `json:"rateLimitFrequencyInSeconds,omitempty"`
	Name            string      `json:"name"`
	Description     string      `json:"description,omitempty"`
	RetryCount      int         `json:"retryCount,omitempty"`
	RetryDelay      int         `json:"retryDelaySeconds,omitempty"`
	RetryLogic      string      `json:"retryLogic,omitempty"`
	Timeout         int         `json:"timeoutSeconds,omitempty"`
}

func importConductor(src conductorDefinition, policies map[string]taskDefinition) (Definition, error) {
	d := Definition{Environment: src.Environment, Name: src.Name, Version: src.Version, Description: src.Description, Output: src.Output, Restartable: src.Restartable, FailureWorkflow: src.FailureWorkflow, Timeout: src.Timeout, Variables: src.Variables, InputSchema: src.InputSchema, OutputSchema: src.OutputSchema, EnforceSchema: src.EnforceSchema}
	if d.EnforceSchema == nil {
		enforce := false
		d.EnforceSchema = &enforce
	}
	if d.Version == 0 {
		d.Version = 1
	}
	var flatten func([]conductorStep, []string, []Condition) ([]string, error)
	flatten = func(tasks []conductorStep, deps []string, guards []Condition) ([]string, error) {
		for _, task := range tasks {
			step := Step{ID: task.Ref, Type: task.Type, Input: task.Input, After: deps, Optional: task.Optional, Require: guards, StartDelay: task.StartDelay, AsyncComplete: task.AsyncComplete}
			switch task.Type {
			case "SIMPLE":
				step.Type, step.Queue = "WORKER", task.Name
				p := policies[task.Name]
				if task.InlinePolicy != nil {
					p = *task.InlinePolicy
				}
				step.Retries, step.RetryDelay, step.Timeout = p.RetryCount, p.RetryDelay, p.Timeout
				step.ResponseTimeout, step.PollTimeout, step.TotalTimeout = p.ResponseTimeout, p.PollTimeout, p.TotalTimeout
				step.TimeoutPolicy, step.RetryScale, step.MaxRetryDelay = p.TimeoutPolicy, p.RetryScale, p.MaxRetryDelay
				switch p.RetryLogic {
				case "EXPONENTIAL_BACKOFF":
					step.RetryBackoff = "exponential"
				case "LINEAR_BACKOFF":
					step.RetryBackoff = "linear"
				}
				if p.EnforceSchema != nil && *p.EnforceSchema {
					step.InputSchema, step.OutputSchema = p.InputSchema, p.OutputSchema
				}
				if len(p.InputTemplate) > 0 {
					step.Input = cloneObject(p.InputTemplate)
					for key, val := range task.Input {
						step.Input[key] = val
					}
				}
			case "FORK_JOIN":
				step.Type = "SET"
				d.Steps = append(d.Steps, step)
				ends := []string{step.ID}
				for _, branch := range task.Fork {
					leaves, err := flatten(branch, []string{step.ID}, guards)
					if err != nil {
						return nil, err
					}
					ends = append(ends, leaves...)
				}
				deps = ends
				continue
			case "SWITCH", "DECISION":
				step.Type = "SWITCH"
				evaluator, expression := task.Evaluator, task.Expression
				if task.Type == "DECISION" {
					evaluator, expression = "value-param", task.CaseValueParam
				}
				if evaluator == "" {
					evaluator = "value-param"
				}
				if evaluator == "value-param" {
					if _, ok := task.Input[expression]; !ok {
						return nil, fmt.Errorf("%s: parâmetro do switch %q ausente", task.Ref, expression)
					}
				}
				keys := make([]string, 0, len(task.Cases))
				for key := range task.Cases {
					keys = append(keys, key)
				}
				sort.Strings(keys)
				step.Selector = &Selector{Evaluator: evaluator, Expression: expression, Cases: keys}
				d.Steps = append(d.Steps, step)
				ends := []string{step.ID}
				// Each step in a branch carries its condition, including steps in nested forks.
				for i := -1; i < len(keys); i++ {
					branch := task.Default
					if i >= 0 {
						branch = task.Cases[keys[i]]
					}
					require := append(append([]Condition(nil), guards...), Condition{Path: step.ID + ".output.branch", Equals: i})
					leaves, err := flatten(branch, []string{step.ID}, require)
					if err != nil {
						return nil, err
					}
					ends = append(ends, leaves...)
				}
				deps = ends
				continue
			case "DYNAMIC":
				value, ok := task.Input[task.DynamicName]
				if !ok || task.DynamicName == "" {
					return nil, fmt.Errorf("%s: dynamicTaskNameParam ausente nas entradas", task.Ref)
				}
				step.Input = Object{}
				for k, v := range task.Input {
					step.Input[k] = v
				}
				step.Input["taskName"] = value
			case "DO_WHILE":
				outer := d.Steps
				d.Steps = nil
				if _, err := flatten(task.LoopOver, nil, nil); err != nil {
					return nil, err
				}
				step.Loop = &LoopConfig{Body: d.Steps, Condition: task.LoopCondition}
				d.Steps = outer
				if len(task.Items) > 0 {
					var items any
					if err := json.Unmarshal(task.Items, &items); err != nil {
						return nil, err
					}
					step.Input = cloneObject(task.Input)
					step.Input["items"] = items
				}
			case "FORK_JOIN_DYNAMIC":
				step.Fanout = &FanoutConfig{TasksKey: task.ForkTasksKey, InputsKey: task.ForkInputsKey}
			case "JOIN":
				step.MergeOutputs = true
				if len(task.Join) > 0 {
					step.After = task.Join
				}
			case "EXCLUSIVE_JOIN":
				step.MergeOutputs = true
				step.AfterAny = task.Join
				if len(step.AfterAny) == 0 && task.DefaultExclusive != "" {
					step.AfterAny = []string{task.DefaultExclusive}
				}
				step.After = nil
			case "SUB_WORKFLOW":
				step.Workflow, step.Version = task.Child.Name, task.Child.Version
			case "WAIT":
				_, duration := task.Input["duration"]
				_, until := task.Input["until"]
				if !duration && !until {
					step.Type = "HUMAN"
				}
			case "TERMINATE":
				step.Input = Object{"status": task.Input["terminationStatus"], "output": task.Input["workflowOutput"]}
			case "EVENT":
				step.Type = "PUBLISH_EVENT"
			case "SET_VARIABLE", "HUMAN", "NOOP", "INLINE", "JSON_JQ_TRANSFORM", "HTTP", "KAFKA_PUBLISH", "YIELD":
			case "START_WORKFLOW":
				if child, ok := task.Input["startWorkflow"].(Object); ok {
					step.Input = child
				}
			default:
				return nil, fmt.Errorf("%s: tipo Conductor %s sem conversão", task.Ref, task.Type)
			}
			d.Steps = append(d.Steps, step)
			deps = []string{step.ID}
		}
		return deps, nil
	}
	if _, err := flatten(src.Tasks, nil, nil); err != nil {
		return d, err
	}
	return d, validate(d)
}

func (a *api) conductorImport(w http.ResponseWriter, r *http.Request) error {
	var raw Object
	if err := decode(w, r, &raw); err != nil {
		return err
	}
	data, _ := json.Marshal(raw)
	var source conductorDefinition
	if err := json.Unmarshal(data, &source); err != nil {
		return problem(400, err.Error())
	}
	if err := authenticatedPrincipal(r).checkDevelopment(source.Environment); err != nil {
		return err
	}
	var result Definition
	err := a.store.updateExecution(func(s *State) error {
		d, err := importConductor(source, s.TaskDefinitions)
		if err != nil {
			return problem(400, err.Error())
		}
		if err := s.preparePublication(&d); err != nil {
			return problem(400, err.Error())
		}
		result = d
		if r.URL.Query().Get("preview") == "true" {
			return nil
		}
		if s.Definitions[d.Name] == nil {
			s.Definitions[d.Name] = map[int]Definition{}
		}
		if s.Conductor[d.Name] == nil {
			s.Conductor[d.Name] = map[int]json.RawMessage{}
		}
		if _, exists := s.Definitions[d.Name][d.Version]; exists || s.DeletedDefinitions[d.Name][d.Version] {
			return problem(409, "versão já publicada")
		}
		if d.Environment != "" {
			raw["environment"] = d.Environment
			data, _ = json.Marshal(raw)
		}
		s.Definitions[d.Name][d.Version], s.Conductor[d.Name][d.Version] = d, data
		s.audit(authenticatedPrincipal(r), "workflow.import", "workflow", fmt.Sprintf("%s/%d", d.Name, d.Version), "")
		return nil
	})
	if err != nil {
		return err
	}
	status := 201
	if r.URL.Query().Get("preview") == "true" {
		status = 200
	}
	respond(w, status, result)
	return nil
}

func (a *api) conductorMetadata(w http.ResponseWriter, r *http.Request) error {
	if !authenticatedPrincipal(r).allowsWorkflow(r.PathValue("name")) {
		return problem(404, "workflow ativo não encontrado")
	}
	v, err := optionalVersion(r)
	if err != nil {
		return err
	}
	return a.showActive(w, func(s *State) any {
		d, ok := s.definition(r.PathValue("name"), v, false)
		if !ok || !authenticatedPrincipal(r).allowsDefinition(d) {
			return nil
		}
		if raw, ok := s.Conductor[d.Name][d.Version]; ok {
			return raw
		}
		return conductorDefView(d)
	})
}

func conductorDefView(d Definition) Object {
	tasks := make([]Object, 0, len(d.Steps))
	for _, step := range d.Steps {
		kind, name := step.Type, step.ID
		if kind == "WORKER" {
			kind, name = "SIMPLE", step.Queue
		}
		tasks = append(tasks, Object{"name": name, "type": kind, "taskReferenceName": step.ID, "inputParameters": step.Input, "optional": step.Optional})
	}
	view := Object{"name": d.Name, "version": d.Version, "description": d.Description, "tasks": tasks, "outputParameters": d.Output, "failureWorkflow": d.FailureWorkflow}
	if d.Environment != "" {
		view["environment"] = d.Environment
	}
	return view
}

func (a *api) conductorTaskDefs(w http.ResponseWriter, r *http.Request) error {
	if r.Method == http.MethodGet {
		return a.showActive(w, func(s *State) any {
			defs := []taskDefinition{}
			for _, d := range s.TaskDefinitions {
				defs = append(defs, d)
			}
			sort.Slice(defs, func(i, j int) bool { return defs[i].Name < defs[j].Name })
			return defs
		})
	}
	var raw []Object
	if err := decode(w, r, &raw); err != nil {
		return err
	}
	data, _ := json.Marshal(raw)
	var defs []taskDefinition
	if err := json.Unmarshal(data, &defs); err != nil {
		return problem(400, err.Error())
	}
	for _, d := range defs {
		if err := validateTaskDefinition(d); err != nil {
			return err
		}
	}
	if err := a.store.updateExecution(func(s *State) error {
		for _, d := range defs {
			if d.EnforceSchema != nil && *d.EnforceSchema {
				if err := s.pinPair(&d.InputSchema, &d.OutputSchema); err != nil {
					return problem(400, err.Error())
				}
			}
			s.TaskDefinitions[d.Name] = d
		}
		return nil
	}); err != nil {
		return err
	}
	respond(w, 204, nil)
	return nil
}

func optionalVersion(r *http.Request) (int, error) {
	value := r.URL.Query().Get("version")
	if value == "" {
		return 0, nil
	}
	v, err := strconv.Atoi(value)
	if v < 1 || err != nil {
		return 0, problem(400, "versão inválida")
	}
	return v, nil
}

func (a *api) conductorStart(w http.ResponseWriter, r *http.Request) error {
	var input Object
	if err := decode(w, r, &input); err != nil {
		return err
	}
	version, err := optionalVersion(r)
	if err != nil {
		return err
	}
	request := compatibleStartRequest{startRequest: startRequest{Input: input, Correlation: r.URL.Query().Get("correlationId")},
		Version: version, Name: r.PathValue("name"), IdempotencyKey: r.Header.Get("Idempotency-Key")}
	run, err := a.compatibleStart(authenticatedPrincipal(r), request)
	if err != nil {
		return err
	}
	return workflowIDText(w, run.ID)
}

func conductorStatus(status string) string {
	switch status {
	case "CANCELED":
		return "TERMINATED"
	case "WAITING", "RUNNING":
		return "IN_PROGRESS"
	case "QUEUED":
		return "SCHEDULED"
	default:
		return status
	}
}

func taskView(t *Task, workflowID string, lease bool) Object {
	name, kind := t.Ref, t.Type
	if t.Type == "WORKER" {
		name, kind = t.Queue, t.Queue
	}
	out := Object{"taskId": t.ID, "workflowInstanceId": workflowID, "referenceTaskName": t.Ref, "taskDefName": name,
		"taskType": kind, "status": conductorStatus(t.Status), "inputData": t.Input, "outputData": t.Output,
		"workerId": t.Worker, "domain": t.Domain, "retryCount": t.Attempt - 1, "reasonForIncompletion": t.Error, "scheduledTime": t.Ready.UnixMilli()}
	if t.Started != nil {
		out["startTime"] = t.Started.UnixMilli()
	}
	if t.Ended != nil {
		out["endTime"] = t.Ended.UnixMilli()
	}
	if lease {
		out["batutaLease"] = t.Lease
	}
	if t.Decision != nil {
		out["decision"] = t.Decision
	}
	if t.Child != "" {
		out["subWorkflowId"] = t.Child
	}
	return out
}

func runView(run *Run) Object {
	status := run.Status
	if status == "CANCELED" {
		status = "TERMINATED"
	}
	view := Object{"workflowId": run.ID, "workflowType": run.Definition.Name, "version": run.Definition.Version,
		"correlationId": run.Correlation, "startTime": run.Created.UnixMilli(), "updateTime": run.Updated.UnixMilli(),
		"status": status, "reasonForIncompletion": run.Reason, "variables": run.Variables, "priority": run.Priority}
	if final(run.Status) {
		view["endTime"] = run.Updated.UnixMilli()
	}
	return view
}

func (a *api) conductorRun(w http.ResponseWriter, r *http.Request) error {
	run, err := a.store.readScopedRun(r.Context(), r.PathValue("id"), authenticatedPrincipal(r))
	if err != nil {
		return err
	}
	if run == nil {
		return problem(404, "registro não encontrado")
	}
	respond(w, 200, compatibleRun(run, r.URL.Query().Get("includeTasks") != "false"))
	return nil
}

func (a *api) conductorSearch(w http.ResponseWriter, r *http.Request) error {
	query := r.URL.Query()
	plan := workflowFilter{}
	parser := filterParser{fields: workflowSearchFields, exact: plan.add}
	matches, err := parser.parse(query.Get("query"))
	if err != nil {
		return problem(400, err.Error())
	}
	needle := strings.ToLower(query.Get("freeText"))
	actor := authenticatedPrincipal(r)
	if a.store.pg != nil {
		if parser.residual || plan.unsupported || (needle != "" && needle != "*") {
			plan = workflowFilter{unsupported: true}
		}
		page, err := a.store.searchCompatibleRuns(r, actor, plan, matches, needle)
		if err != nil {
			return err
		}
		respond(w, 200, page)
		return nil
	}
	return a.show(w, func(s *State) any {
		results := []Object{}
		for _, run := range s.Runs {
			if !s.allowsRun(actor, run) {
				continue
			}
			item := runView(run)
			if matches(item) && containsAny(needle, run.ID, run.Definition.Name, run.Correlation) {
				results = append(results, item)
			}
		}
		return searchPage(results, r, workflowSearchFields, "startTime")
	})
}

func (a *api) conductorAction(w http.ResponseWriter, r *http.Request) error {
	action := r.PathValue("action")
	if r.Method == http.MethodDelete {
		action = "cancel"
	}
	next, err := a.performRunAction(r, action, nil)
	if err != nil {
		return err
	}
	respond(w, 200, next.ID)
	return nil
}

func (a *api) conductorBatchPoll(w http.ResponseWriter, r *http.Request) error {
	return a.compatiblePoll(w, r, true)
}

func (a *api) compatiblePoll(w http.ResponseWriter, r *http.Request, batch bool) error {
	query := r.URL.Query()
	worker := query.Get("workerid")
	if worker == "" {
		worker = query.Get("workerId")
	}
	count, wait := 1, 0
	var err error
	if batch {
		wait = 100
		if value := query.Get("count"); value != "" {
			count, err = strconv.Atoi(value)
			if err != nil {
				return problem(400, "count inválido")
			}
		}
		if value := query.Get("timeout"); value != "" {
			wait, err = strconv.Atoi(value)
			if err != nil || wait < 0 || wait > 10000 {
				return problem(400, "timeout deve estar entre 0 e 10000 ms")
			}
		}
	}
	claims, err := a.waitForClaims(r.Context(), r.PathValue("queue"), query.Get("domain"), worker, count, true, time.Duration(wait)*time.Millisecond)
	if err != nil {
		return err
	}
	if batch {
		result := make([]Object, 0, len(claims))
		for _, claim := range claims {
			result = append(result, taskView(claim.Task, claim.RunID, true))
		}
		respond(w, 200, result)
	} else if len(claims) > 0 {
		respond(w, 200, taskView(claims[0].Task, claims[0].RunID, true))
	} else {
		respond(w, 204, nil)
	}
	return nil
}

func (a *api) conductorUpdate(w http.ResponseWriter, r *http.Request) error {
	var raw Object
	if err := decode(w, r, &raw); err != nil {
		return err
	}
	id, _ := raw["taskId"].(string)
	runID, _ := raw["workflowInstanceId"].(string)
	worker, _ := raw["workerId"].(string)
	output, _ := raw["outputData"].(Object)
	status, _ := raw["status"].(string)
	reason, _ := raw["reasonForIncompletion"].(string)
	callback, _ := raw["callbackAfterSeconds"].(float64)
	if callback < 0 || callback > 31536000 || callback != float64(int(callback)) {
		return problem(400, "callbackAfterSeconds inválido")
	}
	err := a.store.updateConductorTask("conductor_update", runID, authenticatedPrincipal(r).Worker, func(s *State) error {
		run, t, step := s.findTask(id)
		if t == nil || run.ID != runID {
			return problem(404, "tarefa não encontrada")
		}
		now := time.Now().UTC()
		actor := authenticatedPrincipal(r)
		if t.Approval != nil {
			return problem(403, "decisão reservada à extensão")
		}
		if actor.Role == approvalClientRole {
			if t.Type != "HUMAN" || !s.allowsRun(actor, run) {
				return problem(404, "tarefa não encontrada")
			}
			if callback != 0 || (status != "COMPLETED" && status != "FAILED") {
				return problem(400, "informe uma decisão humana")
			}
			if status == "COMPLETED" {
				if output["decision"] != "approved" {
					return problem(400, "decisão de aprovação inválida")
				}
				if err := schemaViolation(step.OutputSchema, output); err != nil {
					return problem(400, err.Error())
				}
			} else if output["decision"] != "rejected" {
				return problem(400, "decisão de rejeição inválida")
			}
		}
		if t.Type == "HUMAN" {
			if actor.Role != "admin" && actor.Role != approvalClientRole {
				return problem(403, "aprovação requer token administrativo")
			}
			if t.Status != "WAITING" || run.Status != "RUNNING" || (t.Deadline != nil && !now.Before(*t.Deadline)) {
				return problem(409, "tarefa não aguarda decisão")
			}
		} else {
			user := authenticatedPrincipal(r)
			if user.Role != "worker" {
				return problem(409, "tarefa não pertence a um polling compatível ativo desse worker")
			}
			if err := s.permitWorkerAttempt(user.Worker, t, now); err != nil {
				return err
			}
			lease := r.Header.Get("X-Batuta-Lease")
			authorized := false
			if lease != "" {
				authorized = secretEqual(lease, t.Lease)
			} else if worker != "" {
				authorized = worker == t.Worker
			} else {
				// Some trusted Conductor clients omit workerId when submitting an update.
				authorized = user.Worker.ID == "" && a.store.trustLegacyWorkerToken
			}
			if !t.Legacy || !leaseActive(t, run, step, now) || !authorized {
				return problem(409, "tarefa não pertence a um polling compatível ativo desse worker")
			}
		}
		switch status {
		case "COMPLETED":
			if err := schemaViolation(step.OutputSchema, output); err != nil {
				s.fail(run, t, step, "FAILED", err.Error(), now)
			} else {
				t.finish("COMPLETED", output, "", now)
				run.note(now, t.Ref+" · concluída")
			}
		case "FAILED":
			if reason == "" {
				reason = "falha reportada"
			}
			if t.Type == "HUMAN" && run.participatesInDecisionJoin(t.Ref, "human") {
				t.finish("COMPLETED", output, "", now)
				run.note(now, t.Ref+" · rejeitada para decisão conjunta")
			} else if actor.Role == approvalClientRole {
				t.finish("FAILED", output, reason, now)
				run.note(now, t.Ref+" · "+reason)
			} else {
				s.fail(run, t, step, "FAILED", reason, now)
				t.Output = output
			}
		case "FAILED_WITH_TERMINAL_ERROR":
			t.finish("FAILED", output, reason, now)
			run.note(now, t.Ref+" · falha terminal")
		case "IN_PROGRESS":
			if t.Type != "WORKER" {
				return problem(400, "status incompatível com tarefa humana")
			}
			t.Output = output
			if callback > 0 {
				t.Status, t.Lease, t.LeaseUntil = "QUEUED", "", nil
				t.Ready = now.Add(time.Duration(callback) * time.Second)
				run.note(now, t.Ref+" · callback agendado")
			} else {
				extend(t, now)
			}
		default:
			return problem(400, "status Conductor não suportado")
		}
		if t.Type == "HUMAN" {
			action, outcome := "task.approve", "approved"
			if status != "COMPLETED" {
				action, outcome = "task.reject", "rejected"
			}
			if status != "COMPLETED" || t.Status == "COMPLETED" {
				t.Decision = &Decision{Kind: "human", Outcome: outcome, Actor: actor.actorLabel()}
				s.auditTaskDecision(actor.Method, action, run, t, now)
			}
		}
		s.advance(run, now)
		return nil
	})
	if err != nil {
		return err
	}
	respond(w, 200, id)
	return nil
}
