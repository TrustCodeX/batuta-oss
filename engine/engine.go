package main

import (
	"fmt"
	"net/http"
	"time"
)

const workerLease = 45 * time.Second
const maxRunDepth = 15

func (s *State) start(d Definition, input Object, correlation, parent, previous string, now time.Time) *Run {
	if input == nil {
		input = Object{}
	}
	r := &Run{ID: newID(), Definition: d, Status: "RUNNING", Input: input, Correlation: correlation, Parent: parent, Previous: previous, Created: now, Updated: now, Tasks: map[string][]*Task{}}
	if source := s.Runs[parent]; source != nil {
		r.Priority, r.Domains = source.Priority, source.Domains
	} else if source := s.Runs[previous]; source != nil {
		r.Priority, r.Domains = source.Priority, source.Domains
	}
	r.setVariables(resolveWith(d.Variables, r.resolvePath).(Object))
	s.Runs[r.ID] = r
	if policy := s.WorkflowConcurrency[d.Name]; parent == "" && policy.Limit > 0 {
		policy.Sequence++
		s.WorkflowConcurrency[d.Name] = policy
		r.AdmissionOrder, r.Status = policy.Sequence, "QUEUED"
		r.note(now, "Execução aguardando vaga")
		return r
	}
	r.note(now, "Execução iniciada")
	return r
}

func (r *Run) touch(now time.Time) {
	if !now.After(r.Updated) {
		now = r.Updated.Add(time.Nanosecond)
	}
	r.Updated = now
}

func (r *Run) note(now time.Time, message string) {
	r.touch(now)
	r.History = append(r.History, Log{At: now, Message: message})
}

func (r *Run) add(step Step, now, ready time.Time) *Task {
	return r.addResolved(step, resolveWith(step.Input, r.resolvePath).(Object), now, ready)
}

func (r *Run) addResolved(step Step, input Object, now, ready time.Time) *Task {
	t := &Task{ID: newID(), Ref: step.ID, Type: step.Type, Queue: step.Queue, Status: "QUEUED", Attempt: len(r.Tasks[step.ID]) + 1, Input: input, Created: now, Ready: ready}
	if step.Extension != nil && step.Type == "WORKER" {
		t.CredentialID = step.Extension.Credential
	}
	if step.Extension != nil && step.Type == "HUMAN" {
		t.Approval = &approvalState{}
	}
	if override := r.Overrides[step.ID]; override != nil {
		t.Input = cloneObject(t.Input)
		for k, v := range override {
			t.Input[k] = copyJSONValue(v)
		}
	}
	if step.Type == "DYNAMIC" {
		t.Queue, _ = t.Input["taskName"].(string)
		t.Type = "WORKER"
	}
	if externalWorkerTask(t.Type) {
		t.Domain = step.Domain
		if domain, ok := r.Domains[t.Queue]; ok {
			t.Domain = domain
		} else if domain, ok := r.Domains["*"]; ok {
			t.Domain = domain
		}
		t.ResponseTimeout = step.ResponseTimeout
	}
	r.Tasks[step.ID] = append(r.Tasks[step.ID], t)
	r.note(now, fmt.Sprintf("%s · tentativa %d", step.ID, t.Attempt))
	return t
}

func (t *Task) finish(status string, output Object, reason string, now time.Time) {
	t.Status, t.Output, t.Error, t.Ended = status, output, reason, &now
	t.Lease, t.LeaseUntil = "", nil
}

func (s *State) finish(r *Run, status string, now time.Time) {
	if status == "COMPLETED" {
		if err := schemaViolation(r.Definition.OutputSchema, r.Output); err != nil {
			status = "FAILED"
			r.Reason = err.Error()
			r.note(now, r.Reason)
		}
	}
	r.Status = status
	for _, step := range r.Definition.Steps {
		t := last(r, step.ID)
		if t == nil || final(t.Status) {
			continue
		}
		s.cancelChildren(t, now)
		t.finish("CANCELED", nil, "execução finalizada", now)
	}
	r.note(now, "Execução "+status)
	if status == "FAILED" || status == "TIMED_OUT" {
		if d, ok := s.definitionIn(r.Definition.FailureWorkflow, 0, r.Definition.Environment, false); ok && s.allowedChild(r, d) {
			followup := s.start(d, Object{"workflowId": r.ID, "workflowType": r.Definition.Name, "failureStatus": status, "input": r.Input, "reason": r.Reason}, r.Correlation, r.ID, "", now)
			r.note(now, "Workflow de falha "+followup.ID)
		}
	}
}

func (s *State) fail(r *Run, t *Task, step Step, status, reason string, now time.Time) {
	s.cancelChildren(t, now)
	t.finish(status, nil, reason, now)
	r.note(now, t.Ref+" · "+reason)
	if t.Attempt <= step.Retries && !step.totalExpired(r, now) && (status != "TIMED_OUT" || step.TimeoutPolicy != "TIME_OUT_WF") {
		r.add(step, now, now.Add(step.retryDelay(t.Attempt)))
	}
}

func (s *State) allowedChild(r *Run, d Definition) bool {
	for depth := 0; r != nil; depth++ {
		if depth >= maxRunDepth || (r.Definition.Name == d.Name && r.Definition.Version == d.Version) {
			return false
		}
		r = s.Runs[r.Parent]
	}
	return true
}

func (s *State) advance(r *Run, now time.Time) {
	if r.Status == "QUEUED" {
		s.admitRun(r, now)
	}
	if r.Status != "RUNNING" {
		return
	}
	if !r.InputChecked {
		r.InputChecked = true
		if err := schemaViolation(r.Definition.InputSchema, r.Input); err != nil {
			r.Reason = err.Error()
			r.note(now, r.Reason)
			s.finish(r, "FAILED", now)
			return
		}
	}
	if r.timedOut(now) {
		s.finish(r, "TIMED_OUT", now)
		return
	}
	// Repeat while dependencies settle, yielding the scheduler between expensive passes.
	end := time.Now().Add(enginePassBudget)
	pending := make([]int, len(r.Definition.Steps))
	for i := range pending {
		pending[i] = i
	}
	for pass := 0; pass <= len(r.Definition.Steps); pass++ {
		changed := false
		next := pending[:0]
		for index, i := range pending {
			if index > 0 && time.Now().After(end) {
				return
			}
			step := &r.Definition.Steps[i]
			t := last(r, step.ID)
			if t == nil {
				if !readyToStart(r, step) {
					next = append(next, i)
					continue
				}
				t = r.add(*step, now, now.Add(time.Duration(step.StartDelay)*time.Second))
				r.touch(now)
				changed = true
				if !step.enabled(r.resolvePath) {
					t.finish("SKIPPED", nil, "condição não atendida", now)
				} else if err := schemaViolation(step.InputSchema, t.Input); err != nil {
					t.finish("FAILED", nil, err.Error(), now)
					r.note(now, t.Ref+" · "+t.Error)
				}
			}
			prior, children := t.Status, len(t.Children)
			if !final(t.Status) {
				s.advanceTask(r, t, *step, now)
			}
			if prior != t.Status || len(t.Children) != children {
				r.touch(now)
				changed = true
			}
			t = last(r, step.ID)
			if !final(t.Status) {
				next = append(next, i)
			}
			if (t.Status == "FAILED" || t.Status == "TIMED_OUT") && !step.Optional {
				r.Reason = t.Error
				s.finish(r, t.Status, now)
				return
			}
			if final(t.Status) && step.Type == "TERMINATE" && t.Status == "COMPLETED" {
				r.Output = t.Output
				status := "COMPLETED"
				if t.Input["status"] == "FAILED" {
					status = "FAILED"
				}
				s.finish(r, status, now)
				return
			}
		}
		if len(next) == 0 {
			r.Output = resolveWith(r.Definition.Output, r.resolvePath).(Object)
			s.finish(r, "COMPLETED", now)
			return
		}
		if !changed {
			return
		}
		pending = next
	}
}

func (s *State) advanceTask(r *Run, t *Task, step Step, now time.Time) {
	if step.totalExpired(r, now) {
		s.fail(r, t, step, "TIMED_OUT", "prazo total da tarefa excedido", now)
		return
	}
	if t.Status == "QUEUED" && externalWorkerTask(t.Type) && t.Started == nil && step.PollTimeout > 0 && !now.Before(t.Ready.Add(time.Duration(step.PollTimeout)*time.Second)) {
		s.fail(r, t, step, "TIMED_OUT", "prazo de polling excedido", now)
		return
	}
	if t.Status == "QUEUED" && !now.Before(t.Ready) && !externalWorkerTask(t.Type) && !internalWorkerTask(t.Type) {
		t.Status, t.Started = "WAITING", &now
		if step.Timeout > 0 {
			deadline := now.Add(time.Duration(step.Timeout) * time.Second)
			t.Deadline = &deadline
		}
		switch step.Type {
		case "DECISION_JOIN":
			s.resolveDecisionJoin(r, t, step, now)
			return
		case "JOIN", "EXCLUSIVE_JOIN":
			output := t.Input
			if step.MergeOutputs {
				output = Object{}
				if step.Type == "EXCLUSIVE_JOIN" {
					if winner := firstCompleted(r, step.AfterAny); winner != nil {
						output = winner.Output
					}
				} else {
					for _, dep := range step.After {
						previous := last(r, dep)
						if previous.Type == "FORK_JOIN_DYNAMIC" {
							for key, value := range previous.Output {
								output[key] = value
							}
						} else if previous.Status == "COMPLETED" {
							output[dep] = previous.Output
						}
					}
				}
			}
			t.finish("COMPLETED", output, "", now)
			return
		case "SET", "NOOP":
			t.finish("COMPLETED", t.Input, "", now)
			return
		case "TERMINATE":
			output := t.Input
			if specific, ok := t.Input["output"].(Object); ok {
				output = specific
			}
			t.finish("COMPLETED", output, "", now)
			return
		case "INLINE", "JSON_JQ_TRANSFORM":
			var output Object
			var err error
			if step.Type == "JSON_JQ_TRANSFORM" {
				output, err = transformJQ(t.Input)
			} else {
				expression, _ := t.Input["expression"].(string)
				var result any
				result, err = evaluateJS(expression, t.Input)
				output = Object{"result": result}
			}
			if err != nil {
				s.fail(r, t, step, "FAILED", err.Error(), now)
				return
			}
			t.finish("COMPLETED", output, "", now)
			return
		case "JSON_LOGIC":
			output, err := transformJSONLogic(t.Input)
			if err == nil {
				err = schemaViolation(step.OutputSchema, output)
			}
			if err != nil {
				s.fail(r, t, step, "FAILED", err.Error(), now)
				return
			}
			t.finish("COMPLETED", output, "", now)
			return
		case "PUBLISH_EVENT":
			output, err := s.publishTaskEvent(r, t, step, now)
			if err != nil {
				s.fail(r, t, step, "FAILED", err.Error(), now)
				return
			}
			t.finish("COMPLETED", output, "", now)
			return
		case "SET_VARIABLE":
			r.setVariables(t.Input)
			t.finish("COMPLETED", t.Input, "", now)
			return
		case "SWITCH":
			value, err := selectCase(step.Selector, t.Input)
			if err != nil {
				s.fail(r, t, step, "FAILED", "avaliação do switch: "+err.Error(), now)
				return
			}
			t.finish("COMPLETED", value, "", now)
			return
		case "DO_WHILE":
			s.runLoop(r, t, step, now)
			return
		case "FORK_JOIN_DYNAMIC":
			s.startFanout(r, t, step, now)
			return
		case "SUB_WORKFLOW", "START_WORKFLOW":
			workflow, version, input := step.Workflow, step.Version, t.Input
			if workflow == "" {
				workflow, _ = input["name"].(string)
				if number, ok := input["version"].(float64); ok && number == float64(int(number)) {
					version = int(number)
				}
				input, _ = input["input"].(Object)
			}
			d, ok := s.definitionIn(workflow, version, r.Definition.Environment, false)
			if !ok || !s.allowedChild(r, d) {
				s.fail(r, t, step, "FAILED", "subworkflow indisponível ou recursivo", now)
				return
			}
			child := s.start(d, input, r.Correlation, r.ID, "", now)
			t.Child = child.ID
			if step.Type == "START_WORKFLOW" {
				t.finish("COMPLETED", Object{"workflowId": child.ID}, "", now)
				return
			}
		}
	}
	if t.Status == "QUEUED" && step.Type == "DYNAMIC" && !validName.MatchString(t.Queue) {
		s.fail(r, t, step, "FAILED", "fila dinâmica inválida", now)
		return
	}
	if t.Deadline != nil && !now.Before(*t.Deadline) {
		if step.TimeoutPolicy == "ALERT_ONLY" {
			r.note(now, t.Ref+" · prazo da tarefa excedido")
			t.Deadline = nil
		} else {
			s.fail(r, t, step, "TIMED_OUT", "prazo da tarefa excedido", now)
			return
		}
	}
	if t.LeaseUntil != nil && !now.Before(*t.LeaseUntil) {
		s.fail(r, t, step, "TIMED_OUT", "lease do worker expirou", now)
		return
	}
	if t.Status != "WAITING" {
		return
	}
	switch step.Type {
	case "DO_WHILE":
		s.runLoop(r, t, step, now)
	case "FORK_JOIN_DYNAMIC":
		s.pollFanout(r, t, step, now)
	case "WAIT":
		complete := t.Started.Add(time.Duration(step.Seconds) * time.Second)
		if until, ok := t.Input["until"].(string); ok {
			at, err := time.Parse(time.RFC3339, until)
			if err != nil {
				s.fail(r, t, step, "FAILED", "until precisa ser uma data RFC3339", now)
				return
			}
			complete = at
		} else if value, ok := t.Input["duration"]; ok {
			duration, err := waitDuration(value)
			if err != nil {
				s.fail(r, t, step, "FAILED", err.Error(), now)
				return
			}
			complete = t.Started.Add(duration)
		}
		if !now.Before(complete) {
			t.finish("COMPLETED", t.Input, "", now)
		}
	case "WAIT_SIGNAL":
		s.awaitRunSignal(r, t, step, now)
	case "EVENT":
		if match := s.matchingEvent(r, t, step); match.ID != "" {
			t.finish("COMPLETED", match.Payload, "", now)
		}
	case "SUB_WORKFLOW":
		child := s.Runs[t.Child]
		if child == nil {
			s.fail(r, t, step, "FAILED", "subworkflow não encontrado", now)
			return
		}
		if child.Status == "COMPLETED" {
			t.finish("COMPLETED", child.Output, "", now)
		}
		if final(child.Status) && child.Status != "COMPLETED" {
			s.fail(r, t, step, "FAILED", "subworkflow "+child.Status, now)
		}
	}
}

type Claim struct {
	Task          *Task  `json:"task"`
	RunID         string `json:"runId"`
	workflowName  string
	credentialRef string
	environment   string
}

func (s *State) poll(queue, worker string, now time.Time) *Claim {
	claims, _ := s.pollBatch(queue, "", worker, 1, false, false, now)
	if len(claims) == 0 {
		return nil
	}
	return claims[0]
}

func extend(t *Task, now time.Time) {
	lease := workerLease
	if t.ResponseTimeout > 0 {
		lease = time.Duration(t.ResponseTimeout) * time.Second
	}
	t.LeaseUntil = newTime(now.Add(lease))
}

func newTime(value time.Time) *time.Time { return &value }

func (s Step) totalExpired(r *Run, now time.Time) bool {
	attempts := r.Tasks[s.ID]
	return s.TotalTimeout > 0 && len(attempts) > 0 && !now.Before(attempts[0].Created.Add(time.Duration(s.TotalTimeout)*time.Second))
}

func (s *State) findTask(id string) (*Run, *Task, Step) {
	for _, r := range s.Runs {
		for _, step := range r.Definition.Steps {
			for _, t := range r.Tasks[step.ID] {
				if t.ID == id {
					return r, t, step
				}
			}
		}
	}
	return nil, nil, Step{}
}

func (s *State) action(r *Run, action string, now time.Time) (*Run, error) {
	switch action {
	case "pause":
		if r.Status != "RUNNING" {
			break
		}
		r.Status = "PAUSED"
		r.note(now, "Execução pausada")
		return r, nil
	case "resume":
		if r.Status != "PAUSED" {
			break
		}
		r.Status = "RUNNING"
		r.note(now, "Execução retomada")
		s.advance(r, now)
		return r, nil
	case "cancel":
		if final(r.Status) {
			break
		}
		s.finish(r, "CANCELED", now)
		return r, nil
	case "restart":
		return s.restart(r, restartRequest{}, now)
	case "retry":
		if r.Status != "FAILED" && r.Status != "TIMED_OUT" {
			break
		}
		retried := s.start(r.Definition, r.Input, r.Correlation, "", r.ID, now)
		// A finished PostgreSQL run can come from history, outside s.Runs.
		retried.Priority, retried.Domains = r.Priority, r.Domains
		copyCompleted(retried, r, nil, now)
		s.advance(retried, now)
		return retried, nil
	default:
		return nil, problem(http.StatusBadRequest, "ação desconhecida")
	}
	return nil, problem(http.StatusConflict, "estado da execução não permite esta ação")
}
