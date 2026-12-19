package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strconv"
	"time"
)

const maxFanout = 100

func cloneObject(value Object) Object {
	result := Object{}
	for k, v := range value {
		result[k] = v
	}
	return result
}

func (s *State) cancelChildren(t *Task, now time.Time) {
	if child := s.Runs[t.Child]; child != nil && !final(child.Status) {
		s.finish(child, "CANCELED", now)
	}
	for _, id := range t.Children {
		if child := s.Runs[id]; child != nil && !final(child.Status) {
			s.finish(child, "CANCELED", now)
		}
	}
}

func readyToStart(r *Run, step *Step) bool {
	for _, dep := range step.After {
		if t := last(r, dep); t == nil || !final(t.Status) {
			return false
		}
	}
	if len(step.AfterAny) == 0 || firstCompleted(r, step.AfterAny) != nil {
		return true
	}
	for _, dep := range step.AfterAny {
		if t := last(r, dep); t == nil || !final(t.Status) {
			return false
		}
	}
	// No branch was selected, so the join can settle with empty output.
	return true
}

func firstCompleted(r *Run, refs []string) *Task {
	var best *Task
	for _, ref := range refs {
		t := last(r, ref)
		if t == nil || t.Status != "COMPLETED" {
			continue
		}
		if best == nil || t.Ended != nil && best.Ended != nil && t.Ended.Before(*best.Ended) {
			best = t
		}
	}
	return best
}

func inlineDefinition(r *Run, step Step, body []Step) Definition {
	hash := sha256.Sum256([]byte(r.Definition.Name + "/" + step.ID))
	return Definition{Name: fmt.Sprintf("inline-%x", hash[:8]), Version: r.Definition.Version, Description: r.Definition.Name + " / " + step.ID, Steps: body}
}

func (s *State) scopedRun(parent *Run, d Definition, input Object, scope Object, now time.Time) *Run {
	d.Environment = parent.Definition.Environment
	child := s.start(d, input, parent.Correlation, parent.ID, "", now)
	child.Priority = parent.Priority
	child.Scope, child.Implicit = copyJSONValue(scope).(Object), true
	child.setVariables(parent.Variables)
	return child
}

func (s *State) runLoop(r *Run, t *Task, step Step, now time.Time) {
	body := step.Loop
	maxIterations := body.MaxIterations
	if maxIterations == 0 {
		maxIterations = 100
	}
	items, forEach := t.Input["items"]
	var list []any
	if forEach {
		var ok bool
		list, ok = items.([]any)
		if !ok {
			s.fail(r, t, step, "FAILED", "items do loop deve ser uma lista", now)
			return
		}
		if len(list) > maxIterations {
			s.fail(r, t, step, "FAILED", "items excede o limite de iterações", now)
			return
		}
	}
	if t.Output == nil {
		t.Output = Object{"iteration": 0}
	}
	if len(t.Children) > 0 {
		child := s.Runs[t.Children[len(t.Children)-1]]
		if child == nil {
			s.fail(r, t, step, "FAILED", "iteração indisponível", now)
			return
		}
		if !final(child.Status) {
			return
		}
		if child.Status != "COMPLETED" {
			s.fail(r, t, step, "FAILED", "iteração "+child.Status, now)
			return
		}
		outputs := Object{}
		for _, task := range child.Definition.Steps {
			if latest := last(child, task.ID); latest != nil {
				outputs[task.ID] = latest.Output
			}
		}
		r.setVariables(child.Variables)
		t.Output[strconv.Itoa(t.Iteration)] = outputs
		bindings := cloneObject(t.Input)
		for key, val := range outputs {
			bindings[key] = val
		}
		bindings[step.ID] = t.Output
		if body.Condition != "" {
			result, err := evaluateJS(body.Condition, bindings)
			if err != nil {
				s.fail(r, t, step, "FAILED", "condição do loop: "+err.Error(), now)
				return
			}
			cont, valid := result.(bool)
			if !valid {
				s.fail(r, t, step, "FAILED", "a condição do loop deve retornar booleano", now)
				return
			}
			if !cont {
				t.finish("COMPLETED", t.Output, "", now)
				return
			}
		}
		if keep, ok := t.Input["keepLastN"].(float64); ok && keep > 0 && keep <= float64(maxIterations) && keep == float64(int(keep)) {
			delete(t.Output, strconv.Itoa(t.Iteration-int(keep)))
		}
	}
	if forEach && t.Iteration >= len(list) {
		t.finish("COMPLETED", t.Output, "", now)
		return
	}
	if t.Iteration >= maxIterations {
		s.fail(r, t, step, "FAILED", "loop atingiu o limite de iterações", now)
		return
	}
	d := inlineDefinition(r, step, body.Body)
	if !s.allowedChild(r, d) {
		s.fail(r, t, step, "FAILED", "loop excede limite de aninhamento", now)
		return
	}
	t.Iteration++
	loop := Object{"iteration": t.Iteration, "loopIndex": t.Iteration - 1}
	if forEach {
		loop["loopItem"] = list[t.Iteration-1]
	}
	for k, v := range loop {
		t.Output[k] = v
	}
	scope := r.context()
	scope["loop"] = loop
	child := s.scopedRun(r, d, r.Input, scope, now)
	t.Children = append(t.Children, child.ID)
	r.note(now, fmt.Sprintf("%s · iteração %d iniciada", step.ID, t.Iteration))
}

type branchSpec struct {
	ref        string
	definition Definition
	input      Object
}

func (s *State) fanoutSpecs(r *Run, t *Task, step Step) ([]branchSpec, error) {
	layout := step.Fanout
	if layout.TasksKey != "" {
		tasks, ok := t.Input[layout.TasksKey].([]any)
		if !ok || len(tasks) > maxFanout {
			return nil, fmt.Errorf("fork requer lista de até %d tarefas", maxFanout)
		}
		inputs, _ := t.Input[layout.InputsKey].(Object)
		specs := make([]branchSpec, 0, len(tasks))
		seen := map[string]bool{}
		for _, raw := range tasks {
			encoded, err := json.Marshal(raw)
			if err != nil {
				return nil, err
			}
			var task conductorStep
			if err = json.Unmarshal(encoded, &task); err != nil {
				return nil, err
			}
			if !validName.MatchString(task.Ref) || seen[task.Ref] {
				return nil, fmt.Errorf("referência de branch inválida ou repetida: %s", task.Ref)
			}
			seen[task.Ref] = true
			task.Input = cloneObject(task.Input)
			if additional, ok := inputs[task.Ref].(Object); ok {
				for k, val := range additional {
					task.Input[k] = val
				}
			}
			d, err := importConductor(conductorDefinition{Name: inlineDefinition(r, step, nil).Name, Version: r.Definition.Version, Tasks: []conductorStep{task}}, s.TaskDefinitions)
			if err != nil {
				return nil, err
			}
			specs = append(specs, branchSpec{task.Ref, d, r.Input})
		}
		return specs, nil
	}
	entries, ok := t.Input["forkTaskInputs"].([]any)
	if !ok || len(entries) > maxFanout {
		return nil, fmt.Errorf("forkTaskInputs precisa conter até %d objetos", maxFanout)
	}
	workflow, _ := t.Input["forkTaskWorkflow"].(string)
	if workflow != "" {
		version, _ := t.Input["forkTaskWorkflowVersion"].(float64)
		d, ok := s.definitionIn(workflow, int(version), r.Definition.Environment, false)
		if !ok {
			return nil, fmt.Errorf("subworkflow do fork não encontrado: %s", workflow)
		}
		specs := make([]branchSpec, 0, len(entries))
		for i, raw := range entries {
			input, ok := raw.(Object)
			if !ok {
				return nil, fmt.Errorf("entrada %d do fork não é um objeto", i)
			}
			specs = append(specs, branchSpec{fmt.Sprint("branch-", i), d, input})
		}
		return specs, nil
	}
	kind, _ := t.Input["forkTaskType"].(string)
	name, _ := t.Input["forkTaskName"].(string)
	if kind == "" {
		kind = "SIMPLE"
	}
	specs := make([]branchSpec, 0, len(entries))
	for i, raw := range entries {
		input, ok := raw.(Object)
		if !ok {
			return nil, fmt.Errorf("entrada %d do fork não é um objeto", i)
		}
		ref := fmt.Sprint("branch-", i)
		task := conductorStep{Name: name, Ref: ref, Type: kind, Input: input}
		d, err := importConductor(conductorDefinition{Name: inlineDefinition(r, step, nil).Name, Version: r.Definition.Version, Tasks: []conductorStep{task}}, s.TaskDefinitions)
		if err != nil {
			return nil, err
		}
		specs = append(specs, branchSpec{ref, d, r.Input})
	}
	return specs, nil
}

func (s *State) startFanout(r *Run, t *Task, step Step, now time.Time) {
	specs, err := s.fanoutSpecs(r, t, step)
	if err != nil {
		s.fail(r, t, step, "FAILED", err.Error(), now)
		return
	}
	for _, spec := range specs {
		if !s.allowedChild(r, spec.definition) {
			s.fail(r, t, step, "FAILED", "fork recursivo ou profundo demais", now)
			return
		}
	}
	scope := r.context()
	for _, spec := range specs {
		var child *Run
		if spec.definition.Name == inlineDefinition(r, step, nil).Name {
			child = s.scopedRun(r, spec.definition, spec.input, scope, now)
		} else {
			child = s.start(spec.definition, spec.input, r.Correlation, r.ID, "", now)
			child.Priority = r.Priority
		}
		t.Children = append(t.Children, child.ID)
		t.Branches = append(t.Branches, spec.ref)
	}
	s.pollFanout(r, t, step, now)
}

func (s *State) pollFanout(r *Run, t *Task, step Step, now time.Time) {
	output := Object{}
	waiting := false
	for i, id := range t.Children {
		child := s.Runs[id]
		if child == nil {
			s.fail(r, t, step, "FAILED", "branch indisponível", now)
			return
		}
		if !final(child.Status) {
			waiting = true
			continue
		}
		if child.Status != "COMPLETED" {
			s.fail(r, t, step, "FAILED", t.Branches[i]+": "+child.Status, now)
			return
		}
		ref := t.Branches[i]
		value := child.Output
		if child.Implicit {
			if branch := last(child, ref); branch != nil {
				value = branch.Output
			}
		}
		output[ref] = value
	}
	if !waiting {
		t.finish("COMPLETED", output, "", now)
	}
}
