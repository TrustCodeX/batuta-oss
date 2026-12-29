package main

import (
	"encoding/json"
	"net/http"
	"reflect"
	"sort"
)

type definitionVersion struct {
	Environment  string `json:"environment,omitempty"`
	PromotedFrom int    `json:"promotedFrom,omitempty"`
	Version      int    `json:"version"`
	Description  string `json:"description,omitempty"`
	Archived     bool   `json:"archived"`
	Steps        int    `json:"steps"`
}

type workflowChange struct {
	Kind   string `json:"kind"`
	Ref    string `json:"ref,omitempty"`
	Field  string `json:"field,omitempty"`
	Before any    `json:"before,omitempty"`
	After  any    `json:"after,omitempty"`
}

func (a *api) workflowVersions(w http.ResponseWriter, r *http.Request) error {
	return a.showWorkflow(w, r, func(s *State) any {
		name := r.PathValue("name")
		versions := s.Definitions[name]
		if len(versions) == 0 {
			return nil
		}
		items := make([]definitionVersion, 0, len(versions))
		for _, d := range versions {
			items = append(items, definitionVersion{Environment: d.Environment, PromotedFrom: d.PromotedFrom, Version: d.Version, Description: d.Description, Archived: d.Archived, Steps: len(d.Steps)})
		}
		sort.Slice(items, func(i, j int) bool { return items[i].Version > items[j].Version })
		return Object{"name": name, "items": items, "nextVersion": s.nextWorkflowVersion(name), "productionVersion": s.productionVersion(name)}
	})
}

func sortedUnion[V any](left, right map[string]V) []string {
	keys := make([]string, 0, len(left)+len(right))
	for key := range left {
		keys = append(keys, key)
	}
	for key := range right {
		if _, ok := left[key]; !ok {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return keys
}

func mapDefinition(value any) (Object, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var fields Object
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	return fields, nil
}

func diffFields(ref string, left, right Object, changes *[]workflowChange) {
	for _, key := range sortedUnion(left, right) {
		before, was := left[key]
		after, is := right[key]
		kind := "modified"
		switch {
		case !was:
			kind = "added"
		case !is:
			kind = "removed"
		case reflect.DeepEqual(before, after):
			continue
		}
		*changes = append(*changes, workflowChange{Kind: kind, Ref: ref, Field: key, Before: before, After: after})
	}
}

func diffWorkflow(left, right Definition) ([]workflowChange, error) {
	oldFields, err := mapDefinition(left)
	if err != nil {
		return nil, err
	}
	newFields, err := mapDefinition(right)
	if err != nil {
		return nil, err
	}
	for _, fields := range []Object{oldFields, newFields} {
		for _, field := range []string{"name", "version", "steps"} {
			delete(fields, field)
		}
	}
	changes := []workflowChange{}
	diffFields("", oldFields, newFields, &changes)
	oldSteps := map[string]Step{}
	newSteps := map[string]Step{}
	oldOrder := make([]string, 0, len(left.Steps))
	newOrder := make([]string, 0, len(right.Steps))
	for _, step := range left.Steps {
		oldSteps[step.ID] = step
		oldOrder = append(oldOrder, step.ID)
	}
	for _, step := range right.Steps {
		newSteps[step.ID] = step
		newOrder = append(newOrder, step.ID)
	}
	if !reflect.DeepEqual(oldOrder, newOrder) {
		changes = append(changes, workflowChange{Kind: "modified", Field: "stepOrder", Before: oldOrder, After: newOrder})
	}
	for _, ref := range sortedUnion(oldSteps, newSteps) {
		previous, existing := oldSteps[ref]
		current, retained := newSteps[ref]
		switch {
		case !existing:
			changes = append(changes, workflowChange{Kind: "added", Ref: ref, After: current})
		case !retained:
			changes = append(changes, workflowChange{Kind: "removed", Ref: ref, Before: previous})
		default:
			previousFields, err := mapDefinition(previous)
			if err != nil {
				return nil, err
			}
			currentFields, err := mapDefinition(current)
			if err != nil {
				return nil, err
			}
			diffFields(ref, previousFields, currentFields, &changes)
		}
	}
	return changes, nil
}

func (a *api) workflowDiff(w http.ResponseWriter, r *http.Request) error {
	name, query := r.PathValue("name"), r.URL.Query()
	from, err := strictVersion(query.Get("from"))
	if err != nil {
		return err
	}
	to, err := strictVersion(query.Get("to"))
	if err != nil {
		return err
	}
	var previous, current Definition
	var foundFrom, foundTo bool
	_, err = a.store.readRecords(r.Context(), workflowRecords, name, func(s *State) any {
		previous, foundFrom = s.definition(name, from, true)
		current, foundTo = s.definition(name, to, true)
		return nil
	})
	if err != nil {
		return err
	}
	if !foundFrom || !foundTo {
		return problem(404, "uma das versões do workflow não existe")
	}
	changes, err := diffWorkflow(previous, current)
	if err != nil {
		return err
	}
	respond(w, http.StatusOK, Object{"name": name, "from": from, "to": to, "changes": changes})
	return nil
}

func (a *api) validateWorkflow(w http.ResponseWriter, r *http.Request) error {
	var d Definition
	if err := decodeBounded(w, r, &d, workflowDefinitionBodyLimit); err != nil {
		return err
	}
	if err := validate(d); err != nil {
		return problem(400, err.Error())
	}
	d.Archived = false
	var pinErr error
	var exists bool
	warnings := []string{}
	err := a.store.readValidation(r.Context(), func(s *State) {
		pinErr = s.preparePublication(&d)
		_, exists = s.definition(d.Name, d.Version, true)
		for _, step := range d.Steps {
			if (step.Type == "SUB_WORKFLOW" || step.Type == "START_WORKFLOW") && step.Workflow != "" {
				if _, found := s.definitionIn(step.Workflow, step.Version, d.Environment, false); !found {
					warnings = append(warnings, "Subworkflow ainda indisponível para "+step.ID+": "+step.Workflow)
				}
			}
		}
	})
	if err != nil {
		return err
	}
	if pinErr != nil {
		return problem(400, pinErr.Error())
	}
	respond(w, http.StatusOK, Object{"valid": true, "canPublish": !exists, "warnings": warnings, "definition": d})
	return nil
}
