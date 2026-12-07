package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strconv"
	"time"
)

const decisionEvaluationRoute = "POST /api/decisions/{name}/{version}/evaluate"

type decisionDraft struct {
	Description string          `json:"description,omitempty"`
	InputSchema *SchemaSpec     `json:"inputSchema"`
	Rule        json.RawMessage `json:"rule"`
}

type decisionVersion struct {
	Name        string    `json:"name"`
	Version     int       `json:"version"`
	PublishedAt time.Time `json:"publishedAt"`
}

type decisionDefinition struct {
	decisionVersion
	decisionDraft
}

type decisionResult struct {
	Decision bool   `json:"decision"`
	Reason   string `json:"reason"`
}

func (s *State) pinDecision(draft *decisionDraft) error {
	if draft.InputSchema == nil {
		return errors.New("informe o inputSchema da decisão")
	}
	var err error
	draft.InputSchema, err = s.pinSchema(draft.InputSchema)
	return err
}

func (s *Store) readDecision(ctx context.Context, name string, version int) (decisionDefinition, bool, error) {
	if s.pg == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		definition, ok := s.state.Decisions[name][version]
		return definition, ok, nil
	}
	// Evaluations read a single version without loading the scheduler state or locking it.
	ctx, cancel := context.WithTimeout(ctx, storageTimeout)
	defer cancel()
	var raw []byte
	err := s.pg.db.QueryRowContext(ctx, `
		SELECT payload -> $2::text FROM batuta_record
		WHERE bucket = 'decisions' AND record_key = $1
	`, name, strconv.Itoa(version)).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && len(raw) == 0) {
		return decisionDefinition{}, false, nil
	}
	if err != nil {
		return decisionDefinition{}, false, err
	}
	var definition decisionDefinition
	err = json.Unmarshal(raw, &definition)
	return definition, err == nil, err
}

func decisionPath(r *http.Request) (string, int, error) {
	name := r.PathValue("name")
	if !validName.MatchString(name) {
		return "", 0, problem(http.StatusBadRequest, "nome de decisão inválido")
	}
	v, err := version(r)
	return name, v, err
}

func (a *api) listDecisions(w http.ResponseWriter, _ *http.Request) error {
	return a.showActive(w, func(s *State) any {
		versions := []decisionVersion{}
		for _, definitions := range s.Decisions {
			for _, definition := range definitions {
				versions = append(versions, definition.decisionVersion)
			}
		}
		sort.Slice(versions, func(i, j int) bool {
			if versions[i].Name == versions[j].Name {
				return versions[i].Version > versions[j].Version
			}
			return versions[i].Name < versions[j].Name
		})
		return versions
	})
}

func (a *api) getDecision(w http.ResponseWriter, r *http.Request) error {
	definition, err := a.decisionForRequest(r)
	if err != nil {
		return err
	}
	respond(w, http.StatusOK, definition)
	return nil
}

func (a *api) decisionForRequest(r *http.Request) (decisionDefinition, error) {
	name, v, err := decisionPath(r)
	if err != nil {
		return decisionDefinition{}, err
	}
	actor := authenticatedPrincipal(r)
	if actor.Role == decisionClientRole && !actor.Decisions[name] {
		return decisionDefinition{}, problem(http.StatusNotFound, "decisão não encontrada")
	}
	definition, found, err := a.store.readDecision(r.Context(), name, v)
	if err != nil {
		return decisionDefinition{}, err
	}
	if !found {
		return decisionDefinition{}, problem(http.StatusNotFound, "decisão não encontrada")
	}
	return definition, nil
}

func (a *api) publishDecision(w http.ResponseWriter, r *http.Request) error {
	name, v, err := decisionPath(r)
	if err != nil {
		return err
	}
	var draft decisionDraft
	if err := decode(w, r, &draft); err != nil {
		return err
	}
	if _, err := prepareJSONLogic(draft.Rule); err != nil {
		return problem(http.StatusBadRequest, err.Error())
	}
	definition := decisionDefinition{decisionVersion: decisionVersion{Name: name, Version: v, PublishedAt: time.Now().UTC()}}
	err = a.store.updateActive(func(s *State) error {
		if _, exists := s.Decisions[name][v]; exists {
			return problem(http.StatusConflict, "versão já publicada. Crie outra versão")
		}
		if err := s.pinDecision(&draft); err != nil {
			return problem(http.StatusBadRequest, err.Error())
		}
		definition.decisionDraft = draft
		if s.Decisions == nil {
			s.Decisions = map[string]map[int]decisionDefinition{}
		}
		if s.Decisions[name] == nil {
			s.Decisions[name] = map[int]decisionDefinition{}
		}
		s.Decisions[name][v] = definition
		s.audit(authenticatedPrincipal(r), "decision.publish", "decision", name+"/"+strconv.Itoa(v), "")
		return nil
	})
	if err != nil {
		return err
	}
	respond(w, http.StatusCreated, definition)
	return nil
}

func runDecision(draft decisionDraft, budget jsonLogicBudget, input Object) (decisionResult, error) {
	if input == nil {
		return decisionResult{}, problem(http.StatusBadRequest, "informe a entrada como um objeto JSON")
	}
	if err := schemaViolation(draft.InputSchema, input); err != nil {
		return decisionResult{}, problem(http.StatusUnprocessableEntity, err.Error())
	}
	raw, err := evaluateJSONLogic(draft.Rule, budget, input)
	if err != nil {
		return decisionResult{}, problem(http.StatusUnprocessableEntity, "falha ao avaliar decisão: "+err.Error())
	}
	var output struct {
		Decision *bool  `json:"decision"`
		Reason   string `json:"reason"`
	}
	if err := json.Unmarshal(raw, &output); err != nil || output.Decision == nil || !validName.MatchString(output.Reason) {
		return decisionResult{}, problem(http.StatusUnprocessableEntity, "a regra deve devolver decision booleano e reason como código válido")
	}
	return decisionResult{Decision: *output.Decision, Reason: output.Reason}, nil
}

func (a *api) evaluateDecision(w http.ResponseWriter, r *http.Request) error {
	definition, err := a.decisionForRequest(r)
	if err != nil {
		return err
	}
	var input Object
	if err := decode(w, r, &input); err != nil {
		return err
	}
	budget, err := prepareJSONLogic(definition.Rule)
	if err != nil {
		return err
	}
	result, err := runDecision(definition.decisionDraft, budget, input)
	if err != nil {
		return err
	}
	respond(w, http.StatusOK, struct {
		decisionResult
		Name    string `json:"name"`
		Version int    `json:"version"`
	}{result, definition.Name, definition.Version})
	return nil
}

func (a *api) previewDecision(w http.ResponseWriter, r *http.Request) error {
	var request struct {
		Definition decisionDraft `json:"definition"`
		Input      Object        `json:"input"`
	}
	if err := decode(w, r, &request); err != nil {
		return err
	}
	budget, err := prepareJSONLogic(request.Definition.Rule)
	if err != nil {
		return problem(http.StatusBadRequest, err.Error())
	}
	var pinErr error
	if _, err := a.store.readActive(func(s *State) any {
		pinErr = s.pinDecision(&request.Definition)
		return nil
	}); err != nil {
		return err
	}
	if pinErr != nil {
		return problem(http.StatusBadRequest, pinErr.Error())
	}
	result, err := runDecision(request.Definition, budget, request.Input)
	if err != nil {
		return err
	}
	respond(w, http.StatusOK, result)
	return nil
}
