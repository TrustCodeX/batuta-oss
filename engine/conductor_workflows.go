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

type compatibleStartRequest struct {
	startRequest
	Name           string               `json:"name"`
	Version        int                  `json:"version,omitempty"`
	Workflow       *conductorDefinition `json:"workflowDef,omitempty"`
	IdempotencyKey string               `json:"idempotencyKey,omitempty"`
	Strategy       string               `json:"idempotencyStrategy,omitempty"`
	ExternalInput  string               `json:"externalInputPayloadStoragePath,omitempty"`
}

func (a *api) conductorStartBody(w http.ResponseWriter, r *http.Request) error {
	var request compatibleStartRequest
	if err := decode(w, r, &request); err != nil {
		return err
	}
	if request.IdempotencyKey == "" {
		request.IdempotencyKey = r.Header.Get("Idempotency-Key")
	}
	run, err := a.compatibleStart(authenticatedPrincipal(r), request)
	if err != nil {
		return err
	}
	return workflowIDText(w, run.ID)
}

func workflowIDText(w http.ResponseWriter, id string) error {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, err := w.Write([]byte(id))
	return err
}

func (a *api) compatibleStart(actor principal, request compatibleStartRequest) (*Run, error) {
	if !actor.allowsWorkflow(request.Name) {
		return nil, problem(404, "workflow ativo não encontrado")
	}
	if request.ExternalInput != "" {
		ref, err := a.externalPayload(request.ExternalInput)
		if err != nil {
			return nil, err
		}
		request.Input = cloneObject(request.Input)
		request.Input["externalPayload"] = ref
	}
	switch request.Strategy {
	case "", "RETURN_EXISTING", "FAIL", "FAIL_ON_RUNNING":
	default:
		return nil, problem(400, "idempotencyStrategy não suportada")
	}
	if len(request.IdempotencyKey) > 128 || request.Version < 0 {
		return nil, problem(400, "chave de idempotência ou versão inválida")
	}
	if err := request.startRequest.validate(); err != nil {
		return nil, err
	}
	var run *Run
	apply := func(s *State, lookup startLookup) error {
		var definition Definition
		var err error
		if request.Workflow != nil {
			definition, err = importConductor(*request.Workflow, s.TaskDefinitions)
			if err == nil {
				if s.managedWorkflow(definition.Name) {
					return problem(409, "workflow com ambientes exige uma versão publicada")
				}
				err = s.preparePublication(&definition)
			}
			if err != nil {
				return problem(400, err.Error())
			}
			if request.Name != "" && request.Name != definition.Name {
				return problem(400, "nome e workflowDef divergem")
			}
		} else {
			var ok bool
			definition, ok = s.definition(request.Name, request.Version, false)
			if !ok || !actor.allowsDefinition(definition) {
				return problem(404, "workflow ativo não encontrado")
			}
		}
		idKey := fmt.Sprintf("%s/%d/%s", definition.Name, definition.Version, request.IdempotencyKey)
		if request.IdempotencyKey != "" {
			prior, _, err := lookup(idKey)
			if err != nil {
				return err
			}
			if prior != nil {
				if request.Strategy == "FAIL" || (request.Strategy == "FAIL_ON_RUNNING" && !final(prior.Status)) {
					return problem(409, "a chave já está associada a uma execução")
				}
				if request.Strategy != "FAIL_ON_RUNNING" {
					if prior.StartFingerprint != "" && prior.StartFingerprint != fingerprint(request.startRequest) {
						return problem(409, "a chave já foi usada com outra entrada")
					}
					run = prior
					return nil
				}
			}
		}
		if err := schemaViolation(definition.InputSchema, request.Input); err != nil {
			return problem(400, err.Error())
		}
		now := time.Now().UTC()
		run = s.start(definition, request.Input, request.Correlation, "", "", now)
		run.Priority, run.Domains = request.Priority, request.Domains
		if request.IdempotencyKey != "" {
			s.Idempotency[idKey] = run.ID
			run.StartFingerprint = fingerprint(request.startRequest)
		}
		s.advance(run, now)
		s.audit(actor, "run.start", "workflow", fmt.Sprintf("%s/%d", definition.Name, definition.Version), run.ID)
		return nil
	}
	// Inline definitions and keyed Conductor starts require registry lookup
	// or strategy-specific replay under the full revision fence.
	if request.Workflow == nil && request.IdempotencyKey == "" {
		if handled, err := a.store.startIndependent(request.Name, request.Version, "", func(s *State) error { return apply(s, s.lookupStart) }); handled || err != nil {
			return run, err
		}
	}
	err := a.store.updateStart(apply)
	return run, err
}

func (a *api) executeWorkflow(w http.ResponseWriter, r *http.Request) error {
	var request compatibleStartRequest
	if err := decode(w, r, &request); err != nil {
		return err
	}
	request.Name = r.PathValue("name")
	v, err := strconv.Atoi(r.PathValue("version"))
	if err != nil || v < 0 {
		return problem(400, "versão inválida")
	}
	request.Version = v
	query := r.URL.Query()
	if id := query.Get("requestId"); id != "" {
		request.IdempotencyKey = id
	}
	if strategy := query.Get("returnStrategy"); strategy != "" && strategy != "TARGET_WORKFLOW" {
		return problem(400, "returnStrategy suportada: TARGET_WORKFLOW")
	}
	wait := 10
	if value := query.Get("waitForSeconds"); value != "" {
		wait, err = strconv.Atoi(value)
		if err != nil || wait < 0 || wait > 10 {
			return problem(400, "waitForSeconds precisa estar entre 0 e 10")
		}
	}
	refs := []string{}
	for _, ref := range strings.Split(query.Get("waitUntilTaskRef"), ",") {
		if ref != "" {
			refs = append(refs, ref)
		}
	}
	run, err := a.compatibleStart(authenticatedPrincipal(r), request)
	if err != nil {
		return err
	}
	end := time.NewTimer(time.Duration(wait) * time.Second)
	ticker := time.NewTicker(150 * time.Millisecond)
	defer end.Stop()
	defer ticker.Stop()
	for {
		settled := len(refs) > 0
		for _, ref := range refs {
			if state := last(run, ref); state == nil || !final(state.Status) {
				settled = false
			}
		}
		if final(run.Status) || settled {
			respond(w, 200, compatibleRun(run, true))
			return nil
		}
		select {
		case <-r.Context().Done():
			return r.Context().Err()
		case <-end.C:
			respond(w, 200, compatibleRun(run, true))
			return nil
		case <-ticker.C:
			raw, err := a.store.read(func(s *State) any { return s.Runs[run.ID] })
			if err != nil {
				return err
			}
			var latest *Run
			if err = json.Unmarshal(raw, &latest); err != nil {
				return err
			}
			if latest == nil {
				return problem(404, "execução não encontrada")
			}
			run = latest
		}
	}
}

func (a *api) conductorDefinitions(w http.ResponseWriter, r *http.Request) error {
	if r.Method == http.MethodGet {
		return a.showActive(w, func(s *State) any {
			definitions := []Definition{}
			for _, versions := range s.Definitions {
				for _, definition := range versions {
					if !definition.Archived {
						definitions = append(definitions, definition)
					}
				}
			}
			sort.Slice(definitions, func(i, j int) bool {
				if definitions[i].Name == definitions[j].Name {
					return definitions[i].Version < definitions[j].Version
				}
				return definitions[i].Name < definitions[j].Name
			})
			result := []any{}
			for _, d := range definitions {
				if raw := s.Conductor[d.Name][d.Version]; len(raw) > 0 {
					result = append(result, raw)
				} else {
					result = append(result, conductorDefView(d))
				}
			}
			return result
		})
	}
	var raw json.RawMessage
	if err := decodeBounded(w, r, &raw, workflowDefinitionBodyLimit); err != nil {
		return err
	}
	definitions := []json.RawMessage{raw}
	if len(raw) > 0 && raw[0] == '[' {
		if err := json.Unmarshal(raw, &definitions); err != nil {
			return problem(400, "lista de definições inválida")
		}
	}
	if len(definitions) == 0 || len(definitions) > 100 {
		return problem(400, "envie entre 1 e 100 definições")
	}
	if err := a.store.updateExecution(func(s *State) error {
		for _, item := range definitions {
			var source conductorDefinition
			if err := json.Unmarshal(item, &source); err != nil {
				return problem(400, err.Error())
			}
			d, err := importConductor(source, s.TaskDefinitions)
			if err == nil {
				err = s.preparePublication(&d)
			}
			if err != nil {
				return problem(400, err.Error())
			}
			if existing, ok := s.Definitions[d.Name][d.Version]; ok && (existing.Environment != "" || d.Environment != "") {
				return problem(409, "versão protegida contra sobrescrita. Crie outra versão")
			}
			if s.DeletedDefinitions[d.Name][d.Version] {
				return problem(409, "versão excluída. Crie outra versão")
			}
			if s.Definitions[d.Name] == nil {
				s.Definitions[d.Name] = map[int]Definition{}
			}
			if s.Conductor[d.Name] == nil {
				s.Conductor[d.Name] = map[int]json.RawMessage{}
			}
			if d.Environment != source.Environment {
				var metadata map[string]json.RawMessage
				if err := json.Unmarshal(item, &metadata); err != nil {
					return err
				}
				metadata["environment"], _ = json.Marshal(d.Environment)
				item, _ = json.Marshal(metadata)
			}
			s.Definitions[d.Name][d.Version], s.Conductor[d.Name][d.Version] = d, item
			s.audit(authenticatedPrincipal(r), "workflow.import", "workflow", fmt.Sprintf("%s/%d", d.Name, d.Version), "")
		}
		return nil
	}); err != nil {
		return err
	}
	respond(w, 200, nil)
	return nil
}

func (a *api) bulkRuns(w http.ResponseWriter, r *http.Request) error {
	var request struct {
		Action string   `json:"action"`
		IDs    []string `json:"ids"`
	}
	legacy := strings.HasPrefix(r.URL.Path, "/api/workflow/bulk/")
	if legacy {
		if err := decode(w, r, &request.IDs); err != nil {
			return err
		}
		request.Action = r.PathValue("action")
	} else if err := decode(w, r, &request); err != nil {
		return err
	}
	if request.Action == "terminate" {
		request.Action = "cancel"
	}
	switch request.Action {
	case "pause", "resume", "cancel", "restart", "retry":
	default:
		return problem(400, "ação em lote desconhecida")
	}
	if len(request.IDs) == 0 || len(request.IDs) > 100 {
		return problem(400, "envie entre 1 e 100 IDs")
	}
	results := map[string]string{}
	failures := map[string]string{}
	if err := a.store.update(func(s *State) error {
		now := time.Now().UTC()
		seen := map[string]bool{}
		for _, id := range request.IDs {
			if seen[id] {
				continue
			}
			seen[id] = true
			run := s.Runs[id]
			if run == nil {
				failures[id] = "execução não encontrada"
				continue
			}
			next, err := s.action(run, request.Action, now)
			if err != nil {
				failures[id] = err.Error()
			} else {
				results[id] = next.ID
				s.audit(authenticatedPrincipal(r), "run."+request.Action, "run", id, next.ID)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if legacy {
		succeeded := []string{}
		for id := range results {
			succeeded = append(succeeded, id)
		}
		sort.Strings(succeeded)
		respond(w, 200, Object{"bulkSuccessfulResults": succeeded, "bulkErrorResults": failures})
	} else {
		respond(w, 200, Object{"successful": results, "errors": failures})
	}
	return nil
}
