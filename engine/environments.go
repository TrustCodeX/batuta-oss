package main

import (
	"encoding/json"
	"fmt"
	"net/http"
)

const production = "production"

// Unclassified definitions and credentials retain the original installation's
// integrations. A versionless start never selects a development version.
func integrationEnvironment(environment string) string {
	if environment == "" {
		return production
	}
	return environment
}

func validEnvironment(environment string) bool {
	switch environment {
	case "", "dev", "sandbox", production:
		return true
	}
	return false
}

func (s *State) definitionIn(name string, version int, environment string, archived bool) (Definition, bool) {
	if version > 0 {
		d, ok := s.definition(name, version, archived)
		return d, ok && integrationEnvironment(d.Environment) == integrationEnvironment(environment)
	}
	var latest Definition
	for _, d := range s.Definitions[name] {
		if !archived && d.Archived || integrationEnvironment(d.Environment) != integrationEnvironment(environment) {
			continue
		}
		if latest.Version == 0 || d.Environment == production && latest.Environment == "" ||
			d.Environment == latest.Environment && d.Version > latest.Version {
			latest = d
		}
	}
	return latest, latest.Version > 0
}

func (s *State) productionVersion(name string) int {
	d, _ := s.definitionIn(name, 0, production, false)
	if d.Environment == production {
		return d.Version
	}
	return 0
}

func (s *State) nextWorkflowVersion(name string) int {
	last := 0
	for v := range s.Definitions[name] {
		last = max(last, v)
	}
	for v := range s.DeletedDefinitions[name] {
		last = max(last, v)
	}
	return last + 1
}

func (s *State) managedWorkflow(name string) bool {
	for _, d := range s.Definitions[name] {
		if d.Environment != "" {
			return true
		}
	}
	return false
}

func (s *State) preparePublication(d *Definition) error {
	// Leave room for automatic promotions and keep version numbers exact in the console.
	if d.Version > 1<<31-1 {
		return fmt.Errorf("versão acima do limite de publicação")
	}
	if d.PromotedFrom != 0 || d.Environment == production || !validEnvironment(d.Environment) {
		return fmt.Errorf("publique em dev ou sandbox. Produção exige promoção")
	}
	if d.Environment == "" && s.managedWorkflow(d.Name) {
		d.Environment = "dev"
	}
	return s.pinDefinition(d)
}

func protectedWorkflow() error {
	return problem(409, "versão de produção protegida. Publique outra versão e promova após os testes")
}

type promotionRequest struct {
	ConfirmName               string            `json:"confirmName"`
	Tested                    bool              `json:"tested"`
	ExpectedProductionVersion *int              `json:"expectedProductionVersion"`
	ExtensionCredentials      map[string]string `json:"extensionCredentials,omitempty"`
}

func (a *api) promoteWorkflow(w http.ResponseWriter, r *http.Request) error {
	actor := authenticatedPrincipal(r)
	if actor.Role != "admin" {
		return problem(403, "apenas administradores podem promover workflows")
	}
	name := r.PathValue("name")
	v, err := version(r)
	if err != nil {
		return err
	}
	var req promotionRequest
	if err := decode(w, r, &req); err != nil {
		return err
	}
	if req.ConfirmName != name || !req.Tested || req.ExpectedProductionVersion == nil || *req.ExpectedProductionVersion < 0 {
		return problem(400, "confirme o nome, os testes e a versão atual de produção (0 para a primeira)")
	}
	var target Definition
	err = a.store.updateExecution(func(s *State) error {
		source, found := s.definition(name, v, true)
		if !found {
			return problem(404, "versão não encontrada")
		}
		if source.Archived {
			return problem(409, "versão arquivada")
		}
		current := s.productionVersion(name)
		if current != *req.ExpectedProductionVersion || current == v {
			return problem(409, "produção já foi atualizada. Confira as versões antes de confirmar")
		}
		// An unclassified live version can be protected in place. Otherwise
		// keep the source (and any pinned schedules) in its own environment.
		raw, err := json.Marshal(source)
		if err != nil {
			return err
		}
		if err = json.Unmarshal(raw, &target); err != nil {
			return err
		}
		target.Environment = production
		if source.Environment != "" || current != 0 {
			target.Version, target.PromotedFrom = s.nextWorkflowVersion(name), v
			if target.Version < 1 {
				return problem(409, "limite de versões atingido")
			}
		}
		if target.Version == v && len(req.ExtensionCredentials) != 0 {
			return problem(400, "a proteção da versão em uso mantém as instalações existentes")
		}
		if err := s.prepareProduction(target.Steps, req.ExtensionCredentials); err != nil {
			return err
		}
		if target.FailureWorkflow != "" {
			if _, ok := s.definitionIn(target.FailureWorkflow, 0, production, false); !ok {
				return problem(409, "workflow de falha indisponível em produção")
			}
		}
		if conductor := s.Conductor[name][v]; len(conductor) > 0 {
			var metadata map[string]json.RawMessage
			if err := json.Unmarshal(conductor, &metadata); err != nil {
				return err
			}
			metadata["version"], _ = json.Marshal(target.Version)
			metadata["environment"], _ = json.Marshal(production)
			updated, err := json.Marshal(metadata)
			if err != nil {
				return err
			}
			s.Conductor[name][target.Version] = updated
		}
		s.Definitions[name][target.Version] = target
		from := source.Environment
		if from == "" {
			from = "sem classificação"
		}
		s.audit(actor, "workflow.promote", "workflow", fmt.Sprintf("%s/%d · origem %s v%d · produção anterior v%d · teste confirmado", name, target.Version, from, v, current), "")
		return nil
	})
	if err != nil {
		return err
	}
	respond(w, 200, target)
	return nil
}

// Remap only the installation IDs. Never import the source environment's
// settings, schema revisions or workflow payload from the promotion request.
func (s *State) prepareProduction(steps []Step, credentials map[string]string) error {
	for _, step := range steps {
		if step.Workflow != "" && (step.Type == "SUB_WORKFLOW" || step.Type == "START_WORKFLOW") {
			if _, ok := s.definitionIn(step.Workflow, step.Version, production, false); !ok {
				return problem(409, "subworkflow indisponível em produção para a etapa "+step.ID)
			}
		}
		if b := step.Extension; b != nil {
			if replacement := credentials[b.Credential]; b.Credential != "" && replacement != "" {
				b.Credential = replacement
			}
			for i, ch := range b.Channels {
				if replacement := credentials[ch.Credential]; replacement != "" {
					b.Channels[i].Credential = replacement
				}
			}
			if err := s.validateExtension(step, production); err != nil {
				return problem(409, step.ID+": "+err.Error())
			}
		}
		if step.Loop != nil {
			if err := s.prepareProduction(step.Loop.Body, credentials); err != nil {
				return err
			}
		}
	}
	return nil
}
