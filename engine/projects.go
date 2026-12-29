package main

import (
	"net/http"
	"sort"
	"strings"
)

type Project struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

type projectView struct {
	Project
	Workflows []string `json:"workflows"`
}

func (a *api) projects(w http.ResponseWriter, r *http.Request) error {
	return a.showActive(w, func(s *State) any {
		members := make(map[string][]string)
		for workflow, project := range s.WorkflowProjects {
			members[project] = append(members[project], workflow)
		}
		items := make([]projectView, 0, len(s.Projects))
		for _, p := range s.Projects {
			names := members[p.ID]
			if names == nil {
				names = []string{}
			}
			sort.Strings(names)
			items = append(items, projectView{p, names})
		}
		sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
		return items
	})
}

func (a *api) putProject(w http.ResponseWriter, r *http.Request) error {
	value := Project{}
	if err := decode(w, r, &value); err != nil {
		return err
	}
	id := r.PathValue("id")
	if !validName.MatchString(id) || value.ID != "" && value.ID != id {
		return problem(400, "ID de projeto inválido ou diferente da URL")
	}
	value.ID = id
	value.Name = strings.TrimSpace(value.Name)
	value.Description = strings.TrimSpace(value.Description)
	if len(value.Name) == 0 || len(value.Name) > 160 || len(value.Description) > 2000 {
		return problem(400, "informe um nome de até 160 bytes e uma descrição de até 2000 bytes")
	}
	if err := a.store.updateActive(func(s *State) error {
		if current, exists := s.Projects[id]; exists && current == value {
			return nil
		}
		s.Projects[id] = value
		s.audit(authenticatedPrincipal(r), "project.save", "project", id, "")
		return nil
	}); err != nil {
		return err
	}
	respond(w, 200, value)
	return nil
}

func (s *State) assignProject(actor principal, workflow, project string) error {
	if project != "" {
		if _, exists := s.Projects[project]; !exists {
			return problem(404, "projeto não encontrado")
		}
	}
	if s.WorkflowProjects[workflow] == project {
		return nil
	}
	if project == "" {
		delete(s.WorkflowProjects, workflow)
	} else {
		s.WorkflowProjects[workflow] = project
	}
	s.audit(actor, "workflow.project", "workflow", workflow, project)
	return nil
}

func (a *api) putWorkflowProject(w http.ResponseWriter, r *http.Request) error {
	var value struct {
		ConfirmProductionVersion int     `json:"confirmProductionVersion,omitempty"`
		Project                  *string `json:"project"`
	}
	if err := decode(w, r, &value); err != nil {
		return err
	}
	if value.Project == nil {
		return problem(400, "informe project como ID ou uma string vazia para desassociar")
	}
	name := r.PathValue("name")
	if err := a.store.updateActive(func(s *State) error {
		if len(s.Definitions[name]) == 0 {
			return problem(404, "workflow não encontrado")
		}
		if s.productionVersion(name) != value.ConfirmProductionVersion {
			return problem(409, "confirme a versão atual de produção para alterar o projeto")
		}
		return s.assignProject(authenticatedPrincipal(r), name, *value.Project)
	}); err != nil {
		return err
	}
	respond(w, 204, nil)
	return nil
}
