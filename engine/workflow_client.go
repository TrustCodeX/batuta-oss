package main

import (
	"fmt"
	"net/http"
	"strings"
)

const workflowClientRole = "workflow-client"
const approvalClientRole = "approval-client"
const decisionClientRole = "decision-client"

type scopedClientAccess struct {
	token string
	names map[string]bool
}

func newWorkflowClientAccess(token, names string, reserved ...string) (scopedClientAccess, error) {
	return newScopedClientAccess(token, names, "workflows", reserved...)
}

func newScopedClientAccess(token, names, resource string, reserved ...string) (scopedClientAccess, error) {
	if token == "" && names == "" {
		return scopedClientAccess{}, nil
	}
	if len(token) < 24 {
		return scopedClientAccess{}, fmt.Errorf("o token do cliente precisa de no mínimo 24 caracteres")
	}
	if strings.HasPrefix(token, workerTokenPrefix) {
		return scopedClientAccess{}, fmt.Errorf("o token do cliente não pode usar o prefixo reservado aos workers")
	}
	for _, other := range reserved {
		if secretEqual(token, other) {
			return scopedClientAccess{}, fmt.Errorf("o token do cliente precisa ser separado dos demais tokens")
		}
	}
	allowed := map[string]bool{}
	for _, name := range strings.Split(names, ",") {
		name = strings.TrimSpace(name)
		if !validName.MatchString(name) {
			return scopedClientAccess{}, fmt.Errorf("informe nomes de %s válidos", resource)
		}
		allowed[name] = true
	}
	return scopedClientAccess{token: token, names: allowed}, nil
}

func (p principal) allowsWorkflow(name string) bool {
	return (p.Role != workflowClientRole && p.Role != approvalClientRole) || p.Workflows[name]
}

func workflowClientRoute(pattern string, r *http.Request) bool {
	switch pattern {
	case "POST /api/workflow/{name}", "GET /api/metadata/workflow/{name}",
		"GET /api/workflow/{id}", "GET /api/workflow/search", "DELETE /api/workflow/{id}",
		"GET /api/workflows/{name}/{version}/graph/mermaid", "GET /api/runs/{id}/diagram",
		"GET /api/runs/{id}/graph/mermaid", "GET /api/runs/{id}/steps/{ref}", "POST /api/runs/{id}/steps/{ref}/skip":
		return true
	case "POST /api/workflow/{id}/{action}":
		return r.PathValue("action") == "retry"
	default:
		return false
	}
}
