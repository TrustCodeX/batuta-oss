package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

//go:embed openapi.json
var openAPIDocument []byte

var releaseOpenAPI = sync.OnceValues(func() (json.RawMessage, error) {
	return versionOpenAPI(buildVersion)
})

func versionOpenAPI(version string) (json.RawMessage, error) {
	var document map[string]json.RawMessage
	if err := json.Unmarshal(openAPIDocument, &document); err != nil {
		return nil, err
	}
	var info map[string]string
	if err := json.Unmarshal(document["info"], &info); err != nil {
		return nil, err
	}
	info["version"] = strings.TrimPrefix(version, "v")
	metadata, err := json.Marshal(info)
	if err != nil {
		return nil, err
	}
	document["info"] = metadata
	return json.Marshal(document)
}

type api struct {
	store  *Store
	admin  string
	worker string
}

type apiError struct {
	status  int
	message string
}

func (e apiError) Error() string               { return e.message }
func problem(status int, message string) error { return apiError{status, message} }

func (a *api) router() http.Handler { return a.routerWithReporter(nil) }

func (a *api) routerWithReporter(report errorReporter) http.Handler {
	mux := http.NewServeMux()
	metrics := newRequestMetrics(a.store)
	metrics.report = report
	mux.HandleFunc("GET /metrics", a.serveMetrics(metrics.scrape))
	mux.HandleFunc("GET /api/metrics", a.serveMetrics(metrics.scrape))
	mux.HandleFunc("GET /api/auth/config", a.authConfig)
	mux.HandleFunc("GET /api/auth/login", a.authLogin)
	mux.HandleFunc("GET /api/auth/callback", a.authCallback)
	mux.HandleFunc("POST /api/auth/local/login", a.localLogin)
	mux.HandleFunc("POST /api/auth/logout", a.authLogout)
	live := func(w http.ResponseWriter, _ *http.Request) { respond(w, 200, Object{"status": "ok"}) }
	mux.HandleFunc("GET /healthz", live)
	mux.HandleFunc("GET /api/live", live)
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if err := a.store.ready(); err != nil {
			respond(w, 503, Object{"status": "unavailable", "storage": "down"})
			return
		}
		backend := "file"
		if a.store.pg != nil {
			backend = "postgresql"
		}
		respond(w, 200, Object{"status": "ok", "storage": "up", "backend": backend})
	})
	mux.HandleFunc("GET /api/health", func(w http.ResponseWriter, _ *http.Request) {
		if err := a.store.ready(); err != nil {
			respond(w, 503, Object{"status": "storage unavailable"})
			return
		}
		respond(w, 200, Object{"status": "ok", "version": buildVersion, "revision": buildRevision})
	})
	routes := []struct {
		pattern string
		handler func(http.ResponseWriter, *http.Request) error
	}{
		{"POST /api/meta/import", a.conductorImport},
		{"POST /api/metadata/workflow", a.conductorImport},
		{"PUT /api/metadata/workflow", a.conductorDefinitions},
		{"GET /api/metadata/workflow", a.conductorDefinitions},
		{"DELETE /api/metadata/workflow/{name}/{version}", a.archive},
		{"GET /api/metadata/workflow/{name}", a.conductorMetadata},
		{"GET /api/metadata/taskdefs", a.conductorTaskDefs},
		{"POST /api/metadata/taskdefs", a.conductorTaskDefs},
		{"POST /api/workflow", a.conductorStartBody},
		{"POST /api/workflow/{name}", a.conductorStart},
		{"POST /api/workflow/execute/{name}/{version}", a.executeWorkflow},
		{"PUT /api/workflow/bulk/{action}", a.bulkRuns},
		{"POST /api/workflow/test", a.dryRun},
		{"GET /api/workflow/{id}", a.conductorRun},
		{"GET /api/workflow/search", a.conductorSearch},
		{"GET /api/workflow/{first}/{second}", a.compatibleGet},
		{"GET /api/workflow/{name}/correlated/{correlation}", a.conductorCorrelations},
		{"POST /api/workflow/{name}/correlated", a.conductorCorrelations},
		{"POST /api/workflow/{id}/rerun", a.rerun},
		{"POST /api/workflow/{id}/resetcallbacks", a.resetCallbacks},
		{"PUT /api/workflow/{id}/skiptask/{ref}", a.skipTask},
		{"PUT /api/workflow/{first}/{second}", a.compatiblePut},
		{"POST /api/workflow/{id}/{action}", a.conductorAction},
		{"DELETE /api/workflow/{id}", a.conductorAction},
		{"GET /api/tasks/{first}/{second}", a.conductorTaskAction},
		{"GET /api/tasks/poll/batch/{queue}", a.conductorBatchPoll},
		{"POST /api/tasks/{id}/ack", a.conductorAck},
		{"GET /api/tasks/{id}", a.conductorTask},
		{"GET /api/tasks/search", a.taskSearch},

		{"POST /api/tasks/{id}/log", a.conductorLogs},
		{"GET /api/tasks/queue/sizes", a.conductorQueueSizes},
		{"GET /api/tasks/queue/polldata", a.conductorPollData},
		{"GET /api/tasks/queue/polldata/all", a.conductorPollData},
		{"GET /api/metadata/taskdefs/{name}", a.getTaskDef},
		{"DELETE /api/metadata/taskdefs/{name}", a.deleteTaskDef},
		{"PUT /api/metadata/taskdefs", a.putTaskDef},
		{"POST /api/tasks", a.conductorUpdate},
		{"POST /api/tasks/{id}/{status}/signal", a.conductorSignal},
		{"POST /api/tasks/{id}/{status}/signal/sync", a.conductorSignal},
		{"GET /api/event", a.eventHandlers},
		{"GET /api/event/{event}", a.eventHandlers},
		{"POST /api/event", a.eventHandlers},
		{"PUT /api/event", a.eventHandlers},
		{"DELETE /api/event/{name}", a.deleteEventHandler},
		{"GET /api/events/executions", a.eventExecutions},
		{"GET /api/events/executions/search", a.searchEventExecutions},
		{"GET /api/session", func(w http.ResponseWriter, r *http.Request) error {
			respond(w, 200, authenticatedPrincipal(r))
			return nil
		}},
		{"GET /api/users", a.listLocalUsers},
		{"POST /api/users", a.createLocalUser},
		{"PATCH /api/users/{username}", a.updateLocalUser},
		{"GET /api/decisions", a.listDecisions},
		{"GET /api/decisions/{name}/{version}", a.getDecision},
		{"PUT /api/decisions/{name}/{version}", a.publishDecision},
		{"POST /api/decisions/preview", a.previewDecision},
		{decisionEvaluationRoute, a.evaluateDecision},
		{"GET /api/workflows", a.definitions},
		{"GET /api/workflow-catalog", a.workflowCatalog},
		{"GET /api/project-summaries", a.projectSummaries},
		{"GET /api/workflows/{name}/concurrency", a.getWorkflowConcurrency},
		{"PUT /api/workflows/{name}/concurrency", a.putWorkflowConcurrency},
		{"GET /api/projects", a.projects},
		{"PUT /api/projects/{id}", a.putProject},
		{"PUT /api/workflows/{name}/project", a.putWorkflowProject},
		{"POST /api/workflows/validate", a.validateWorkflow},
		{"POST /api/workflows/test-step", a.testStep},
		{"GET /api/workflows/{name}/versions", a.workflowVersions},
		{"GET /api/workflows/{name}/diff", a.workflowDiff},
		{"GET /api/overview", a.overview},
		{"GET /api/audit", a.auditEntries},
		{"GET /api/openapi.json", func(w http.ResponseWriter, r *http.Request) error {
			document, err := releaseOpenAPI()
			if err != nil {
				return err
			}
			respond(w, 200, document)
			return nil
		}},
		{"POST /api/payloads", a.payloadWrite},
		{"GET /api/payloads/{id}", a.payloadRead},
		{"POST /api/worker/tasks/{task}/payloads", a.payloadWrite},
		{"GET /api/worker/tasks/{task}/payload/{id}", a.payloadRead},
		{"PUT /api/workflows/{name}/{version}", a.putDefinition},
		{"GET /api/workflows/{name}/{version}", a.getDefinition},
		{"GET /api/workflows/{name}/{version}/graph/mermaid", a.definitionMermaid},
		{"DELETE /api/workflows/{name}/{version}", a.deleteDefinition},
		{"POST /api/workflow-deletions", a.enqueueDefinitionDeletions},
		{"GET /api/workflow-deletions", a.definitionDeletions},
		{"POST /api/workflows/{name}/{version}/archive", a.archive},
		{"POST /api/workflows/{name}/{version}/promote", a.promoteWorkflow},
		{"POST /api/workflows/{name}/{version}/start", a.start},
		{"POST /api/workflows/{name}/{version}/test", a.dryRun},
		{"GET /api/runs", a.runs},
		{"POST /api/runs/bulk", a.bulkRuns},
		{"POST /api/runs/delete", a.deleteRuns},
		{"DELETE /api/runs/{id}", a.deleteRuns},
		{"GET /api/exports/deletions/{file}", a.deletionExport},
		{"GET /api/runs/{id}", a.run},
		{"GET /api/runs/{id}/changes", a.runChanges},
		{"GET /api/runs/{id}/graph", a.runGraph},
		{"GET /api/runs/{id}/diagram", a.diagram},
		{"GET /api/runs/{id}/graph/mermaid", a.diagram},
		{"GET /api/runs/{id}/steps/{ref}", a.externalStep},
		{"POST /api/runs/{id}/steps/{ref}/skip", a.skipExternalStep},
		{"GET /api/runs/{id}/relations", a.runRelations},
		{"GET /api/runs/{id}/tasks", a.runTasks},
		{"GET /api/runs/{id}/history", a.runHistory},
		{"GET /api/runs/{id}/worker-logs", a.runWorkerLogs},
		{"GET /api/runs/{id}/signals", a.listRunSignals},
		{"POST /api/runs/{id}/signals", a.sendRunSignal},
		{"GET /api/runs/{id}/signals/{signal}", a.getRunSignal},
		{"GET /api/task-attempts/{id}", a.taskAttempt},
		{"GET /api/task-attempts/failures", a.workerFailures},
		{"GET /api/task-attempts/{id}/logs", a.taskAttemptLogs},
		{"POST /api/runs/{id}/{action}", a.action},
		{"POST /api/runs/{id}/rerun", a.rerun},
		{"POST /api/runs/{id}/skip/{ref}", a.skipTask},
		{"GET /api/human-tasks", a.humanInbox},
		{"POST /api/tasks/{id}/resolve", a.resolveHuman},
		{"GET /api/workers", a.workers},
		{"GET /api/extensions", a.extensions},
		{"POST /api/worker/extension", a.extensionHTTP},
		{"GET /api/settings", a.listSettings},
		{"PUT /api/settings/{name}", a.putSetting},
		{"DELETE /api/settings/id/{id}", a.deleteSetting},
		{"POST /api/worker/tasks/{id}/settings", a.resolveSettingsHTTP},
		{"GET /api/worker-credentials", a.workerCredentials},
		{"POST /api/worker-credentials", a.createWorkerCredential},
		{"GET /api/worker-credentials/{id}", a.getWorkerCredential},
		{"POST /api/worker-credentials/{id}/revoke", a.revokeWorkerCredential},
		{"GET /api/queues", a.queues},
		{"GET /api/queues/{queue}", a.queueOverview},
		{"PUT /api/queues/{queue}/pause", a.setQueuePause},
		{"GET /api/queues/{queue}/transport", a.queueTransport},
		{"PUT /api/queues/{queue}/transport", a.queueTransport},
		{"POST /api/queues/{queue}/transport/test", a.queueTransport},
		{"GET /api/queues/{queue}/tasks", a.queueTasks},
		{"GET /api/events", a.events},
		{"GET /api/events/search", a.searchEvents},
		{"GET /api/events/{id}/detail", a.eventDetail},
		{"GET /api/webhooks", a.webhooks},
		{"PUT /api/webhooks/{name}", a.putWebhook},
		{"POST /api/webhooks/{name}/rotate", a.rotateWebhook},
		{"DELETE /api/webhooks/{name}", a.deleteWebhook},
		{"POST /api/hooks/{name}", a.externalHook},
		{"POST /api/events", a.event},
		{"GET /api/triggers", a.triggers},
		{"GET /api/schedules", a.schedules},
		{"GET /api/schedules/{name}", a.getSchedule},
		{"POST /api/schedules/preview", a.previewNativeSchedule},
		{"GET /api/scheduler/schedules", a.compatibleSchedules},
		{"GET /api/scheduler/schedules/{name}", a.compatibleSchedules},
		{"GET /api/scheduler/schedules/search", a.compatibleSchedulesSearch},
		{"POST /api/scheduler/schedules", a.compatibleSchedules},
		{"DELETE /api/scheduler/schedules/{name}", a.compatibleDeleteSchedule},
		{"PUT /api/scheduler/schedules/{name}/{action}", a.compatibleToggleSchedule},
		{"PUT /api/scheduler/bulk/{action}", a.compatibleBulkSchedules},
		{"GET /api/scheduler/nextFewSchedules", a.previewSchedule},
		{"GET /api/scheduler/search/executions", a.scheduleExecutions},
		{"PUT /api/schedules/{name}", a.putSchedule},
		{"DELETE /api/schedules/{name}", a.deleteSchedule},
		{"POST /api/schedules/{name}/run", a.runSchedule},
		{"GET /api/schema", a.schemas},
		{"POST /api/schema", a.putSchema},
		{"GET /api/schema/{name}", a.getSchema},
		{"GET /api/schema/{name}/{version}", a.getSchema},
		{"PUT /api/triggers/{name}", a.trigger},
		{"DELETE /api/triggers/{name}", a.deleteTrigger},
		{"POST /api/worker/poll/{queue}", a.poll},
		{"POST /api/worker/poll/{queue}/batch", a.poll},
		{"POST /api/worker/tasks/{id}/{action}", a.updateTask},
	}
	for _, route := range routes {
		worker := strings.Contains(route.pattern, " /api/worker/") || strings.Contains(route.pattern, " /api/tasks/poll/") || route.pattern == "POST /api/tasks/{id}/ack"
		mux.HandleFunc(route.pattern, func(w http.ResponseWriter, r *http.Request) {
			var role principal
			if route.pattern != "POST /api/hooks/{name}" {
				workerRoute := worker || (route.pattern == "GET /api/tasks/{first}/{second}" && r.PathValue("first") == "poll")
				workerUpdate := route.pattern == "POST /api/tasks" || route.pattern == "POST /api/tasks/{id}/log"
				var err error
				role, err = a.httpPrincipal(r, workerRoute, workerUpdate)
				if err != nil {
					respond(w, http.StatusServiceUnavailable, Object{"error": "sessão indisponível"})
					return
				}
				if role.Role == "" {
					respond(w, http.StatusUnauthorized, Object{"error": "token de acesso inválido"})
					return
				}
				if (role.Method == "oidc" || role.Method == "local") && r.Method != http.MethodGet && r.Method != http.MethodHead &&
					r.Header.Get("Origin") != a.store.sessionOrigin() {
					respond(w, http.StatusForbidden, Object{"error": "origem da sessão inválida"})
					return
				}
				if role.Role == workflowClientRole && !workflowClientRoute(route.pattern, r) {
					respond(w, http.StatusForbidden, Object{"error": "operação fora do escopo do cliente de workflow"})
					return
				}
				if role.Role == approvalClientRole && route.pattern != "POST /api/tasks" {
					respond(w, http.StatusForbidden, Object{"error": "operação fora do escopo do cliente de aprovação"})
					return
				}
				if role.Role == decisionClientRole && route.pattern != decisionEvaluationRoute {
					respond(w, http.StatusForbidden, Object{"error": "operação fora do escopo do cliente de decisões"})
					return
				}
				if role.Role == "viewer" && !viewerCanRead(route.pattern) || role.Role == "developer" && !developerRoute(route.pattern) {
					respond(w, http.StatusForbidden, Object{"error": "operação exige acesso administrativo"})
					return
				}
			}
			r = r.WithContext(context.WithValue(r.Context(), principalContextKey{}, role))
			if err := route.handler(w, r); err != nil {
				var known apiError
				if errors.As(err, &known) {
					respond(w, known.status, Object{"error": known.message})
					return
				}
				log.Printf("request %s: %v", route.pattern, err)
				respond(w, 500, Object{"error": "falha interna no motor"})
			}
		})
	}
	return metrics.instrument(mux)
}

func secretEqual(provided, expected string) bool {
	if expected == "" {
		return false
	}
	a, b := sha256.Sum256([]byte(provided)), sha256.Sum256([]byte(expected))
	return subtle.ConstantTimeCompare(a[:], b[:]) == 1
}

func respond(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if body != nil {
		json.NewEncoder(w).Encode(body)
	}
}

func decode(w http.ResponseWriter, r *http.Request, out any) error {
	return decodeBounded(w, r, out, 1<<20)
}

const workflowDefinitionBodyLimit = 4 << 20

func decodeBounded(w http.ResponseWriter, r *http.Request, out any, limit int64) error {
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(out); err != nil {
		return problem(400, "JSON inválido: "+err.Error())
	}
	if d.Decode(new(any)) != io.EOF {
		return problem(400, "envie um único objeto JSON")
	}
	return nil
}

func (a *api) show(w http.ResponseWriter, fn func(*State) any) error {
	value, err := a.store.read(fn)
	return showState(w, value, err)
}

func (a *api) showActive(w http.ResponseWriter, fn func(*State) any) error {
	value, err := a.store.readActive(fn)
	return showState(w, value, err)
}

func showState(w http.ResponseWriter, value json.RawMessage, err error) error {
	if err != nil {
		return err
	}
	if string(value) == "null" {
		return problem(404, "registro não encontrado")
	}
	respond(w, 200, value)
	return nil
}

func (a *api) definitions(w http.ResponseWriter, r *http.Request) error {
	return a.showActive(w, func(s *State) any {
		ds := []Definition{}
		for _, versions := range s.Definitions {
			for _, d := range versions {
				ds = append(ds, d)
			}
		}
		sort.Slice(ds, func(i, j int) bool {
			if ds[i].Name == ds[j].Name {
				return ds[i].Version > ds[j].Version
			}
			return ds[i].Name < ds[j].Name
		})
		return ds
	})
}

func version(r *http.Request) (int, error) {
	return strictVersion(r.PathValue("version"))
}

func strictVersion(value string) (int, error) {
	v, err := strconv.Atoi(value)
	if err != nil || v < 1 {
		return 0, problem(400, "versão precisa ser um inteiro positivo")
	}
	return v, nil
}

func (a *api) getDefinition(w http.ResponseWriter, r *http.Request) error {
	v, err := version(r)
	if err != nil {
		return err
	}
	return a.showWorkflow(w, r, func(s *State) any {
		d, ok := s.definition(r.PathValue("name"), v, true)
		if !ok {
			return nil
		}
		return d
	})
}

func (a *api) putDefinition(w http.ResponseWriter, r *http.Request) error {
	v, err := version(r)
	if err != nil {
		return err
	}
	var d Definition
	if err = decodeBounded(w, r, &d, workflowDefinitionBodyLimit); err != nil {
		return err
	}
	if (d.Name != "" && d.Name != r.PathValue("name")) || (d.Version != 0 && d.Version != v) {
		return problem(400, "nome e versão divergem da URL")
	}
	d.Name, d.Version, d.Archived = r.PathValue("name"), v, false
	actor := authenticatedPrincipal(r)
	if err := actor.checkDevelopment(d.Environment); err != nil {
		return err
	}
	if err = validate(d); err != nil {
		return problem(400, err.Error())
	}
	err = a.store.updateExecution(func(s *State) error {
		if s.Definitions[d.Name] == nil {
			s.Definitions[d.Name] = map[int]Definition{}
		}
		if _, ok := s.Definitions[d.Name][d.Version]; ok || s.DeletedDefinitions[d.Name][d.Version] {
			return problem(409, "versão já publicada. Crie outra versão")
		}
		if err := s.preparePublication(&d); err != nil {
			return problem(400, err.Error())
		}
		if projects, hasProject := r.URL.Query()["project"]; hasProject {
			if len(projects) != 1 {
				return problem(400, "informe apenas um projeto")
			}
			if actor.Role == "developer" && len(s.Definitions[d.Name]) > 0 && s.WorkflowProjects[d.Name] != projects[0] {
				return problem(403, "apenas administradores podem mover um workflow entre projetos")
			}
			if s.productionVersion(d.Name) != 0 && s.WorkflowProjects[d.Name] != projects[0] {
				return problem(409, "altere o projeto separadamente e confirme a versão de produção")
			}
			if err := s.assignProject(authenticatedPrincipal(r), d.Name, projects[0]); err != nil {
				return err
			}
		}
		s.Definitions[d.Name][d.Version] = d
		s.audit(authenticatedPrincipal(r), "workflow.publish", "workflow", fmt.Sprintf("%s/%d", d.Name, d.Version), "")
		return nil
	})
	if err != nil {
		return err
	}
	respond(w, 201, d)
	return nil
}

func (a *api) archive(w http.ResponseWriter, r *http.Request) error {
	v, err := version(r)
	if err != nil {
		return err
	}
	err = a.store.updateExecution(func(s *State) error {
		d, ok := s.definition(r.PathValue("name"), v, true)
		if !ok {
			return problem(404, "workflow não encontrado")
		}
		if err := authenticatedPrincipal(r).checkDevelopment(d.Environment); err != nil {
			return err
		}
		if d.Environment == production {
			return protectedWorkflow()
		}
		if d.Archived {
			return nil
		}
		d.Archived = true
		s.Definitions[d.Name][d.Version] = d
		s.audit(authenticatedPrincipal(r), "workflow.archive", "workflow", fmt.Sprintf("%s/%d", d.Name, d.Version), "")
		return nil
	})
	if err != nil {
		return err
	}
	respond(w, 204, nil)
	return nil
}

func (a *api) start(w http.ResponseWriter, r *http.Request) error {
	v, err := version(r)
	if err != nil {
		return err
	}
	var request startRequest
	if err := decode(w, r, &request); err != nil {
		return err
	}
	run, status, err := a.startWorkflow(authenticatedPrincipal(r), r.PathValue("name"), v, r.Header.Get("Idempotency-Key"), request)
	if err != nil {
		return err
	}
	respond(w, status, run)
	return nil
}

func (a *api) startWorkflow(actor principal, name string, v int, key string, request startRequest) (*Run, int, error) {
	if !validName.MatchString(name) || v < 1 {
		return nil, 0, problem(400, "nome ou versão de workflow inválido")
	}
	if len(key) > 128 {
		return nil, 0, problem(400, "idempotency key muito longa")
	}
	if err := request.validate(); err != nil {
		return nil, 0, err
	}
	fingerprint := fingerprint(request)

	var run *Run
	var status = 201
	idKey := ""
	if key != "" {
		idKey = fmt.Sprintf("%s/%d/%s", name, v, key)
	}
	apply := func(s *State, lookup startLookup) error {
		if err := actor.checkDevelopment(s.Definitions[name][v].Environment); err != nil {
			return err
		}
		if key != "" {
			prior, found, err := lookup(idKey)
			if err != nil {
				return err
			}
			if found {
				run = prior
				if run != nil {
					if run.StartFingerprint != "" && run.StartFingerprint != fingerprint {
						return problem(409, "a chave já foi usada com outra entrada")
					}
					status = 200
					return nil
				}
				return problem(410, "a execução associada à chave de idempotência foi removida")
			}
		}
		d, ok := s.definition(name, v, false)
		if !ok {
			return problem(404, "workflow ativo não encontrado")
		}
		if err := schemaViolation(d.InputSchema, request.Input); err != nil {
			return problem(400, err.Error())
		}
		now := time.Now().UTC()
		run = s.start(d, request.Input, request.Correlation, "", "", now)
		run.Priority, run.Domains = request.Priority, request.Domains
		if key != "" {
			run.StartFingerprint = fingerprint
			s.Idempotency[idKey] = run.ID
		}
		s.advance(run, now)
		s.audit(actor, "run.start", "workflow", fmt.Sprintf("%s/%d", d.Name, d.Version), run.ID)
		return nil
	}
	// An independent key replay can load only the previous run. Developers
	// must check the registered environment before even returning a replay.
	if actor.Role != "developer" || idKey == "" {
		if handled, err := a.store.startIndependent(name, v, idKey, func(s *State) error { return apply(s, s.lookupStart) }); handled || err != nil {
			return run, status, err
		}
	}
	err := a.store.updateStart(apply)
	return run, status, err
}

type summary struct {
	Environment    string    `json:"environment,omitempty"`
	ID             string    `json:"id"`
	Name           string    `json:"name"`
	Version        int       `json:"version"`
	Status         string    `json:"status"`
	Correlation    string    `json:"correlationId,omitempty"`
	Created        time.Time `json:"createdAt"`
	Updated        time.Time `json:"updatedAt"`
	DeletionStatus string    `json:"deletionStatus,omitempty"`
}

func summarizeRun(run *Run) summary {
	return summary{Environment: run.Definition.Environment, ID: run.ID, Name: run.Definition.Name, Version: run.Definition.Version, Status: run.Status,
		Correlation: run.Correlation, Created: run.Created, Updated: run.Updated}
}

func (a *api) runs(w http.ResponseWriter, r *http.Request) error {
	q := r.URL.Query()
	includeDeletion := authenticatedPrincipal(r).Role == "admin" && q.Get("includeDeletionStatus") == "true"
	if a.store.pg != nil {
		page, err := a.store.searchPostgresRuns(r.Context(), q, includeDeletion)
		if err != nil {
			return err
		}
		respond(w, 200, page)
		return nil
	}
	return a.show(w, func(s *State) any {
		needle := strings.ToLower(q.Get("q"))
		after, _ := time.Parse(time.RFC3339, q.Get("from"))
		before, _ := time.Parse(time.RFC3339, q.Get("to"))
		items := []summary{}
		for _, run := range s.Runs {
			if q.Get("includeInternal") == "false" && run.Implicit {
				continue
			}
			if (q.Get("correlationId") != "" && q.Get("correlationId") != run.Correlation) ||
				(!after.IsZero() && run.Created.Before(after)) || (!before.IsZero() && !run.Created.Before(before)) {
				continue
			}
			if status := q.Get("status"); status != "" && status != run.Status {
				continue
			}
			if name := q.Get("workflow"); name != "" && name != run.Definition.Name {
				continue
			}
			haystack := strings.ToLower(run.Definition.Name + " " + run.ID + " " + run.Correlation)
			if !strings.Contains(haystack, needle) {
				continue
			}
			items = append(items, summarizeRun(run))
		}
		sort.Slice(items, func(i, j int) bool {
			if items[i].Created.Equal(items[j].Created) {
				return items[i].ID < items[j].ID
			}
			return items[i].Created.After(items[j].Created)
		})
		limit, _ := strconv.Atoi(q.Get("limit"))
		if limit <= 0 || limit > 200 {
			limit = 50
		}
		offset, _ := strconv.Atoi(q.Get("offset"))
		offset = max(0, min(offset, len(items)))
		page := items[offset:min(offset+limit, len(items))]
		if includeDeletion && len(page) != 0 {
			related, protected := s.runRemovalIndex()
			for i := range page {
				entry := &page[i]
				entry.DeletionStatus = deletionStatus(entry.Status, protected[entry.ID], len(related[entry.ID]) > 0)
			}
		}
		return Object{"total": len(items), "items": page}
	})
}

func (a *api) run(w http.ResponseWriter, r *http.Request) error {
	id := r.PathValue("id")
	if a.store.pg != nil {
		run, err := a.store.postgresRun(r.Context(), id)
		if err != nil {
			return err
		}
		view := runResponse(r, run)
		if view == nil {
			return problem(404, "registro não encontrado")
		}
		respond(w, 200, view)
		return nil
	}
	return a.show(w, func(s *State) any {
		return runResponse(r, s.Runs[id])
	})
}

func runResponse(r *http.Request, run *Run) any {
	if run == nil {
		return nil
	}
	switch r.URL.Query().Get("view") {
	case "definition":
		if ref := r.URL.Query().Get("ref"); ref != "" {
			for _, step := range run.Definition.Steps {
				if step.ID == ref {
					return step
				}
			}
			return nil
		}
		return run.Definition
	case "compact":
		return compactRun(run, true)
	}
	if authenticatedPrincipal(r).Role != "admin" {
		return runForConsole(run)
	}
	return run
}

func (a *api) action(w http.ResponseWriter, r *http.Request) error {
	action := r.PathValue("action")
	var restart *restartRequest
	if action == "restart" && r.ContentLength != 0 {
		var err error
		restart, err = decodeRestart(w, r)
		if err != nil {
			return err
		}
	}
	run, err := a.performRunAction(r, action, restart)
	if err != nil {
		return err
	}
	respond(w, 200, run)
	return nil
}

func (a *api) resolveHuman(w http.ResponseWriter, r *http.Request) error {
	var data struct {
		Output Object `json:"output"`
		Reject bool   `json:"reject"`
	}
	if err := decode(w, r, &data); err != nil {
		return err
	}
	var run *Run
	err := a.store.update(func(s *State) error {
		var task *Task
		var step Step
		run, task, step = s.findTask(r.PathValue("id"))
		if task == nil {
			return problem(404, "tarefa não encontrada")
		}
		now := time.Now().UTC()
		if task.Approval != nil {
			return problem(403, "decisão reservada à extensão")
		}
		if (task.Type != "HUMAN" && task.Type != "YIELD") || task.Status != "WAITING" || run.Status != "RUNNING" || (task.Deadline != nil && !now.Before(*task.Deadline)) {
			return problem(409, "tarefa não está aguardando decisão")
		}
		verb, outcome := "task.approve", "approved"
		if data.Reject {
			verb, outcome = "task.reject", "rejected"
			if task.Type == "HUMAN" && run.participatesInDecisionJoin(task.Ref, "human") {
				task.finish("COMPLETED", data.Output, "", now)
				run.note(now, task.Ref+" · rejeitada para decisão conjunta")
			} else {
				s.fail(run, task, step, "FAILED", "tarefa rejeitada", now)
			}
		} else {
			if err := schemaViolation(step.OutputSchema, data.Output); err != nil {
				return problem(400, err.Error())
			}
			task.finish("COMPLETED", data.Output, "", now)
			run.note(now, task.Ref+" · aprovada")
		}
		actor := authenticatedPrincipal(r)
		if task.Type == "HUMAN" {
			task.Decision = &Decision{Kind: "human", Outcome: outcome, Actor: actor.actorLabel()}
			s.auditTaskDecision(actor.Method, verb, run, task, now)
		} else {
			s.audit(actor, verb, "task", task.ID, run.ID)
		}
		s.advance(run, now)
		return nil
	})
	if err != nil {
		return err
	}
	respond(w, 200, run)
	return nil
}

func (a *api) poll(w http.ResponseWriter, r *http.Request) error {
	var data struct {
		Worker   string `json:"workerId"`
		Domain   string `json:"domain"`
		Count    int    `json:"count"`
		Wait     int    `json:"waitMs"`
		Notified bool   `json:"notified"`
	}
	if err := decode(w, r, &data); err != nil {
		return err
	}
	batch := strings.HasSuffix(r.URL.Path, "/batch")
	if data.Count == 0 || !batch {
		data.Count = 1
	}
	if data.Wait < 0 || data.Wait > 10000 {
		return problem(400, "waitMs fora do intervalo de 0 a 10000")
	}
	ctx := r.Context()
	if data.Notified {
		if data.Wait != 0 || batch {
			return problem(400, "uma notificação exige reserva individual sem espera")
		}
		actor := principalIn(ctx)
		actor.Worker.notified = true
		ctx = context.WithValue(ctx, principalContextKey{}, actor)
	}
	claims, err := a.waitForClaims(ctx, r.PathValue("queue"), data.Domain, data.Worker, data.Count, false, time.Duration(data.Wait)*time.Millisecond)
	if err != nil {
		return err
	}
	if data.Notified {
		if stats := a.store.notificationSnapshot()[queueKey(r.PathValue("queue"), data.Domain)]; stats != nil {
			if len(claims) > 0 {
				stats.claimed.Add(1)
			} else {
				stats.stale.Add(1)
			}
		}
	}
	if batch {
		respond(w, 200, claims)
	} else if len(claims) > 0 {
		respond(w, 200, claims[0])
	} else {
		respond(w, 204, nil)
	}
	return nil
}

type taskUpdate struct {
	Lease   string `json:"lease"`
	Output  Object `json:"output"`
	Message string `json:"message"`
}

func (a *api) updateTask(w http.ResponseWriter, r *http.Request) error {
	var data taskUpdate
	if err := decode(w, r, &data); err != nil {
		return err
	}
	if err := a.settleTask(r.Context(), r.PathValue("id"), r.PathValue("action"), data); err != nil {
		return err
	}
	respond(w, 204, nil)
	return nil
}

func (a *api) settleTask(ctx context.Context, id, action string, data taskUpdate) error {
	receipt := ""
	if action == "complete" || action == "fail" {
		receipt = fingerprint([]any{action, data.Lease, data.Output, data.Message})
	}
	if len(data.Message) > 16384 {
		return problem(400, "mensagem muito longa")
	}
	cachedMiss := errors.New("attempt not in active snapshot")
	handle := func(s *State) error {
		run, t, step := s.findTask(id)
		if t == nil {
			return cachedMiss
		}
		now := time.Now().UTC()
		if err := s.permitWorkerAttempt(actingWorker(ctx), t, now); err != nil {
			return err
		}
		if receipt != "" && secretEqual(receipt, t.Receipt) {
			return nil
		}
		if !leaseActive(t, run, step, now) || !secretEqual(data.Lease, t.Lease) {
			return problem(409, "lease já expirou ou não pertence a esta tentativa")
		}
		switch action {
		case "heartbeat":
			extend(t, now)
		case "logs":
			if strings.TrimSpace(data.Message) == "" {
				return problem(400, "mensagem vazia")
			}
			if len(t.Logs) >= 500 {
				return problem(409, "limite de logs da tentativa atingido")
			}
			t.Logs = append(t.Logs, Log{At: now, Message: data.Message})
			run.touch(now)
		case "complete":
			var decision string
			if t.Type == "AGENT" {
				decision, _ = data.Output["decision"].(string)
				if !validDecisionOutcome("agent", decision) {
					return problem(400, "o resultado do agente deve informar decision: approved, rejected ou other")
				}
			}
			if err := schemaViolation(step.OutputSchema, data.Output); err != nil {
				s.fail(run, t, step, "FAILED", err.Error(), now)
			} else {
				t.finish("COMPLETED", data.Output, "", now)
				if t.Type == "AGENT" {
					actor := principalIn(ctx)
					credential := s.WorkerCredentials[actor.Worker.ID]
					t.Decision = &Decision{Kind: "agent", Outcome: decision, Actor: credential.Name}
					s.auditTaskDecision(actor.Method, "task.agent-decision", run, t, now)
				}
				run.note(now, t.Ref+" · concluída")
			}
		case "fail":
			if data.Message == "" {
				data.Message = "falha reportada pelo worker"
			}
			s.fail(run, t, step, "FAILED", data.Message, now)
			t.Output = data.Output
		default:
			return problem(404, "ação desconhecida")
		}
		if receipt != "" {
			t.Receipt = receipt
		}
		s.advance(run, now)
		return nil
	}
	if a.store.pg != nil && a.store.pg.workerBatches && receipt != "" {
		if handled, err := a.store.groupSettlement(id, actingWorker(ctx), handle); handled || err != nil {
			return err
		}
	}
	if handled, err := a.store.settleIndependent(id, actingWorker(ctx), handle); handled || err != nil {
		return err
	}
	err := a.store.updateExecution(handle)
	if a.store.pg != nil && errors.Is(err, cachedMiss) {
		err = a.store.update(handle)
	}
	if errors.Is(err, cachedMiss) {
		return problem(404, "tarefa não encontrada")
	}
	return err
}

func (a *api) workers(w http.ResponseWriter, r *http.Request) error {
	return a.showPresence(w, func(s *State) any {
		workers := []Worker{}
		for _, worker := range s.Workers {
			workers = append(workers, worker)
		}
		sort.Slice(workers, func(i, j int) bool { return workers[i].Seen.After(workers[j].Seen) })
		return workers
	})
}

func (a *api) queues(w http.ResponseWriter, r *http.Request) error {
	return a.showPresence(w, func(s *State) any {
		queues := queueDetails(s)
		for key := range a.store.transportDefaults {
			if queues[key] == nil {
				queues[key] = map[string]int{"queued": 0, "running": 0, "delayed": 0}
			}
		}
		for key, counts := range queues {
			if a.store.effectiveTransport(s, key).Mode == "jetstream" {
				counts["jetstream"] = 1
			}
		}
		return queues
	})
}

func (a *api) events(w http.ResponseWriter, r *http.Request) error {
	return a.show(w, func(s *State) any {
		events := []Event{}
		for _, event := range s.Events {
			events = append(events, event)
		}
		sort.Slice(events, func(i, j int) bool { return events[i].Created.After(events[j].Created) })
		return events[:min(100, len(events))]
	})
}

func (a *api) event(w http.ResponseWriter, r *http.Request) error {
	var event Event
	if err := decode(w, r, &event); err != nil {
		return err
	}
	if event.ID != "" && !validName.MatchString(event.ID) {
		return problem(400, "ID do evento inválido")
	}
	event.Origin, event.Source = "", "api"
	status := 201
	err := a.store.update(func(s *State) error {
		now := time.Now().UTC()
		sent, created, err := s.publishEvent(event, now)
		if err != nil {
			return err
		}
		event = sent
		if created {
			s.tick(now)
			s.audit(authenticatedPrincipal(r), "event.publish", "event", event.ID, "")
		} else {
			status = 200
		}
		return nil
	})
	if err != nil {
		return err
	}
	respond(w, status, event)
	return nil
}

func (a *api) triggers(w http.ResponseWriter, r *http.Request) error {
	return a.showActive(w, func(s *State) any {
		triggers := []Trigger{}
		for _, trigger := range s.Triggers {
			triggers = append(triggers, trigger)
		}
		sort.Slice(triggers, func(i, j int) bool { return triggers[i].Name < triggers[j].Name })
		return triggers
	})
}

func (a *api) trigger(w http.ResponseWriter, r *http.Request) error {
	var trigger Trigger
	if err := decode(w, r, &trigger); err != nil {
		return err
	}
	name := r.PathValue("name")
	if !validName.MatchString(name) || !validEventName.MatchString(trigger.Event) || !validName.MatchString(trigger.Workflow) || trigger.Version < 0 || (trigger.Name != "" && trigger.Name != name) {
		return problem(400, "gatilho inválido")
	}
	trigger.Name = name
	err := a.store.updateActive(func(s *State) error {
		if _, ok := s.definition(trigger.Workflow, trigger.Version, false); !ok {
			return problem(404, "workflow ativo não encontrado")
		}
		s.Triggers[name] = trigger
		s.audit(authenticatedPrincipal(r), "trigger.save", "trigger", name, "")
		return nil
	})
	if err != nil {
		return err
	}
	respond(w, 200, trigger)
	return nil
}

func (a *api) deleteTrigger(w http.ResponseWriter, r *http.Request) error {
	err := a.store.updateActive(func(s *State) error {
		name := r.PathValue("name")
		if _, exists := s.Triggers[name]; exists {
			delete(s.Triggers, name)
			s.audit(authenticatedPrincipal(r), "trigger.delete", "trigger", name, "")
		}
		return nil
	})
	if err != nil {
		return err
	}
	respond(w, 204, nil)
	return nil
}

type startRequest struct {
	Input       Object            `json:"input"`
	Correlation string            `json:"correlationId"`
	Domains     map[string]string `json:"taskToDomain"`
	Priority    int               `json:"priority"`
}

func (r startRequest) validate() error {
	if len(r.Correlation) > 200 || r.Priority < -99 || r.Priority > 99 || len(r.Domains) > 200 {
		return problem(400, "correlação, prioridade ou domínios inválidos")
	}
	for queue, domain := range r.Domains {
		if (queue != "*" && !validName.MatchString(queue)) || (domain != "" && !validName.MatchString(domain)) {
			return problem(400, "fila ou domínio inválido")
		}
	}
	return nil
}

func fingerprint(value any) string {
	data, _ := json.Marshal(value)
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}
