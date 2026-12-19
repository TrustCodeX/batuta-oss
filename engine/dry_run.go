package main

import (
	"encoding/json"
	"net/http"
	"sort"
	"time"
)

type mockResult struct {
	Status string `json:"status"`
	Output Object `json:"output"`
	Reason string `json:"reasonForIncompletion"`
}

type dryRunRequest struct {
	Name          string                  `json:"name"`
	Version       int                     `json:"version"`
	Input         Object                  `json:"input"`
	WorkflowInput Object                  `json:"workflowInput"`
	WorkflowDef   *conductorDefinition    `json:"workflowDef,omitempty"`
	Mocks         map[string][]mockResult `json:"taskRefToMockOutput"`
}

func (a *api) dryRun(w http.ResponseWriter, r *http.Request) error {
	var request dryRunRequest
	if err := decode(w, r, &request); err != nil {
		return err
	}
	var temporary = emptyState()
	_, err := a.store.read(func(s *State) any {
		temporary.Definitions, temporary.TaskDefinitions, temporary.Schemas = s.Definitions, s.TaskDefinitions, s.Schemas
		return nil
	})
	if err != nil {
		return err
	}
	// This model has its own runtime state, and HTTP calls are supplied by mocks.
	var definition Definition
	if request.WorkflowDef != nil {
		if r.PathValue("name") != "" {
			return problem(400, "use a rota de teste do Conductor para definições inline")
		}
		definition, err = importConductor(*request.WorkflowDef, temporary.TaskDefinitions)
		if err == nil {
			err = temporary.pinDefinition(&definition)
		}
		if err != nil {
			return problem(400, err.Error())
		}
	} else {
		name, version := request.Name, request.Version
		if r.PathValue("name") != "" {
			name = r.PathValue("name")
			version, err = strictVersion(r.PathValue("version"))
			if err != nil {
				return err
			}
		}
		var ok bool
		if definition, ok = temporary.definition(name, version, true); !ok {
			return problem(404, "definição não encontrada")
		}
	}
	if err := authenticatedPrincipal(r).checkDevelopment(definition.Environment); err != nil {
		return err
	}
	input := request.Input
	if input == nil {
		input = request.WorkflowInput
	}
	if err = schemaViolation(definition.InputSchema, input); err != nil {
		return problem(400, err.Error())
	}
	now := time.Now().UTC()
	root := temporary.start(definition, input, "dry-run", "", "", now)
	root.Implicit = true
	waiting := []Object{}
	for i := 0; i < 256; i++ {
		temporary.tick(now)
		if final(root.Status) {
			break
		}
		changed := false
		waiting = waiting[:0]
		ids := make([]string, 0, len(temporary.Runs))
		for id := range temporary.Runs {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		next := time.Time{}
		for _, id := range ids {
			run := temporary.Runs[id]
			if final(run.Status) {
				continue
			}
			for _, step := range run.Definition.Steps {
				task := last(run, step.ID)
				if task == nil || final(task.Status) {
					continue
				}
				if task.Ready.After(now) {
					if next.IsZero() || task.Ready.Before(next) {
						next = task.Ready
					}
					continue
				}
				if task.Type == "WAIT" && task.Started != nil {
					nextWait := waitReady(task, step)
					if nextWait.After(now) && (next.IsZero() || nextWait.Before(next)) {
						next = nextWait
					}
				}
				switch task.Type {
				case "WORKER", "AGENT", "HTTP", "NATS_PUBLISH", "KAFKA_PUBLISH", "HUMAN", "EVENT", "YIELD", "WAIT_SIGNAL":
					results := request.Mocks[task.Ref]
					if len(results) == 0 {
						waiting = append(waiting, Object{"taskReferenceName": task.Ref, "type": task.Type, "status": task.Status})
						continue
					}
					result := results[0]
					request.Mocks[task.Ref] = results[1:]
					switch result.Status {
					case "", "COMPLETED":
						if err = schemaViolation(step.OutputSchema, result.Output); err != nil {
							return problem(400, err.Error())
						}
						var kind string
						switch task.Type {
						case "AGENT":
							kind = "agent"
						case "HUMAN":
							kind = "human"
						}
						if kind != "" && run.participatesInDecisionJoin(task.Ref, kind) {
							outcome, _ := result.Output["decision"].(string)
							if !validDecisionOutcome(kind, outcome) {
								return problem(400, "informe output.decision válido no mock de "+task.Ref)
							}
							task.Decision = &Decision{Kind: kind, Outcome: outcome, Actor: "mock"}
						}
						task.finish("COMPLETED", result.Output, "mock", now)
					case "FAILED", "TIMED_OUT":
						temporary.fail(run, task, step, result.Status, result.Reason, now)
					case "SKIPPED":
						task.finish("SKIPPED", result.Output, "mock", now)
					default:
						return problem(400, "status de mock inválido: "+result.Status)
					}
					changed = true
				}
			}
		}
		if !changed {
			if !next.IsZero() {
				now = next
				continue
			}
			// A child can settle during the tick and become visible to its parent on the next pass.
			before, _ := json.Marshal(root)
			temporary.tick(now)
			after, _ := json.Marshal(root)
			if string(before) == string(after) {
				break
			}
		}
	}
	if r.URL.Path == "/api/workflow/test" {
		result := compatibleRun(root, true)
		result["dryRun"], result["waitingForMocks"] = true, waiting
		respond(w, 200, result)
	} else {
		respond(w, 200, Object{"run": root, "waitingForMocks": waiting, "dryRun": true})
	}
	return nil
}

func waitReady(task *Task, step Step) time.Time {
	if until, ok := task.Input["until"].(string); ok {
		result, _ := time.Parse(time.RFC3339, until)
		return result
	}
	if value, ok := task.Input["duration"]; ok {
		duration, _ := waitDuration(value)
		return task.Started.Add(duration)
	}
	return task.Started.Add(time.Duration(step.Seconds) * time.Second)
}
