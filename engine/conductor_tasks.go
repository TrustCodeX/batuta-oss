package main

import (
	"io"
	"net/http"
	"sort"
	"strings"
	"time"
)

func (a *api) getTaskDef(w http.ResponseWriter, r *http.Request) error {
	return a.showActive(w, func(s *State) any {
		def, ok := s.TaskDefinitions[r.PathValue("name")]
		if !ok {
			return nil
		}
		return def
	})
}

func (a *api) putTaskDef(w http.ResponseWriter, r *http.Request) error {
	var def taskDefinition
	if err := decode(w, r, &def); err != nil {
		return err
	}
	if err := validateTaskDefinition(def); err != nil {
		return err
	}
	if err := a.store.updateExecution(func(s *State) error {
		if def.EnforceSchema != nil && *def.EnforceSchema {
			if err := s.pinPair(&def.InputSchema, &def.OutputSchema); err != nil {
				return problem(400, err.Error())
			}
		}
		s.TaskDefinitions[def.Name] = def
		s.audit(authenticatedPrincipal(r), "task-definition.save", "task-definition", def.Name, "")
		return nil
	}); err != nil {
		return err
	}
	respond(w, 200, def)
	return nil
}

func (a *api) deleteTaskDef(w http.ResponseWriter, r *http.Request) error {
	if err := a.store.updateExecution(func(s *State) error {
		name := r.PathValue("name")
		if _, ok := s.TaskDefinitions[name]; !ok {
			return problem(404, "task definition não encontrada")
		}
		delete(s.TaskDefinitions, name)
		delete(s.Dispatches, name)
		s.audit(authenticatedPrincipal(r), "task-definition.delete", "task-definition", name, "")
		return nil
	}); err != nil {
		return err
	}
	respond(w, 204, nil)
	return nil
}

func (a *api) conductorTask(w http.ResponseWriter, r *http.Request) error {
	return a.showTask(w, r, func(s *State) any {
		run, t, _ := s.findTask(r.PathValue("id"))
		if t == nil {
			return nil
		}
		return taskView(t, run.ID, false)
	})
}

func (a *api) conductorAck(w http.ResponseWriter, r *http.Request) error {
	return a.showTask(w, r, func(s *State) any {
		run, t, step := s.findTask(r.PathValue("id"))
		if t == nil {
			return false
		}
		worker := r.URL.Query().Get("workerid")
		if worker == "" {
			worker = r.URL.Query().Get("workerId")
		}
		now := time.Now().UTC()
		return t.Legacy && s.permitWorkerAttempt(actingWorker(r.Context()), t, now) == nil &&
			leaseActive(t, run, step, now) && (worker == "" || worker == t.Worker)
	})
}

func (a *api) conductorLogs(w http.ResponseWriter, r *http.Request) error {
	id := r.PathValue("id")
	if r.Method == http.MethodGet {
		return a.showTask(w, r, func(s *State) any {
			_, t, _ := s.findTask(id)
			if t == nil {
				return nil
			}
			logs := []Object{}
			for _, entry := range t.Logs {
				logs = append(logs, Object{"taskId": id, "log": entry.Message, "createdTime": entry.At.UnixMilli()})
			}
			return logs
		})
	}
	var message string
	content := r.Header.Get("Content-Type")
	if strings.HasPrefix(content, "application/json") {
		var value any
		if err := decode(w, r, &value); err != nil {
			return err
		}
		switch log := value.(type) {
		case string:
			message = log
		case Object:
			message, _ = log["log"].(string)
		}
	} else {
		r.Body = http.MaxBytesReader(w, r.Body, 16385)
		data, err := io.ReadAll(r.Body)
		if err != nil {
			return problem(400, "log inválido")
		}
		message = string(data)
	}
	if strings.TrimSpace(message) == "" || len(message) > 16384 {
		return problem(400, "log inválido")
	}
	if err := a.store.updateConductorTask("conductor_log", id, authenticatedPrincipal(r).Worker, func(s *State) error {
		run, t, step := s.findTask(id)
		if t == nil {
			return problem(404, "tarefa não encontrada")
		}
		now := time.Now().UTC()
		user := authenticatedPrincipal(r)
		if user.Role != "admin" {
			if err := s.permitWorkerAttempt(user.Worker, t, now); err != nil {
				return err
			}
			if !(leaseActive(t, run, step, now) && (secretEqual(r.Header.Get("X-Batuta-Lease"), t.Lease) ||
				(t.Legacy && t.Worker == r.URL.Query().Get("workerid")))) {
				return problem(403, "log requer lease ou workerid válido")
			}
		}
		if len(t.Logs) >= 500 {
			return problem(409, "limite de logs da tentativa atingido")
		}
		t.Logs = append(t.Logs, Log{At: now, Message: message})
		run.touch(now)
		return nil
	}); err != nil {
		return err
	}
	respond(w, 204, nil)
	return nil
}

func (a *api) conductorQueueSizes(w http.ResponseWriter, r *http.Request) error {
	return a.showPresence(w, func(s *State) any {
		output := map[string]int{}
		for key, values := range queueDetails(s) {
			output[key] = values["queued"]
		}
		if selected := r.URL.Query()["taskType"]; len(selected) > 0 {
			result := map[string]int{}
			for _, key := range selected {
				result[key] = output[key]
			}
			return result
		}
		return output
	})
}

func (a *api) conductorPollData(w http.ResponseWriter, r *http.Request) error {
	return a.showPresence(w, func(s *State) any {
		items := []Object{}
		queue := r.URL.Query().Get("taskType")
		ordered := []Worker{}
		for _, worker := range s.Workers {
			if queue == "" || worker.Queue == queue {
				ordered = append(ordered, worker)
			}
		}
		sort.Slice(ordered, func(i, j int) bool {
			if !ordered[i].Seen.Equal(ordered[j].Seen) {
				return ordered[i].Seen.After(ordered[j].Seen)
			}
			return ordered[i].ID < ordered[j].ID
		})
		for _, worker := range ordered {
			items = append(items, Object{"queueName": worker.Queue, "domain": worker.Domain, "workerId": worker.ID, "lastPollTime": worker.Seen.UnixMilli()})
		}
		return items
	})
}

func (a *api) conductorTaskAction(w http.ResponseWriter, r *http.Request) error {
	first, second := r.PathValue("first"), r.PathValue("second")
	if first == "poll" {
		r.SetPathValue("queue", second)
		return a.compatiblePoll(w, r, false)
	}
	if second == "log" {
		r.SetPathValue("id", first)
		return a.conductorLogs(w, r)
	}
	return problem(404, "rota de tarefa não encontrada")
}
