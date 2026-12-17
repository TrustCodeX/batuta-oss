package main

import (
	"net/http"
	"sort"
	"time"
)

type queueTask struct {
	ID             string     `json:"id"`
	RunID          string     `json:"runId"`
	Workflow       string     `json:"workflow"`
	Ref            string     `json:"ref"`
	Status         string     `json:"status"`
	RunStatus      string     `json:"runStatus"`
	Attempt        int        `json:"attempt"`
	Domain         string     `json:"domain,omitempty"`
	Worker         string     `json:"worker,omitempty"`
	Priority       int        `json:"priority"`
	ReadyAt        time.Time  `json:"readyAt"`
	LeaseExpiresAt *time.Time `json:"leaseExpiresAt,omitempty"`
}

func queueSelector(r *http.Request) (queue, domain string, err error) {
	queue, domain = r.PathValue("queue"), r.URL.Query().Get("domain")
	if !validName.MatchString(queue) || (domain != "" && !validName.MatchString(domain)) {
		return "", "", problem(400, "fila ou domínio inválido")
	}
	return queue, domain, nil
}

func (a *api) queueOverview(w http.ResponseWriter, r *http.Request) error {
	queue, domain, err := queueSelector(r)
	if err != nil {
		return err
	}
	return a.showPresence(w, func(s *State) any {
		counts, known := queueDetails(s)[queueKey(queue, domain)]
		if _, configured := a.store.transportDefaults[queueKey(queue, domain)]; !known && !configured {
			return nil
		}
		if counts == nil {
			counts = map[string]int{"queued": 0, "running": 0, "delayed": 0}
		}
		now := time.Now().UTC()
		workers := []Worker{}
		active := 0
		for _, worker := range s.Workers {
			if worker.Queue != queue || worker.Domain != domain {
				continue
			}
			workers = append(workers, worker)
			if worker.Seen.After(now.Add(-time.Minute)) {
				active++
			}
		}
		sort.Slice(workers, func(i, j int) bool {
			if workers[i].Seen.Equal(workers[j].Seen) {
				return workers[i].ID < workers[j].ID
			}
			return workers[i].Seen.After(workers[j].Seen)
		})
		result := Object{"queue": queue, "domain": domain, "counts": counts, "totalWorkers": len(workers), "activeWorkers": active,
			"workers": workers[:min(100, len(workers))]}
		if stats := a.store.notificationSnapshot()[queueKey(queue, domain)]; stats != nil {
			result["jetstream"] = stats.snapshot()
		}
		if pause, ok := s.PausedQueues[queueKey(queue, domain)]; ok {
			result["pause"] = pause
		}
		if policy, ok := s.TaskDefinitions[queue]; ok {
			result["policy"] = Object{"concurrency": policy.Concurrent, "rateLimit": policy.RateLimit, "rateWindowSeconds": policy.RateWindow}
		}
		return result
	})
}

func (a *api) queueTasks(w http.ResponseWriter, r *http.Request) error {
	queue, domain, err := queueSelector(r)
	if err != nil {
		return err
	}
	offset, limit, err := readViewPage(r)
	if err != nil {
		return err
	}
	state := r.URL.Query().Get("status")
	if state != "" && state != "QUEUED" && state != "RUNNING" {
		return problem(400, "status precisa ser QUEUED ou RUNNING")
	}
	return a.show(w, func(s *State) any {
		items := []queueTask{}
		for _, run := range s.Runs {
			if final(run.Status) {
				continue
			}
			for _, step := range run.Definition.Steps {
				task := last(run, step.ID)
				if task == nil || !externalWorkerTask(task.Type) || task.Queue != queue || task.Domain != domain ||
					(task.Status != "QUEUED" && task.Status != "RUNNING") || (state != "" && task.Status != state) {
					continue
				}
				items = append(items, queueTask{ID: task.ID, RunID: run.ID, Workflow: run.Definition.Name, Ref: task.Ref, Status: task.Status,
					RunStatus: run.Status, Attempt: task.Attempt, Domain: task.Domain, Worker: task.Worker, Priority: run.Priority + step.Priority,
					ReadyAt: task.Ready, LeaseExpiresAt: task.LeaseUntil})
			}
		}
		sort.Slice(items, func(i, j int) bool {
			left, right := items[i], items[j]
			if left.Priority != right.Priority {
				return left.Priority > right.Priority
			}
			if !left.ReadyAt.Equal(right.ReadyAt) {
				return left.ReadyAt.Before(right.ReadyAt)
			}
			return left.ID < right.ID
		})
		return viewPage(items, offset, limit)
	})
}
