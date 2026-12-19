package main

import (
	"context"
	"net/http"
	"sort"
	"time"
)

const maxBatch = 100

func externalWorkerTask(kind string) bool {
	return kind == "WORKER" || kind == "AGENT"
}

func (t *Task) workerCanClaim(allowAgent bool) bool {
	return t.Type == "WORKER" || t.Type == "AGENT" && allowAgent
}

func queueKey(queue, domain string) string {
	if domain == "" {
		return queue
	}
	return queue + "@" + domain
}

type candidate struct {
	run  *Run
	task *Task
	step Step
}

func (s *State) pollBatch(queue, domain, worker string, count int, legacy, allowAgent bool, now time.Time) ([]*Claim, time.Time) {
	s.recordPresence(queue, domain, worker, now)
	return s.pollFor(queue, domain, worker, count, legacy, allowAgent, now, "")
}

func (s *State) presenceDue(key string, now time.Time) bool {
	seen, ok := s.Workers[key]
	return !ok || now.Sub(seen.Seen) >= 10*time.Second
}

func (s *State) recordPresence(queue, domain, worker string, now time.Time) {
	workerKey := queueKey(queue, domain) + "/" + worker
	if s.presenceDue(workerKey, now) {
		s.Workers[workerKey] = Worker{ID: worker, Queue: queue, Domain: domain, Seen: now}
	}
}

func (s *State) pollFor(queue, domain, worker string, count int, legacy, allowAgent bool, now time.Time, credential string) ([]*Claim, time.Time) {
	s.tick(now)
	key := queueKey(queue, domain)
	if _, paused := s.PausedQueues[key]; paused {
		return []*Claim{}, time.Time{}
	}
	policy := s.TaskDefinitions[queue]
	candidates := []candidate{}
	var readyAt time.Time
	running := 0
	environment := integrationEnvironment(s.WorkerCredentials[credential].Environment)
	for _, run := range s.Runs {
		if final(run.Status) || integrationEnvironment(run.Definition.Environment) != environment {
			continue
		}
		for _, step := range run.Definition.Steps {
			t := last(run, step.ID)
			if t == nil || !externalWorkerTask(t.Type) || t.Queue != queue {
				continue
			}
			if leaseActive(t, run, step, now) {
				running++
			}
			if step.Extension != nil && step.Extension.Credential != credential {
				continue
			}
			if t.workerCanClaim(allowAgent) && run.Status == "RUNNING" && t.Domain == domain && t.Status == "QUEUED" {
				if !now.Before(t.Ready) {
					candidates = append(candidates, candidate{run, t, step})
				} else if readyAt.IsZero() || t.Ready.Before(readyAt) {
					readyAt = t.Ready
				}
			}
		}
	}
	if policy.Concurrent > 0 {
		count = min(count, max(0, policy.Concurrent-running))
	}
	rateKey := queue
	if environment != production {
		rateKey += "@" + environment
	}
	if policy.RateLimit > 0 {
		if s.Dispatches == nil {
			s.Dispatches = map[string][]time.Time{}
		}
		prior := s.Dispatches[rateKey]
		threshold := now.Add(-time.Duration(max(1, policy.RateWindow)) * time.Second)
		kept := prior[:0]
		for _, at := range prior {
			if at.After(threshold) {
				kept = append(kept, at)
			}
		}
		s.Dispatches[rateKey] = kept
		count = min(count, max(0, policy.RateLimit-len(kept)))
	}
	sort.Slice(candidates, func(i, j int) bool {
		a, b := candidates[i], candidates[j]
		priorityA, priorityB := a.run.Priority+a.step.Priority, b.run.Priority+b.step.Priority
		if priorityA != priorityB {
			return priorityA > priorityB
		}
		if !a.task.Ready.Equal(b.task.Ready) {
			return a.task.Ready.Before(b.task.Ready)
		}
		return a.task.ID < b.task.ID
	})
	claims := make([]*Claim, 0, min(count, len(candidates)))
	for _, next := range candidates[:min(count, len(candidates))] {
		claims = append(claims, claimWorkerTask(next, worker, legacy, now))
		if policy.RateLimit > 0 {
			s.Dispatches[rateKey] = append(s.Dispatches[rateKey], now)
		}
	}
	return claims, readyAt
}

// claimWorkerTask applies the same lease and execution history in both stores.
func claimWorkerTask(next candidate, worker string, legacy bool, now time.Time) *Claim {
	t := next.task
	t.Status, t.Worker, t.Lease, t.Legacy = "RUNNING", worker, newID(), legacy
	if t.Started == nil {
		t.Started = newTime(now)
		if next.step.Timeout > 0 {
			t.Deadline = newTime(now.Add(time.Duration(next.step.Timeout) * time.Second))
		}
	}
	extend(t, now)
	next.run.note(now, t.Ref+" · entregue a "+worker)
	return &Claim{Task: t, RunID: next.run.ID}
}

// Empty, already registered polls can wait on a read. The write transaction
// still repeats authorization and decides the claim under the revision lock.
func (s *State) pollMayWrite(queue, domain string, allowAgent bool, now time.Time) bool {
	key := queueKey(queue, domain)
	if s.schedulerDue(now) {
		return true
	}
	if _, paused := s.PausedQueues[key]; paused {
		return false
	}
	for _, run := range s.Runs {
		if run.Status != "RUNNING" {
			continue
		}
		for _, attempts := range run.Tasks {
			if len(attempts) == 0 {
				continue
			}
			task := attempts[len(attempts)-1]
			if task.workerCanClaim(allowAgent) && task.Queue == queue && task.Domain == domain &&
				task.Status == "QUEUED" && !task.Ready.After(now) {
				return true
			}
		}
	}
	return false
}

func (a *api) waitForClaims(ctx context.Context, queue, domain, worker string, count int, legacy bool, wait time.Duration) ([]*Claim, error) {
	if !validName.MatchString(queue) || !validName.MatchString(worker) || (domain != "" && !validName.MatchString(domain)) || count < 1 || count > maxBatch || wait < 0 || wait > 10*time.Second {
		return nil, problem(http.StatusBadRequest, "fila, domínio, worker ou parâmetros de polling inválidos")
	}
	deadline := time.Now().Add(wait)
	var watch *queueWatch
	if wait > 0 {
		key := queueKey(queue, domain)
		watch = a.store.watchQueue(key)
		defer a.store.releaseQueueWatch(key, watch)
	}
	recheck := time.Second
	if a.store.pg != nil {
		// Preserve prompt polling when another replica updates PostgreSQL.
		recheck = 250 * time.Millisecond
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		changed := a.store.queueChange(watch)
		claims := []*Claim{}
		var readyAt time.Time
		var err error
		fallback := true
		if a.store.pg != nil {
			claims, fallback, err = a.store.pollPostgres(ctx, queue, domain, worker, count, legacy, watch)
		}
		if err == nil && fallback {
			claims, readyAt, err = a.pollState(ctx, queue, domain, worker, count, legacy)
		}
		if err != nil || len(claims) > 0 || !time.Now().Before(deadline) {
			return claims, err
		}
		// A scheduled start or a rate limit can expire without a state mutation.
		wakeAfter := min(recheck, time.Until(deadline))
		if !readyAt.IsZero() {
			wakeAfter = min(wakeAfter, time.Until(readyAt))
		}
		timer := time.NewTimer(wakeAfter)
		select {
		case <-changed:
			timer.Stop()
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		}
	}
}

func (a *api) pollState(ctx context.Context, queue, domain, worker string, count int, legacy bool) ([]*Claim, time.Time, error) {
	claims := []*Claim{}
	var readyAt time.Time
	var grantErr error
	caller := actingWorker(ctx)
	allowAgent := caller.ID != "" && !legacy && !caller.notified
	write, err := a.store.readActive(func(s *State) any {
		now := time.Now().UTC()
		grantErr = s.permitWorkerQueue(caller, queue, domain, now)
		// PostgreSQL already handled presence before the scheduler fallback.
		renew := a.store.pg == nil && s.presenceDue(queueKey(queue, domain)+"/"+worker, now)
		return grantErr == nil && (renew || s.pollMayWrite(queue, domain, allowAgent, now))
	})
	if err != nil {
		return nil, time.Time{}, err
	}
	if grantErr != nil {
		return nil, time.Time{}, grantErr
	}
	if string(write) == "true" {
		err = a.store.updateActive(func(s *State) error {
			now := time.Now().UTC()
			if err := s.permitWorkerQueue(caller, queue, domain, now); err != nil {
				return err
			}
			if a.store.pg == nil {
				s.recordPresence(queue, domain, worker, now)
			}
			claims, readyAt = s.pollFor(queue, domain, worker, count, legacy, allowAgent, now, caller.ID)
			for _, claim := range claims {
				claim.Task.CredentialID = caller.ID
			}
			return nil
		})
	}
	return claims, readyAt, err
}

func queueDetails(s *State) map[string]map[string]int {
	queues := map[string]map[string]int{}
	lookup := func(key string) map[string]int {
		if queues[key] == nil {
			queues[key] = map[string]int{"queued": 0, "running": 0, "delayed": 0}
		}
		return queues[key]
	}
	for _, worker := range s.Workers {
		lookup(queueKey(worker.Queue, worker.Domain))
	}
	for name := range s.TaskDefinitions {
		lookup(name)
	}
	for name := range s.QueueTransports {
		lookup(name)
	}
	for name := range s.PausedQueues {
		lookup(name)["paused"] = 1
	}
	now := time.Now().UTC()
	for _, run := range s.Runs {
		if final(run.Status) {
			continue
		}
		for _, step := range run.Definition.Steps {
			t := last(run, step.ID)
			if t == nil || !externalWorkerTask(t.Type) {
				continue
			}
			counts := lookup(queueKey(t.Queue, t.Domain))
			switch t.Status {
			case "QUEUED":
				counts["queued"]++
				if t.Ready.After(now) {
					counts["delayed"]++
				}
			case "RUNNING":
				counts["running"]++
			}
		}
	}
	return queues
}

func validateTaskDefinition(d taskDefinition) error {
	if !validName.MatchString(d.Name) || d.Concurrent < 0 || d.Concurrent > 10000 || d.RateLimit < 0 || d.RateLimit > 10000 || d.RateWindow < 0 || d.RateWindow > 86400 {
		return problem(400, "nome ou limite da task definition inválido")
	}
	step := Step{ID: d.Name, Type: "WORKER", Queue: d.Name, Retries: d.RetryCount, RetryDelay: d.RetryDelay, Timeout: d.Timeout,
		ResponseTimeout: d.ResponseTimeout, PollTimeout: d.PollTimeout, TotalTimeout: d.TotalTimeout, TimeoutPolicy: d.TimeoutPolicy,
		MaxRetryDelay: d.MaxRetryDelay, RetryScale: d.RetryScale}
	switch d.RetryLogic {
	case "", "FIXED", "EXPONENTIAL_BACKOFF", "LINEAR_BACKOFF":
	default:
		return problem(400, "retryLogic não suportado")
	}
	if err := validate(Definition{Name: d.Name, Version: 1, Steps: []Step{step}}); err != nil {
		return problem(400, err.Error())
	}
	return nil
}

func leaseActive(t *Task, r *Run, step Step, now time.Time) bool {
	return t.Status == "RUNNING" && !final(r.Status) && t.LeaseUntil != nil && now.Before(*t.LeaseUntil) &&
		(t.Deadline == nil || step.TimeoutPolicy == "ALERT_ONLY" || now.Before(*t.Deadline)) && !step.totalExpired(r, now)
}
