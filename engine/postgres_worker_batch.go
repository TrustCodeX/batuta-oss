package main

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"
)

const workerBatchSize = 20
const workerBatchDelay = 3 * time.Millisecond

// One caller owns a short collection window. Every caller waits through
// commit, so no callback can outlive the request whose data it references.
type workerGroup[K comparable, T any] struct {
	mu      sync.Mutex
	pending map[K]*workerBatch[T]
	delay   time.Duration // optional override, set before serving requests
}
type workerBatch[T any] struct {
	jobs       []*T
	full, done chan struct{}
}

func (g *workerGroup[K, T]) join(key K, item *T, execute func([]*T)) {
	g.mu.Lock()
	if g.pending == nil {
		g.pending = make(map[K]*workerBatch[T])
	}
	b := g.pending[key]
	leader := b == nil
	if leader {
		b = &workerBatch[T]{full: make(chan struct{}), done: make(chan struct{})}
		g.pending[key] = b
	}
	b.jobs = append(b.jobs, item)
	if len(b.jobs) == workerBatchSize {
		delete(g.pending, key)
		close(b.full)
	}
	g.mu.Unlock()
	if !leader {
		<-b.done
		return
	}
	defer close(b.done)
	delay := g.delay
	if delay == 0 {
		delay = workerBatchDelay
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-b.full:
	}
	g.mu.Lock()
	if g.pending[key] == b {
		delete(g.pending, key)
	}
	g.mu.Unlock()
	execute(b.jobs)
}

type pollGroupKey struct {
	queue, domain string
	caller        workerAuthorization
}
type pollJob struct {
	ctx      context.Context
	worker   string
	claims   []*Claim
	fallback bool
	err      error
}

// Each worker has already performed its own presence renewal. The common
// credential and queue are checked again inside the claim transaction.
func (pg *postgresStore) groupPoll(ctx context.Context, p queuePollRequest) ([]*Claim, bool, error) {
	j := &pollJob{ctx: ctx, worker: p.worker}
	key := pollGroupKey{p.queue, p.domain, p.caller}
	pg.pollGroup.join(key, j, func(jobs []*pollJob) {
		op, cancel := context.WithTimeout(context.Background(), storageTimeout)
		defer cancel()
		select {
		case pg.pollSlots <- struct{}{}:
			defer func() { <-pg.pollSlots }()
		case <-op.Done():
			for _, job := range jobs {
				job.err = op.Err()
			}
			return
		}
		var live []*pollJob
		for _, job := range jobs {
			if job.err = job.ctx.Err(); job.err == nil {
				live = append(live, job)
				p.workers = append(p.workers, job.worker)
			}
		}
		if len(live) == 0 {
			return
		}
		p.worker = p.workers[0]
		p.count = len(live)
		claims, fallback, err := p.claim(op, pg)
		for i, job := range live {
			job.fallback, job.err = fallback, err
			if err == nil && i < len(claims) {
				job.claims = []*Claim{claims[i]}
			}
		}
	})
	return j.claims, j.fallback, j.err
}

type settleJob struct {
	id      string
	apply   func(*State) error
	handled bool
	err     error
}

func (s *Store) groupSettlement(id string, caller workerAuthorization, fn func(*State) error) (bool, error) {
	j := &settleJob{id: id, apply: fn}
	s.pg.settleGroup.join(caller, j, func(jobs []*settleJob) {
		if len(jobs) == 1 {
			return
		}
		if err := s.commitSettlements(caller, jobs); err != nil {
			for _, job := range jobs {
				job.handled = true
				job.err = err
			}
		}
	})
	return j.handled, j.err
}

// Lock canonical rows in key order. An index miss or a second attempt on
// the same run follows the ordinary path after this transaction finishes.
// This preserves receipt replay and prevents lost sibling updates.
func (s *Store) commitSettlements(caller workerAuthorization, jobs []*settleJob) error {
	ctx, cancel := context.WithTimeout(context.Background(), storageTimeout)
	defer cancel()
	pg := s.pg
	select {
	case pg.independentSlots <- struct{}{}:
		defer func() { <-pg.independentSlots }()
	case <-ctx.Done():
		return ctx.Err()
	}
	tx, err := pg.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	trace := pg.revisionMetrics.trace(tx, "worker_settle_batch", "settle")
	defer trace.finish()
	if err = trace.lockRuns(ctx, true); err != nil {
		return err
	}
	ids := make([]string, len(jobs))
	for i, j := range jobs {
		ids[i] = j.id
	}
	rows, err := tx.QueryContext(ctx, `SELECT r.payload,
 (SELECT payload FROM batuta_record WHERE bucket='workerCredentials' AND record_key=$2)
 FROM batuta_active_run a JOIN batuta_record r ON r.bucket='runs' AND r.record_key=a.record_key
 WHERE a.task_ids && $1::text[] ORDER BY r.record_key FOR UPDATE OF r`, ids, caller.ID)
	if err != nil {
		return err
	}
	defer rows.Close()
	before, after := emptyState(), emptyState()
	var changed []string
	for rows.Next() {
		var raw, cred []byte
		if err := rows.Scan(&raw, &cred); err != nil {
			return err
		}
		var r Run
		if err = json.Unmarshal(raw, &r); err != nil {
			return err
		}
		if r.Parent != "" || !independent(r.Definition) || final(r.Status) {
			continue
		}
		local := emptyState()
		local.Runs[r.ID] = &r
		if err = loadCredential(&local, caller, cred); err != nil {
			return err
		}
		for _, j := range jobs {
			if j.handled {
				continue
			}
			_, task, _ := local.findTask(j.id)
			if task == nil || task.Status != "RUNNING" || task.Type != "WORKER" {
				continue
			}
			j.handled = true
			if j.err = j.apply(&local); j.err != nil {
				break
			}
			if len(local.Runs) != 1 || len(local.Audit) != 0 {
				return errors.New("unexpected non-local settlement")
			}
			var old Run
			if err = json.Unmarshal(raw, &old); err != nil {
				return err
			}
			before.Runs[r.ID] = &old
			after.Runs[r.ID] = &r
			changed = append(changed, r.ID)
			break
		}
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if len(changed) == 0 {
		return nil
	}
	if err = saveLockedRuns(ctx, tx, after.Runs); err != nil {
		return err
	}
	trace.publishing()
	if err = publishRuns(ctx, tx, changed); err != nil {
		return err
	}
	if err = trace.commit(); err != nil {
		return err
	}
	s.notifyWatchers()
	s.notifyQueues(before, after)
	return nil
}
