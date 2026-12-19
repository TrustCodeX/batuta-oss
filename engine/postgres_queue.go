package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

// The projection is maintained on the canonical run record, including writes
// from older engine replicas. Installation and backfill happen in the same
// schema transaction. The run row remains authoritative for every lease.
const postgresWorkerQueueDDL = `
CREATE TABLE IF NOT EXISTS batuta_worker_queue (
    task_id text PRIMARY KEY,
    run_id text NOT NULL,
    ref text NOT NULL,
    queue text NOT NULL,
    domain text NOT NULL,
    kind text NOT NULL,
    ready_at timestamptz NOT NULL,
    priority int NOT NULL
);
CREATE INDEX IF NOT EXISTS batuta_worker_queue_dispatch
ON batuta_worker_queue (queue, domain, priority DESC, ready_at, task_id);
CREATE INDEX IF NOT EXISTS batuta_worker_queue_ready
ON batuta_worker_queue (queue, domain, ready_at, kind);
CREATE INDEX IF NOT EXISTS batuta_worker_queue_run ON batuta_worker_queue (run_id);

CREATE OR REPLACE FUNCTION batuta_project_worker_queue(id text, run jsonb)
RETURNS void LANGUAGE sql AS $$
    WITH wanted AS MATERIALIZED (
        SELECT task->>'id' AS task_id, id AS run_id, step->>'id' AS ref,
               task->>'queue' AS queue, coalesce(task->>'domain', '') AS domain,
               task->>'type' AS kind, (task->>'readyAt')::timestamptz AS ready_at,
               coalesce((run->>'priority')::int, 0) + coalesce((step->>'priority')::int, 0) AS priority
        FROM jsonb_array_elements(nullif(run#>'{definition,steps}', 'null'::jsonb)) AS steps(step)
        CROSS JOIN LATERAL (SELECT run->'tasks'->(step->>'id')->-1 AS task) AS attempt
        WHERE run->>'status' = 'RUNNING' AND task->>'status' = 'QUEUED'
          AND task->>'type' IN ('WORKER','AGENT') AND coalesce(task->>'queue','') <> ''
    ), removed AS (
        DELETE FROM batuta_worker_queue q WHERE q.run_id = id
          AND NOT EXISTS (SELECT 1 FROM wanted w WHERE w.task_id = q.task_id)
    )
    INSERT INTO batuta_worker_queue AS q (task_id, run_id, ref, queue, domain, kind, ready_at, priority)
    SELECT task_id, run_id, ref, queue, domain, kind, ready_at, priority FROM wanted
    ON CONFLICT (task_id) DO UPDATE
      SET run_id = excluded.run_id, ref = excluded.ref, queue = excluded.queue,
          domain = excluded.domain, kind = excluded.kind, ready_at = excluded.ready_at,
          priority = excluded.priority
      WHERE q IS DISTINCT FROM excluded
$$;

CREATE OR REPLACE FUNCTION batuta_sync_worker_queue()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF OLD.bucket = 'runs' THEN
            DELETE FROM batuta_worker_queue WHERE run_id = OLD.record_key;
        END IF;
    ELSIF NEW.bucket = 'runs' THEN
        IF TG_OP = 'INSERT' THEN
            IF NEW.payload->>'status' = 'RUNNING' THEN
                PERFORM batuta_project_worker_queue(NEW.record_key, NEW.payload);
            END IF;
        ELSIF NEW.payload->>'status' IS DISTINCT FROM OLD.payload->>'status'
           OR NEW.payload->'tasks' IS DISTINCT FROM OLD.payload->'tasks'
           OR NEW.payload->'priority' IS DISTINCT FROM OLD.payload->'priority'
           OR NEW.payload#>'{definition,steps}' IS DISTINCT FROM OLD.payload#>'{definition,steps}' THEN
            PERFORM batuta_project_worker_queue(NEW.record_key, NEW.payload);
        END IF;
    END IF;
    RETURN NULL;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_trigger
        WHERE tgrelid = 'batuta_record'::regclass AND tgname = 'batuta_sync_worker_queue'
    ) THEN
        CREATE TRIGGER batuta_sync_worker_queue
        AFTER INSERT OR UPDATE OR DELETE ON batuta_record
        FOR EACH ROW EXECUTE FUNCTION batuta_sync_worker_queue();
        PERFORM batuta_project_worker_queue(record_key, payload)
        FROM batuta_record WHERE bucket = 'runs' AND payload->>'status' = 'RUNNING';
    END IF;
END
$$;
`

type queuePollDB interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type queuePollRequest struct {
	workers               []string
	queue, domain, worker string
	count                 int
	legacy                bool
	caller                workerAuthorization
}

func (p queuePollRequest) allowAgent() bool {
	return p.caller.ID != "" && !p.legacy && !p.caller.notified
}

type queuePollState struct {
	ready, paused, limited, renew bool
	credential                    []byte
}

const postgresQueueProbe = `
SELECT
    EXISTS(SELECT 1 FROM batuta_worker_queue
        WHERE queue=$1 AND domain=$2 AND ready_at <= $5 AND (kind='WORKER' OR $3)),
    EXISTS(SELECT 1 FROM batuta_record WHERE bucket='pausedQueues' AND record_key=$4),
    coalesce((SELECT (coalesce((payload->>'concurrentExecLimit')::int,0) > 0 OR
        coalesce((payload->>'rateLimitPerFrequency')::int,0) > 0)
        FROM batuta_record WHERE bucket='taskDefinitions' AND record_key=$1), false),
    NOT EXISTS(SELECT 1 FROM batuta_record WHERE bucket='workers' AND record_key=$6
        AND (payload->>'seenAt')::timestamptz > $5::timestamptz - interval '10 seconds'),
    (SELECT payload FROM batuta_record WHERE bucket='workerCredentials' AND record_key=$7)
`

func (p queuePollRequest) probe(ctx context.Context, db queuePollDB, now time.Time) (queuePollState, error) {
	var state queuePollState
	key := queueKey(p.queue, p.domain)
	err := db.QueryRowContext(ctx, postgresQueueProbe, p.queue, p.domain, p.allowAgent(), key, now, key+"/"+p.worker, p.caller.ID).
		Scan(&state.ready, &state.paused, &state.limited, &state.renew, &state.credential)
	if err != nil || p.caller.ID == "" {
		return state, err
	}

	var value workerCredential
	if len(state.credential) > 0 {
		if err := json.Unmarshal(state.credential, &value); err != nil {
			return state, err
		}
	}
	permissions := State{WorkerCredentials: map[string]workerCredential{p.caller.ID: value}}
	return state, permissions.permitWorkerQueue(p.caller, p.queue, p.domain, now)
}

func (s *Store) pollPostgres(ctx context.Context, queue, domain, worker string, count int, legacy bool, watch *queueWatch) ([]*Claim, bool, error) {
	// Leave connections available for workflow starts, results and the scheduler
	// even when a large group of pollers wakes at once.
	released := false
	select {
	case s.pg.pollSlots <- struct{}{}:
		defer func() {
			if !released {
				<-s.pg.pollSlots
			}
		}()
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}
	ctx, cancel := context.WithTimeout(ctx, storageTimeout)
	defer cancel()
	p := queuePollRequest{queue: queue, domain: domain, worker: worker, count: count, legacy: legacy, caller: actingWorker(ctx)}
	state, err := p.probe(ctx, s.pg.db, time.Now().UTC())
	if err == nil && state.renew {
		err = p.renewPresence(ctx, s.pg, state.credential)
	}
	if err != nil || state.limited {
		return nil, state.limited, err
	}
	if state.paused || !state.ready {
		return nil, false, nil
	}
	if state.ready && !state.paused {
		if !s.permitQueueClaim(watch) {
			return nil, false, nil
		}
		defer s.releaseQueueClaim(watch)
	}
	var claims []*Claim
	var fallback bool
	if s.pg.workerBatches && count == 1 && watch == nil && !legacy {
		<-s.pg.pollSlots
		released = true
		claims, fallback, err = s.pg.groupPoll(ctx, p)
	} else {
		claims, fallback, err = p.claim(ctx, s.pg)
	}
	if err == nil && len(claims) > 0 {
		s.notifyWatchers()
	}
	return claims, fallback, err
}

// Lock before the authoritative probe. Both publication modes exclude
// snapshot writers while allowing dispatchers to claim different runs.
func (p queuePollRequest) claim(ctx context.Context, pg *postgresStore) ([]*Claim, bool, error) {
	tx, err := pg.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	trace := pg.revisionMetrics.trace(tx, "queue_poll", "queue")
	defer trace.finish()
	if err := trace.lockRuns(ctx, pg.granular); err != nil {
		return nil, false, err
	}

	now := time.Now().UTC()
	state, err := p.probe(ctx, tx, now)
	if err != nil || state.limited {
		return nil, state.limited, err
	}
	claims := []*Claim{}
	if state.ready && !state.paused {
		claims, err = p.claimRuns(ctx, tx, now)
		if err != nil {
			if errors.Is(err, errQueueNeedsScheduler) {
				return nil, true, nil
			}
			return nil, false, err
		}
	}

	if len(claims) > 0 {
		trace.caller = "queue_claim"
		trace.publishing()
		if pg.granular {
			ids := make([]string, len(claims))
			for i, c := range claims {
				ids[i] = c.RunID
			}
			err = publishRuns(ctx, tx, ids)
		} else {
			_, err = tx.ExecContext(ctx, `UPDATE batuta_revision SET revision=revision+1 WHERE id=1`)
		}
		if err != nil {
			return nil, false, err
		}
	}
	if err := trace.commit(); err != nil {
		return nil, false, err
	}
	return claims, false, nil
}

var errQueueNeedsScheduler = errors.New("queued run has pending scheduler transitions")

const postgresClaimCandidates = `
SELECT q.task_id, q.run_id, q.ref, r.payload
FROM batuta_worker_queue q
JOIN batuta_record r ON r.bucket='runs' AND r.record_key=q.run_id
WHERE q.queue=$1 AND q.domain=$2 AND q.ready_at <= $4 AND (q.kind='WORKER' OR $3)
  -- A competing claim can commit after our snapshot but before LockRows.
  -- Recheck the canonical task on the updated row before it consumes a LIMIT slot.
  AND r.payload->'tasks'->q.ref->-1->>'id' = q.task_id
  AND r.payload->'tasks'->q.ref->-1->>'status' = 'QUEUED'
  AND coalesce(r.payload->'definition'->>'environment','production') =
      coalesce((SELECT payload->>'environment' FROM batuta_record WHERE bucket='workerCredentials' AND record_key=$6),'production')
  AND coalesce(r.payload->'tasks'->q.ref->-1->>'workerCredentialId', $6::text) = $6
ORDER BY q.priority DESC, q.ready_at, q.task_id
LIMIT $5 FOR UPDATE OF r SKIP LOCKED
`

func (p queuePollRequest) claimRuns(ctx context.Context, tx *sql.Tx, now time.Time) ([]*Claim, error) {
	rows, err := tx.QueryContext(ctx, postgresClaimCandidates, p.queue, p.domain, p.allowAgent(), now, p.count, p.caller.ID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	runs := map[string]*Run{}
	claims := []*Claim{}
	for rows.Next() {
		var id, runID, ref string
		var raw []byte
		if err := rows.Scan(&id, &runID, &ref, &raw); err != nil {
			return nil, err
		}
		run := runs[runID]
		if run == nil {
			run = new(Run)
			if err := json.Unmarshal(raw, run); err != nil {
				return nil, err
			}
			// A timer or a terminal sibling can make the run ineligible.
			// Process it with the ordinary scheduler before handing out a lease.
			if (&State{}).nextActiveRun(run, now) {
				return nil, errQueueNeedsScheduler
			}
		}
		t := last(run, ref)
		if run.Status != "RUNNING" || t == nil || t.ID != id || t.Status != "QUEUED" ||
			t.Queue != p.queue || t.Domain != p.domain || !t.workerCanClaim(p.allowAgent()) || t.Ready.After(now) {
			continue
		}
		for _, step := range run.Definition.Steps {
			if step.ID == ref {
				if step.Extension != nil && step.Extension.Credential != p.caller.ID {
					break
				}
				t.CredentialID = p.caller.ID
				worker := p.worker
				if len(p.workers) > 0 {
					worker = p.workers[len(claims)]
				}
				claims = append(claims, claimWorkerTask(candidate{run, t, step}, worker, p.legacy, now))
				runs[runID] = run
				break
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(runs) > 1 && len(p.workers) > 0 {
		return claims, saveLockedRuns(ctx, tx, runs)
	}
	for id, run := range runs {
		raw, err := json.Marshal(run)
		if err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE batuta_record SET payload=$2::jsonb WHERE bucket='runs' AND record_key=$1`, id, raw); err != nil {
			return nil, err
		}
	}
	return claims, nil
}

func saveLockedRuns(ctx context.Context, tx *sql.Tx, runs map[string]*Run) error {
	data, err := json.Marshal(runs)
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE batuta_record r SET payload=changes.value FROM jsonb_each($1::jsonb) changes WHERE r.bucket='runs' AND r.record_key=changes.key`, data)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && int(n) != len(runs) {
		return errors.New("locked run disappeared")
	}
	return err
}
