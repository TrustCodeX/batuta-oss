package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// Maintain a small working set even when older replicas write to the
// canonical records. Backfill only on installation, under the schema lock.
const activeDDL = `
CREATE TABLE IF NOT EXISTS batuta_active_run (
 record_key text PRIMARY KEY, payload jsonb NOT NULL, task_ids text[] NOT NULL
);
CREATE INDEX IF NOT EXISTS batuta_live_tasks ON batuta_active_run USING gin (task_ids);
CREATE TABLE IF NOT EXISTS batuta_audit_size (
 id smallint PRIMARY KEY CHECK (id=1), entries bigint NOT NULL
);
ALTER TABLE batuta_audit_size ADD COLUMN IF NOT EXISTS mixed boolean NOT NULL DEFAULT false;
CREATE OR REPLACE FUNCTION batuta_live_attempts(run jsonb)
RETURNS text[] LANGUAGE sql IMMUTABLE AS $$
 SELECT ARRAY(SELECT value->-1->>'id' FROM jsonb_each(nullif(run->'tasks','null'::jsonb))
              WHERE value->-1->>'status'='RUNNING')
$$;
CREATE OR REPLACE FUNCTION batuta_sync_active()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='DELETE' THEN
   IF OLD.bucket='runs' THEN
     DELETE FROM batuta_active_run WHERE record_key=OLD.record_key;
   ELSIF OLD.bucket='audit' AND NOT OLD.audit_batched THEN
     UPDATE batuta_audit_size SET entries=entries-1 WHERE id=1;
   END IF;
 ELSIF NEW.bucket='runs' THEN
   IF coalesce(NEW.payload->>'status','') IN ` + terminalSQL + ` THEN
     DELETE FROM batuta_active_run WHERE record_key=NEW.record_key;
   ELSE
     INSERT INTO batuta_active_run VALUES(NEW.record_key,NEW.payload,batuta_live_attempts(NEW.payload))
     ON CONFLICT (record_key) DO UPDATE SET payload=excluded.payload,task_ids=excluded.task_ids;
   END IF;
 ELSIF NEW.bucket='audit' AND NOT NEW.audit_batched AND TG_OP='INSERT' THEN
   UPDATE batuta_audit_size SET entries=entries+1 WHERE id=1;
 END IF;
 RETURN NULL;
END
$$;
DO $$
BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid='batuta_record'::regclass AND tgname='batuta_sync_active') THEN
   CREATE TRIGGER batuta_sync_active AFTER INSERT OR UPDATE OR DELETE ON batuta_record
   FOR EACH ROW EXECUTE FUNCTION batuta_sync_active();
   INSERT INTO batuta_active_run SELECT record_key,payload,batuta_live_attempts(payload)
   FROM batuta_record WHERE bucket='runs' AND coalesce(payload->>'status','') NOT IN ` + terminalSQL + `;
   INSERT INTO batuta_audit_size SELECT 1,count(*) FILTER (WHERE NOT audit_batched),coalesce(bool_or(audit_batched),false)
   FROM batuta_record WHERE bucket='audit';
 END IF;
END
$$;

-- Keep the serial publication step to one round trip. VOLATILE gives each
-- statement a fresh snapshot under READ COMMITTED, so eviction observes the
-- previous publisher even when the legacy eviction lock had to wait.
CREATE OR REPLACE FUNCTION batuta_append_audit(integer,jsonb)
RETURNS void LANGUAGE plpgsql VOLATILE AS $$
BEGIN
 PERFORM pg_advisory_xact_lock(712093220);
 IF (SELECT mixed FROM batuta_audit_size WHERE id=1) THEN
   ` + trimAudit + `;
 ELSE
   DELETE FROM batuta_record WHERE bucket='audit' AND record_key IN (
     SELECT record_key FROM batuta_record WHERE bucket='audit'
     ORDER BY rtrim(payload->>'at','Z') COLLATE "C", record_key COLLATE "C"
     LIMIT (SELECT greatest(entries - $1, 0) FROM batuta_audit_size WHERE id=1));
 END IF;
 INSERT INTO batuta_record(bucket,record_key,payload)
 SELECT 'audit',key,value FROM jsonb_each($2);
END
$$;
CREATE OR REPLACE FUNCTION batuta_publish_audit(integer,jsonb)
RETURNS void LANGUAGE plpgsql VOLATILE AS $$
BEGIN
 UPDATE batuta_revision SET revision=revision+1 WHERE id=1;
 PERFORM batuta_append_audit($1,$2);
END
$$;`

func independent(d Definition) bool {
	if d.FailureWorkflow != "" || len(d.Steps) == 0 {
		return false
	}
	for _, step := range d.Steps {
		if step.Type != "WORKER" && step.Type != "SET" && step.Type != "NOOP" {
			return false
		}
	}
	return true
}

// Lock the canonical run before changing a lease. Publish the affected
// generations or global revision without installing a partial cache.
func (s *Store) independentUpdate(scope string, load func(context.Context, *sql.Tx, *State) (bool, error), fn func(*State) error) (bool, error) {
	if s.pg == nil {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), storageTimeout)
	defer cancel()
	// Bound the number of independent publishers queued on the revision row.
	// Leave pool capacity for worker claims, scheduling and ordinary reads.
	select {
	case s.pg.independentSlots <- struct{}{}:
		defer func() { <-s.pg.independentSlots }()
	case <-ctx.Done():
		return true, ctx.Err()
	}
	tx, err := s.pg.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return true, err
	}
	trace := s.pg.revisionMetrics.trace(tx, revisionCaller(fn), scope)
	defer trace.finish()
	granular := s.pg.granular && (scope == "start" || scope == "scheduler_batch" || scope == "settle" || scope == "conductor_update")
	if err = trace.lockRuns(ctx, granular); err != nil {
		return true, err
	}
	current := emptyState()
	ok, err := load(ctx, tx, &current)
	if err == nil && !ok {
		trace.fallback = true
	}
	if err != nil || !ok {
		return ok, err
	}
	next, audit, changed, err := persistIndependent(ctx, tx, scope, current, fn)
	if err != nil || !changed {
		return true, err
	}
	trace.publishing()
	if granular {
		if (len(audit) > 0 && scope != "start") || (scope != "scheduler_batch" && len(next.Runs) != 1) {
			return true, errors.New("unexpected non-local run mutation")
		}
		ids := make([]string, 0, len(next.Runs))
		for id := range next.Runs {
			ids = append(ids, id)
		}
		if err = publishRuns(ctx, tx, ids); err != nil {
			return true, err
		}
		if len(audit) > 0 {
			data, err := json.Marshal(audit)
			if err != nil {
				return true, err
			}
			if s.pg.batchedAudit {
				_, err = tx.ExecContext(ctx, `INSERT INTO batuta_record(bucket,record_key,payload,audit_batched)
 SELECT 'audit',key,value,true FROM jsonb_each($1::jsonb)`, data)
			} else {
				_, err = tx.ExecContext(ctx, "SELECT batuta_append_audit($1,$2::jsonb)", maxAuditEntries-len(audit), data)
			}
			if err != nil {
				return true, err
			}
		}
	} else if len(audit) > 0 {
		data, err := json.Marshal(audit)
		if err != nil {
			return true, err
		}
		if _, err = tx.ExecContext(ctx, "SELECT batuta_publish_audit($1,$2::jsonb)", maxAuditEntries-len(audit), data); err != nil {
			return true, err
		}
	} else if _, err = tx.ExecContext(ctx, "UPDATE batuta_revision SET revision=revision+1 WHERE id=1"); err != nil {
		return true, err
	}
	if err = trace.commit(); err != nil {
		return true, err
	}
	s.notifyWatchers()
	s.notifyQueues(current, next)
	return true, nil
}

// New independent starts load only immutable definitions. Their only writes
// are the new run, an optional idempotency entry and the audit published by
// the caller. Keep the original runs map empty for queue wakeup detection.
// Replays and mutations of existing records still use the general diff.
func persistIndependent(ctx context.Context, tx *sql.Tx, scope string, current State, fn func(*State) error) (State, map[string]AuditEntry, bool, error) {
	if scope == "start" && len(current.Runs) == 0 && len(current.Idempotency) == 0 {
		next := current
		next.Runs = make(map[string]*Run, 1)
		next.Idempotency = make(map[string]string)
		if err := fn(&next); err != nil {
			return State{}, nil, false, err
		}
		if len(next.Runs) != 1 {
			return State{}, nil, false, errors.New("expected one new independent run")
		}
		for id, run := range next.Runs {
			raw, err := json.Marshal(run)
			if err != nil {
				return State{}, nil, false, err
			}
			if _, err = tx.ExecContext(ctx, `INSERT INTO batuta_record(bucket,record_key,payload,run_created_at)
    VALUES ('runs',$1,$2::jsonb,($2::jsonb->>'createdAt')::timestamptz)`, id, raw); err != nil {
				return State{}, nil, false, err
			}
		}
		for key, id := range next.Idempotency {
			if _, err := tx.ExecContext(ctx, `INSERT INTO batuta_record(bucket,record_key,payload)
    VALUES ('idempotency',$1,to_jsonb($2::text))`, key, id); err != nil {
				return State{}, nil, false, err
			}
		}
		return next, next.Audit, true, nil
	}
	// Independent loaders never include historical audit entries. Persist
	// new entries with the revision, after writing the isolated run under
	// KEY SHARE and its run or idempotency lock.
	var audit map[string]AuditEntry
	before, after, next, err := stateChange(current, func(st *State) error {
		if err := fn(st); err != nil {
			return err
		}
		audit, st.Audit = st.Audit, nil
		return nil
	})
	if err != nil {
		return State{}, nil, false, err
	}
	if !bytes.Equal(before, after) {
		if err = writeRecords(ctx, tx, before, after); err != nil {
			return State{}, nil, false, err
		}
	} else if len(audit) == 0 {
		return State{}, nil, false, nil
	}
	return next, audit, true, nil
}

func (s *Store) startIndependent(name string, version int, key string, fn func(*State) error) (bool, error) {
	if s.pg != nil && s.pg.startBatches && !strings.ContainsRune(key, 0) {
		job := &startJob{key: key, apply: fn}
		group := startGroupKey{name, version}
		s.pg.startGroup.join(group, job, func(jobs []*startJob) {
			if len(jobs) < 2 {
				return
			}
			if err := s.commitStarts(group, jobs); err != nil {
				for _, j := range jobs {
					j.handled = true
					j.err = err
				}
			}
		})
		if job.handled {
			return true, job.err
		}
	}
	return s.independentUpdate("start", func(ctx context.Context, tx *sql.Tx, state *State) (bool, error) {
		if key != "" {
			if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 911))", key); err != nil {
				return true, err
			}
			var prior string
			var raw []byte
			err := tx.QueryRowContext(ctx, `SELECT i.payload#>>'{}',r.payload FROM batuta_record i
    LEFT JOIN batuta_record r ON r.bucket='runs' AND r.record_key=i.payload#>>'{}'
    WHERE i.bucket='idempotency' AND i.record_key=$1`, key).Scan(&prior, &raw)
			if err == nil {
				state.Idempotency[key] = prior
				if raw != nil {
					run := new(Run)
					if err = json.Unmarshal(raw, run); err != nil {
						return true, err
					}
					state.Runs[prior] = run
				}
				return true, nil
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return true, err
			}
		}
		var raw []byte
		err := tx.QueryRowContext(ctx, `SELECT payload FROM batuta_record WHERE bucket='definitions' AND record_key=$1
    AND NOT EXISTS (SELECT 1 FROM batuta_record WHERE bucket='workflowConcurrency' AND record_key=$1)`, name).Scan(&raw)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return true, err
		}
		var defs map[int]Definition
		if err = json.Unmarshal(raw, &defs); err != nil {
			return true, err
		}
		state.Definitions[name] = defs
		definition, ok := state.definition(name, version, false)
		return ok && independent(definition), nil
	}, fn)
}

func (s *Store) settleIndependent(id string, caller workerAuthorization, fn func(*State) error) (bool, error) {
	return s.independentUpdate("settle", func(ctx context.Context, tx *sql.Tx, state *State) (bool, error) {
		row := tx.QueryRowContext(ctx, `SELECT r.payload,(SELECT payload FROM batuta_record WHERE bucket='workerCredentials' AND record_key=$2)
   FROM batuta_active_run a JOIN batuta_record r ON r.bucket='runs' AND r.record_key=a.record_key
   WHERE a.task_ids @> ARRAY[$1::text] FOR UPDATE OF r`, id, caller.ID)
		run, err := loadTaskRun(row, state, caller)
		if errors.Is(err, sql.ErrNoRows) {
			// A completion retry may arrive after its attempt left the live index.
			// Look up the exact attempt to validate the credential, lease and receipt.
			// Do not load the entire history on a lost acknowledgement.
			row = tx.QueryRowContext(ctx, taskAndCredential+byTask+" FOR UPDATE", id, caller.ID)
			run, err = loadTaskRun(row, state, caller)
			if errors.Is(err, sql.ErrNoRows) {
				return true, problem(404, "tarefa não encontrada")
			}
		}
		if err != nil {
			return true, err
		}
		if !final(run.Status) && (run.Parent != "" || !independent(run.Definition)) {
			return false, nil
		}
		return true, nil
	}, fn)
}

// Registrations for the same credential serialize on the installation row.
// Credential issuance and revocation take the exclusive revision lock. A new
// installation still uses that lock to check uniqueness and append its audit.
func (s *Store) refreshInstallation(caller workerAuthorization, apply func(*State) error) (bool, error) {
	return s.independentUpdate("extension_register", func(ctx context.Context, tx *sql.Tx, state *State) (bool, error) {
		var raw, cred []byte
		err := tx.QueryRowContext(ctx, `SELECT payload,(SELECT payload FROM batuta_record WHERE bucket='workerCredentials' AND record_key=$1)
 FROM batuta_record WHERE bucket='extensions' AND record_key=$1 FOR UPDATE`, caller.ID).Scan(&raw, &cred)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return true, err
		}
		var existing installation
		if err = json.Unmarshal(raw, &existing); err != nil {
			return true, err
		}
		state.Extensions = map[string]installation{caller.ID: existing}
		return true, loadCredential(state, caller, cred)
	}, apply)
}

// Polling and registration authenticate frequently. Mutations still validate
// the credential again in the same transaction as the affected row.
func (pg *postgresStore) authorizeWorker(id, digest string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), storageTimeout)
	defer cancel()
	var raw []byte
	err := pg.db.QueryRowContext(ctx, "SELECT payload FROM batuta_record WHERE bucket='workerCredentials' AND record_key=$1", id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var value workerCredential
	if err = json.Unmarshal(raw, &value); err != nil {
		return false, err
	}
	return isWorkerCredentialActive(value, digest, time.Now()), nil
}
