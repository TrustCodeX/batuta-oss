package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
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
   ELSIF OLD.bucket='audit' THEN
     UPDATE batuta_audit_size SET entries=entries-1 WHERE id=1;
   END IF;
 ELSIF NEW.bucket='runs' THEN
   IF coalesce(NEW.payload->>'status','') IN ` + terminalSQL + ` THEN
     DELETE FROM batuta_active_run WHERE record_key=NEW.record_key;
   ELSE
     INSERT INTO batuta_active_run VALUES(NEW.record_key,NEW.payload,batuta_live_attempts(NEW.payload))
     ON CONFLICT (record_key) DO UPDATE SET payload=excluded.payload,task_ids=excluded.task_ids;
   END IF;
 ELSIF NEW.bucket='audit' AND TG_OP='INSERT' THEN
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
   INSERT INTO batuta_audit_size SELECT 1,count(*) FROM batuta_record WHERE bucket='audit';
 END IF;
END
$$;`

func independent(d Definition) bool {
	if d.FailureWorkflow != "" || len(d.Steps) == 0 {
		return false
	}
	for _, step := range d.Steps {
		if step.Type != "WORKER" {
			return false
		}
	}
	return true
}

// KEY SHARE excludes full-state writers but permits concurrent independent
// runs and claims. Always lock the canonical run before changing a lease.
// Publish via revision increment, never install a partial state in the cache.
func (s *Store) independentUpdate(load func(context.Context, *sql.Tx, *State) (bool, error), fn func(*State) error) (bool, error) {
	if s.pg == nil {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), storageTimeout)
	defer cancel()
	tx, err := s.pg.db.BeginTx(ctx, nil)
	if err != nil {
		return true, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SELECT revision FROM batuta_revision WHERE id=1 FOR KEY SHARE"); err != nil {
		return true, err
	}
	current := emptyState()
	ok, err := load(ctx, tx, &current)
	if err != nil || !ok {
		return ok, err
	}
	before, after, next, err := stateChange(current, fn)
	if err != nil {
		return true, err
	}
	if bytes.Equal(before, after) {
		return true, nil
	}
	// Serialize audit eviction with the final revision increment. Separate
	// statements ensure the count sees the preceding writer under READ COMMITTED.
	if _, err = tx.ExecContext(ctx, "UPDATE batuta_revision SET revision=revision+1 WHERE id=1"); err != nil {
		return true, err
	}
	if len(next.Audit) > 0 {
		if _, err = tx.ExecContext(ctx, trimAudit, maxAuditEntries-len(next.Audit)); err != nil {
			return true, err
		}
	}
	if err = writeRecords(ctx, tx, before, after); err != nil {
		return true, err
	}
	if err = tx.Commit(); err != nil {
		return true, err
	}
	s.notifyWatchers()
	s.notifyQueues(current, next)
	return true, nil
}

func (s *Store) startIndependent(name string, version int, key string, fn func(*State) error) (bool, error) {
	return s.independentUpdate(func(ctx context.Context, tx *sql.Tx, state *State) (bool, error) {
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
		return independent(defs[version]), nil
	}, fn)
}

func (s *Store) settleIndependent(id string, caller workerAuthorization, fn func(*State) error) (bool, error) {
	return s.independentUpdate(func(ctx context.Context, tx *sql.Tx, state *State) (bool, error) {
		var raw, cred []byte
		err := tx.QueryRowContext(ctx, `SELECT r.payload,(SELECT payload FROM batuta_record WHERE bucket='workerCredentials' AND record_key=$2)
   FROM batuta_active_run a JOIN batuta_record r ON r.bucket='runs' AND r.record_key=a.record_key
   WHERE a.task_ids @> ARRAY[$1::text] FOR UPDATE OF r`, id, caller.ID).Scan(&raw, &cred)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return true, err
		}
		run := new(Run)
		if err = json.Unmarshal(raw, run); err != nil {
			return true, err
		}
		if run.Parent != "" || !independent(run.Definition) {
			return false, nil
		}
		if cred != nil {
			var c workerCredential
			if err = json.Unmarshal(cred, &c); err != nil {
				return true, err
			}
			state.WorkerCredentials = map[string]workerCredential{caller.ID: c}
		}
		state.Runs[run.ID] = run
		return true, nil
	}, fn)
}
