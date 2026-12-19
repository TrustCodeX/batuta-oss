package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

type startGroupKey struct {
	name    string
	version int
}
type startJob struct {
	key     string
	apply   func(*State) error
	handled bool
	err     error
}

// Hold the same registry fence as a single start. Lock by advisory ID, not
// by key text, so overlapping batches always acquire locks in the same order.
// Replays and repeated keys use the ordinary path after this transaction ends.
func (s *Store) commitStarts(group startGroupKey, jobs []*startJob) error {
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
	trace := pg.revisionMetrics.trace(tx, "start_batch", "start")
	defer trace.finish()
	if err = trace.lockRuns(ctx, true); err != nil {
		return err
	}
	keys := make([]string, 0, len(jobs))
	for _, j := range jobs {
		if j.key != "" {
			keys = append(keys, j.key)
		}
	}
	var raw []byte
	err = tx.QueryRowContext(ctx, `SELECT payload FROM batuta_record
 WHERE bucket='definitions' AND record_key=$1 AND NOT EXISTS
 (SELECT 1 FROM batuta_record WHERE bucket='workflowConcurrency' AND record_key=$1)`, group.name).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		trace.fallback = true
		return nil
	}
	if err != nil {
		return err
	}
	next := emptyState()
	var defs map[int]Definition
	if err = json.Unmarshal(raw, &defs); err != nil {
		return err
	}
	next.Definitions[group.name] = defs
	d, ok := next.definition(group.name, group.version, false)
	if !ok || !independent(d) {
		trace.fallback = true
		return nil
	}
	var prior []string
	if len(keys) > 0 {
		if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(id) FROM
 (SELECT DISTINCT hashtextextended(k,911) id FROM unnest($1::text[]) k ORDER BY id) locks`, keys); err != nil {
			return err
		}
		// A separate READ COMMITTED snapshot sees transactions we just waited for.
		if err = tx.QueryRowContext(ctx, `SELECT to_json(ARRAY(SELECT record_key FROM batuta_record
 WHERE bucket='idempotency' AND record_key=ANY($1::text[])))`, keys).Scan(&raw); err != nil {
			return err
		}
		if err = json.Unmarshal(raw, &prior); err != nil {
			return err
		}
	}
	seen := map[string]bool{}
	for _, key := range prior {
		seen[key] = true
	}
	next.Audit = map[string]AuditEntry{}
	var ids []string
	for _, j := range jobs {
		if j.key != "" && seen[j.key] {
			continue
		}
		local := emptyState()
		local.Definitions[group.name] = defs
		j.handled = true
		if j.err = j.apply(&local); j.err != nil {
			continue
		}
		if len(local.Runs) != 1 || len(local.Audit) > 1 {
			return errors.New("unexpected independent start")
		}
		for id, run := range local.Runs {
			if j.key != "" {
				if local.Idempotency[j.key] != id {
					return errors.New("unexpected start key")
				}
				next.Idempotency[j.key] = id
				seen[j.key] = true
			}
			next.Runs[id] = run
			ids = append(ids, id)
		}
		for id, entry := range local.Audit {
			next.Audit[id] = entry
		}
	}
	if len(ids) == 0 {
		trace.fallback = true
		return nil
	}
	data, err := json.Marshal([]any{next.Runs, next.Idempotency, next.Audit})
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO batuta_record(bucket,record_key,payload,run_created_at,audit_batched)
 SELECT 'runs',key,value,(value->>'createdAt')::timestamptz,false FROM jsonb_each($1::jsonb->0)
 UNION ALL SELECT 'idempotency',key,value,NULL,false FROM jsonb_each($1::jsonb->1)
 UNION ALL SELECT 'audit',key,value,NULL,true FROM jsonb_each($1::jsonb->2)`, data); err != nil {
		// A PostgreSQL data exception (e.g. JSON containing a NUL) aborts
		// the INSERT before commit. Isolate it on the single-start path.
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && strings.HasPrefix(pgErr.Code, "22") {
			for _, j := range jobs {
				if j.err == nil {
					j.handled = false
				}
			}
			trace.fallback = true
			return nil
		}
		return err
	}
	trace.publishing()
	if err = publishRuns(ctx, tx, ids); err != nil {
		return err
	}
	if err = trace.commit(); err != nil {
		return err
	}
	s.notifyWatchers()
	s.notifyQueues(State{}, next)
	return nil
}
