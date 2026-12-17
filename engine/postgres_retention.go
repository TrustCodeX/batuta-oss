package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// Recheck under the scheduler fence. A new child, a newly resolvable
// dangling link or a schedule advance can invalidate an unchanged payload.
func validateRemoval(ctx context.Context, tx *sql.Tx, ids []string, versions map[string][32]byte) error {
	protected := map[string]bool{}
	if err := postgresScheduledDeletionProtection(ctx, tx, protected); err != nil {
		return err
	}
	for _, id := range ids {
		if protected[id] {
			return problem(409, "execução protegida pelo agendamento: "+id)
		}
	}
	var a, b string
	err := tx.QueryRowContext(ctx, `SELECT source,target FROM (`+postgresRemovalLinks+`) links
 WHERE NOT (source=ANY($1::text[]) AND target=ANY($1::text[])) LIMIT 1`, ids).Scan(&a, &b)
	if err == nil {
		if _, ok := versions[a]; ok {
			a = b
		}
		return problem(409, "inclua as execuções relacionadas na seleção: "+a)
	}
	if err != sql.ErrNoRows {
		return err
	}
	rows, err := tx.QueryContext(ctx, "SELECT record_key,payload FROM batuta_record WHERE bucket='runs' AND record_key=ANY($1::text[])", ids)
	if err != nil {
		return err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var id string
		var raw []byte
		if err := rows.Scan(&id, &raw); err != nil {
			return err
		}
		if sha256.Sum256(raw) != versions[id] {
			return problem(409, "execução alterada durante a exportação: "+id)
		}
		n++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if n != len(versions) {
		return problem(409, "execução removida durante a exportação")
	}
	return nil
}

func (s *Store) removePostgresRuns(ctx context.Context, ids []string, cutoff *time.Time, actor principal, now time.Time) (runRemoval, error) {
	result := runRemoval{IDs: []string{}}
	ctx, cancel := context.WithTimeout(ctx, storageTimeout)
	defer cancel()
	tx, err := s.pg.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return result, err
	}
	op := "run_removal"
	if cutoff != nil {
		op = "retention"
	}
	trace := s.pg.revisionMetrics.trace(tx, op, "retention")
	defer trace.finish()
	// The planner costs inbound probes as thousands of rows per ID even
	// when no links exist. Avoid compiling a new JIT program for each batch.
	if _, err = tx.ExecContext(ctx, "SET LOCAL jit=off"); err != nil {
		return result, err
	}
	// READ COMMITTED gives validation a fresh snapshot after taking the fence.
	if cutoff != nil {
		var acquired bool
		if err = tx.QueryRowContext(ctx, "SELECT pg_try_advisory_xact_lock(712093221)").Scan(&acquired); err != nil {
			return result, err
		}
		if !acquired {
			result.Busy = true
			return result, nil
		}
	}
	protected := map[string]bool{}
	if err = postgresScheduledDeletionProtection(ctx, tx, protected); err != nil {
		return result, err
	}

	if cutoff != nil {
		ids, err = expiredPostgresIDs(ctx, tx, *cutoff, protected)
		if err != nil || len(ids) == 0 {
			return result, err
		}
	}
	versions := map[string][32]byte{}
	state := emptyState()
	rows, err := tx.QueryContext(ctx, "SELECT record_key,payload FROM batuta_record WHERE bucket='runs' AND record_key=ANY($1::text[])", ids)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		var id string
		var run Run
		if err := rows.Scan(&id, &raw); err != nil {
			return result, err
		}
		if err := json.Unmarshal(raw, &run); err != nil {
			return result, err
		}
		if id != run.ID || (cutoff != nil && run.Updated.After(*cutoff)) {
			return result, fmt.Errorf("invalid retention candidate %s", id)
		}
		versions[id] = sha256.Sum256(raw)
		state.Runs[id] = &run
	}
	if err = rows.Err(); err != nil {
		return result, err
	}
	runs, err := state.removableRuns(ids, nil, protected)
	if err != nil {
		return result, err
	}
	result, err = removeExportedRuns(&state, s.retentionDir, actor, runs, now)
	if err != nil {
		return result, err
	}
	// The archive is durable before deletion. Remove it on known aborts, but
	// retain it if COMMIT itself fails (the outcome can be ambiguous).
	keepArchive := false
	defer func() {
		if !keepArchive {
			os.Remove(filepath.Join(s.retentionDir, result.Archive))
		}
	}()
	if _, err = trace.lock(ctx, false); err != nil {
		return result, err
	}
	locked := trace.acquired
	if err = validateRemoval(ctx, tx, result.IDs, versions); err != nil {
		return result, err
	}
	if _, err = tx.ExecContext(ctx, trimAudit, maxAuditEntries-len(state.Audit)); err != nil {
		return result, err
	}
	deleted, err := tx.ExecContext(ctx, "DELETE FROM batuta_record WHERE bucket='runs' AND record_key=ANY($1::text[])", result.IDs)
	if err != nil {
		return result, err
	}
	count, err := deleted.RowsAffected()
	if err == nil && count != int64(len(result.IDs)) {
		return result, fmt.Errorf("exported %d runs but deleted %d", len(result.IDs), count)
	}
	if err != nil {
		return result, err
	}
	after, err := json.Marshal(state)
	if err != nil {
		return result, err
	}
	if err = writeRecords(ctx, tx, []byte("{}"), after); err != nil {
		return result, err
	}
	trace.publishing()
	if _, err = tx.ExecContext(ctx, "UPDATE batuta_revision SET revision=revision+1 WHERE id=1"); err != nil {
		return result, err
	}
	keepArchive = true
	if err = trace.commit(); err != nil {
		return result, err
	}
	result.WriteTime = time.Since(locked)
	if cutoff != nil && len(runs) > 0 {
		result.Lag = cutoff.Sub(runs[0].Updated)
	}
	s.notifyWatchers()
	return result, nil
}
