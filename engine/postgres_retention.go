package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"
)

// Work on IDs in transaction-local tables. Nothing survives rollback and no
// historical task payload enters the engine until a complete batch is chosen.
func expiredPostgresIDs(ctx context.Context, tx *sql.Tx, cutoff time.Time, protected map[string]bool) ([]string, error) {
	skip := []string{}
	for id := range protected {
		skip = append(skip, id)
	}
	// Batuta persists UTC RFC3339Nano timestamps. Preserve the sub-microsecond
	// fraction when comparing to the cutoff, including imported offset dates.
	res, err := tx.ExecContext(ctx, `CREATE TEMP TABLE batuta_expired ON COMMIT DROP AS
 WITH dates AS (
 SELECT record_key AS id, payload->>'updatedAt' AS at FROM batuta_record
 WHERE bucket='runs' AND payload->>'status' IN `+terminalSQL+` AND NOT (record_key=ANY($1::text[]))
 ), normalized AS (
 SELECT id, CASE WHEN right(at,1)='Z' THEN rtrim(at,'Z')
 WHEN right(at,6)='+00:00' THEN left(at,-6)
 ELSE to_char(regexp_replace(at,'[.][0-9]+','')::timestamptz AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS')
 ||coalesce(substring(at from '[.][0-9]+'),'') END COLLATE "C" AS stamp FROM dates
 )
 SELECT id,stamp FROM normalized WHERE stamp <= $2`, skip, cutoff.UTC().Format("2006-01-02T15:04:05.999999999"))
	if err != nil {
		return nil, err
	}
	n, err := res.RowsAffected()
	if err != nil || n == 0 {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `
 CREATE UNIQUE INDEX ON batuta_expired(id);
 CREATE INDEX ON batuta_expired(stamp,id);
 CREATE TEMP TABLE batuta_edges ON COMMIT DROP AS
 WITH links AS (`+postgresRemovalLinks+`)
 SELECT source,target FROM links UNION ALL SELECT target,source FROM links;
 CREATE INDEX ON batuta_edges(source);
 ANALYZE batuta_edges;
 ANALYZE batuta_expired;`); err != nil {
		return nil, err
	}
	// Walk both directions, including through protected and recent runs. UNION
	// terminates cycles. Discard the entire component from consideration even
	// when it is too large or includes an ineligible member.
	ids := []string{}
	for len(ids) < maxRunRemoval {
		var raw []byte
		var size int
		err := tx.QueryRowContext(ctx, `WITH RECURSIVE family(id) AS (
 (SELECT id FROM batuta_expired ORDER BY stamp,id LIMIT 1)
 UNION SELECT e.target FROM family f JOIN batuta_edges e ON e.source=f.id
 ), picked AS (
 DELETE FROM batuta_expired WHERE id IN (SELECT id FROM family) RETURNING id,stamp
 )
 SELECT (SELECT count(*) FROM family), (SELECT json_agg(id ORDER BY stamp,id) FROM
 (SELECT id,stamp FROM picked LIMIT $1) members)`, maxRunRemoval-len(ids)).Scan(&size, &raw)
		if err != nil {
			return nil, err
		}
		if size == 0 {
			break
		}
		var group []string
		if err := json.Unmarshal(raw, &group); err != nil {
			return nil, err
		}
		if len(group) == size {
			ids = append(ids, group...)
		}
	}
	return ids, nil
}

func (s *Store) removePostgresRuns(ctx context.Context, ids []string, cutoff *time.Time, actor principal, now time.Time) (runRemoval, error) {
	result := runRemoval{IDs: []string{}}
	ctx, cancel := context.WithTimeout(ctx, storageTimeout)
	defer cancel()
	tx, err := s.pg.db.BeginTx(ctx, nil)
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	// Same writer fence as the scheduler. No replica may attach a child or
	// change schedule protection between selection, export and deletion.
	if _, err = tx.ExecContext(ctx, "SELECT revision FROM batuta_revision WHERE id=1 FOR UPDATE"); err != nil {
		return result, err
	}
	protected := map[string]bool{}
	if err = postgresScheduledDeletionProtection(ctx, tx, protected); err != nil {
		return result, err
	}
	related := map[string][]string{}
	if cutoff != nil {
		ids, err = expiredPostgresIDs(ctx, tx, *cutoff, protected)
		if err != nil || len(ids) == 0 {
			return result, err
		}
	} else {
		rows, err := tx.QueryContext(ctx, postgresRemovalLinks+` AND (run.record_key=ANY($1::text[]) OR ref.id=ANY($1::text[]))
 AND NOT (run.record_key=ANY($1::text[]) AND ref.id=ANY($1::text[])) LIMIT 1`, ids)
		if err != nil {
			return result, err
		}
		defer rows.Close()
		if rows.Next() {
			var a, b string
			if err := rows.Scan(&a, &b); err != nil {
				return result, err
			}
			related[a] = []string{b}
			related[b] = []string{a}
		}
		if err := rows.Close(); err != nil {
			return result, err
		}
		if err := rows.Err(); err != nil {
			return result, err
		}
	}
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
		state.Runs[id] = &run
	}
	if err = rows.Err(); err != nil {
		return result, err
	}
	runs, err := state.removableRuns(ids, related, protected)
	if err != nil {
		return result, err
	}
	result, err = removeExportedRuns(&state, s.retentionDir, actor, runs, now)
	if err != nil {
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
	if _, err = tx.ExecContext(ctx, "UPDATE batuta_revision SET revision=revision+1 WHERE id=1"); err != nil {
		return result, err
	}
	if err = tx.Commit(); err != nil {
		return result, err
	}
	s.notifyWatchers()
	return result, nil
}
