package main

import (
	"context"
	"database/sql"
	"encoding/json"
)

// Split outbound primary-key lookups from inbound GIN probes. A single OR
// across the two sides of a join can force a full scan of every task history.
const postgresRemovalLinks = `
 SELECT src.record_key AS source,dst.record_key AS target FROM batuta_record src
 CROSS JOIN LATERAL unnest(batuta_links_v1(src.payload)) ref(id)
 JOIN batuta_record dst ON dst.bucket='runs' AND dst.record_key=ref.id
 WHERE src.bucket='runs' AND src.record_key=ANY($1::text[]) AND src.record_key<>ref.id
 UNION ALL
 -- Parameterize one GIN probe per target. For a constant array of 100
 -- IDs PostgreSQL can estimate 40% selectivity and scan the entire table.
 SELECT src.record_key,ref.id FROM unnest($1::text[]) ref(id)
 CROSS JOIN LATERAL (
   SELECT record_key FROM batuta_record WHERE bucket='runs'
   AND cardinality(batuta_links_v1(payload))>0 AND batuta_links_v1(payload) @> ARRAY[ref.id] AND record_key<>ref.id
   OFFSET 0
 ) src`

func postgresLinkedIDs(ctx context.Context, tx *sql.Tx, ids []string, related map[string]bool) error {
	rows, err := tx.QueryContext(ctx, `WITH links AS (`+postgresRemovalLinks+`)
 SELECT source FROM links WHERE source=ANY($1::text[])
 UNION SELECT target FROM links WHERE target=ANY($1::text[])`, ids)
	if err != nil {
		return err
	}
	return collectRunIDs(rows, related)
}

func populatePostgresDeletionStatus(ctx context.Context, tx *sql.Tx, items []summary) error {
	terminal := []string{}
	for _, item := range items {
		if final(item.Status) {
			terminal = append(terminal, item.ID)
		}
	}
	related, protected := map[string]bool{}, map[string]bool{}
	if len(terminal) != 0 {
		if _, err := tx.ExecContext(ctx, "SET LOCAL jit=off"); err != nil {
			return err
		}
		if err := postgresLinkedIDs(ctx, tx, terminal, related); err != nil {
			return err
		}
		if err := postgresScheduledDeletionProtection(ctx, tx, protected); err != nil {
			return err
		}
	}
	for i := range items {
		item := &items[i]
		item.DeletionStatus = deletionStatus(item.Status, protected[item.ID], related[item.ID])
	}
	return nil
}

func postgresScheduledDeletionProtection(ctx context.Context, tx *sql.Tx, protected map[string]bool) error {
	rows, err := tx.QueryContext(ctx, `SELECT payload FROM batuta_record WHERE bucket='schedules' AND payload->>'enabled'='true'`)
	if err != nil {
		return err
	}
	defer rows.Close()
	keys := []string{}
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return err
		}
		var schedule Schedule
		if err := json.Unmarshal(raw, &schedule); err != nil {
			return err
		}
		protected[schedule.LastRun] = true
		if schedule.Last != nil {
			keys = append(keys, fingerprint([]any{schedule.Name, schedule.Last.UnixNano()}))
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}
	slots, err := tx.QueryContext(ctx, `SELECT payload->>'workflowId' FROM batuta_record
WHERE bucket='scheduleExecutions' AND record_key=ANY($1::text[]) AND payload ? 'workflowId'`, keys)
	if err != nil {
		return err
	}
	return collectRunIDs(slots, protected)
}

func collectRunIDs(rows *sql.Rows, ids map[string]bool) error {
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		ids[id] = true
	}
	return rows.Err()
}
