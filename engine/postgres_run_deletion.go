package main

import (
	"context"
	"database/sql"
	"encoding/json"
)

// Avoid expanding every task array on histories dominated by independent runs.
const postgresRemovalLinks = `
  SELECT run.record_key AS source, ref.id AS target
  FROM batuta_record AS run
  CROSS JOIN LATERAL jsonb_array_elements_text(
    jsonb_build_array(run.payload->>'parentId', run.payload->>'previousId') ||
    jsonb_path_query_array(run.payload, '$.tasks.*[*].child') ||
    jsonb_path_query_array(run.payload, '$.tasks.*[*].children[*]')
  ) AS ref(id)
  JOIN batuta_record AS destination ON destination.bucket='runs' AND destination.record_key=ref.id
  WHERE run.bucket='runs' AND run.record_key<>ref.id
    AND (run.payload ?| ARRAY['parentId','previousId']
         OR run.payload @? '$.tasks.*[*] ? (exists (@.child) || exists (@.children))')
`

func populatePostgresDeletionStatus(ctx context.Context, tx *sql.Tx, items []summary) error {
	terminal := []string{}
	for _, item := range items {
		if final(item.Status) {
			terminal = append(terminal, item.ID)
		}
	}
	related, protected := map[string]bool{}, map[string]bool{}
	if len(terminal) != 0 {
		// Project only the same four kinds of link used by runRemovalIndex.
		// Ignore missing targets, and consider both ends of every live relation.
		rows, err := tx.QueryContext(ctx, `
WITH links AS (
`+postgresRemovalLinks+`    AND (run.record_key=ANY($1::text[]) OR ref.id=ANY($1::text[]))
)
SELECT DISTINCT selected.id FROM links
JOIN unnest($1::text[]) AS selected(id) ON selected.id IN (links.source, links.target)`, terminal)
		if err != nil {
			return err
		}
		if err := collectRunIDs(rows, related); err != nil {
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
