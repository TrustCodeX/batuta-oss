package main

import (
	"context"
	"fmt"
	"strings"
	"time"
)

type historicalMetrics struct {
	runs, recent, attempts map[string]int
	completed              int
	duration               float64
	buckets                map[float64]uint64
}

func (s *Store) postgresMetrics(ctx context.Context, now time.Time, detailed bool) (historicalMetrics, error) {
	stats := historicalMetrics{
		runs: map[string]int{}, recent: map[string]int{}, attempts: map[string]int{}, buckets: map[float64]uint64{},
	}
	ctx, cancel := context.WithTimeout(ctx, storageTimeout)
	defer cancel()
	rows, err := s.pg.db.QueryContext(ctx, `
SELECT payload->>'status', count(*), count(*) FILTER (WHERE run_created_at > $1),
       coalesce(sum(greatest(0,extract(epoch FROM (payload->>'updatedAt')::timestamptz - run_created_at)))
           FILTER (WHERE payload->>'status'='COMPLETED'), 0)
FROM batuta_record WHERE bucket='runs' AND coalesce(payload->>'implicit','false') <> 'true'
GROUP BY payload->>'status'`, now.Add(-24*time.Hour))
	if err != nil {
		return stats, err
	}
	defer rows.Close()
	for rows.Next() {
		var status string
		var count, recent int
		var duration float64
		if err := rows.Scan(&status, &count, &recent, &duration); err != nil {
			return stats, err
		}
		stats.runs[status] = count
		if recent > 0 {
			stats.recent[status] = recent
		}
		if status == "COMPLETED" {
			stats.completed, stats.duration = count, duration
		}
	}
	if err := rows.Err(); err != nil || !detailed {
		return stats, err
	}
	tasks, err := s.pg.db.QueryContext(ctx, `
SELECT attempt->>'status', count(*)
FROM batuta_record record,
LATERAL jsonb_each(coalesce(nullif(record.payload->'tasks', 'null'), '{}'::jsonb)) AS refs(ref, attempts),
LATERAL jsonb_array_elements(coalesce(nullif(refs.attempts, 'null'), '[]'::jsonb)) AS states(attempt)
WHERE bucket='runs'
GROUP BY attempt->>'status'`)
	if err != nil {
		return stats, err
	}
	defer tasks.Close()
	for tasks.Next() {
		var status string
		var count int
		if err := tasks.Scan(&status, &count); err != nil {
			return stats, err
		}
		stats.attempts[status] = count
	}
	if err := tasks.Err(); err != nil {
		return stats, err
	}
	conditions := make([]string, 0, len(workflowBuckets))
	args := make([]any, 0, len(workflowBuckets))
	counts := make([]uint64, len(workflowBuckets))
	dest := make([]any, 0, len(workflowBuckets))
	for i, upper := range workflowBuckets {
		conditions = append(conditions, fmt.Sprintf("count(*) FILTER (WHERE duration <= $%d)", i+1))
		args = append(args, upper)
		dest = append(dest, &counts[i])
	}
	err = s.pg.db.QueryRowContext(ctx, `SELECT `+strings.Join(conditions, ",")+`
FROM (
    SELECT greatest(0,extract(epoch FROM (payload->>'updatedAt')::timestamptz - run_created_at)) AS duration
    FROM batuta_record WHERE bucket='runs' AND payload->>'status'='COMPLETED' AND coalesce(payload->>'implicit','false') <> 'true'
) completed`, args...).Scan(dest...)
	if err != nil {
		return stats, err
	}
	for i, bound := range workflowBuckets {
		stats.buckets[bound] = counts[i]
	}
	return stats, nil
}

func (stats historicalMetrics) apply(overview *overview) {
	overview.Runs, overview.Recent = stats.runs, stats.recent
	overview.CompletedCount, overview.CompletionSeconds = stats.completed, stats.duration
}

func (s *Store) postgresScheduleFailures(slots []scheduleObservation) error {
	runIDs := []string{}
	for _, value := range slots {
		if value.runID != "" && value.failed == 0 {
			runIDs = append(runIDs, value.runID)
		}
	}
	if len(runIDs) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), storageTimeout)
	defer cancel()
	rows, err := s.pg.db.QueryContext(ctx, `
SELECT record_key FROM batuta_record WHERE bucket='runs' AND record_key=ANY($1::text[])
AND (payload->>'status') IN `+terminalSQL+` AND (payload->>'status') <> 'COMPLETED'`, runIDs)
	if err != nil {
		return err
	}
	defer rows.Close()
	failed := map[string]bool{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		failed[id] = true
	}
	for i := range slots {
		if failed[slots[i].runID] {
			slots[i].failed = 1
		}
	}
	return rows.Err()
}
