package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const selectRunByID = "SELECT payload FROM batuta_record WHERE bucket='runs' AND record_key=$1"

func (s *Store) postgresRun(ctx context.Context, id string) (*Run, error) {
	ctx, cancel := context.WithTimeout(ctx, storageTimeout)
	defer cancel()
	return scanPostgresRun(s.pg.db.QueryRowContext(ctx, selectRunByID, id))
}

func scanPostgresRun(row *sql.Row) (*Run, error) {
	var data []byte
	err := row.Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var run Run
	if err := json.Unmarshal(data, &run); err != nil {
		return nil, err
	}
	return &run, nil
}

func (s *Store) searchPostgresRuns(ctx context.Context, q url.Values, includeDeletion bool) (Object, error) {
	filter := " FROM batuta_record WHERE bucket='runs'"
	args := []any{}
	arg := func(value any) string {
		args = append(args, value)
		return fmt.Sprintf("$%d", len(args))
	}
	if q.Get("includeInternal") == "false" {
		filter += " AND coalesce(payload->>'implicit', 'false') <> 'true'"
	}
	if correlation := q.Get("correlationId"); correlation != "" {
		filter += " AND payload->>'correlationId' = " + arg(correlation)
	}
	if from, err := time.Parse(time.RFC3339, q.Get("from")); err == nil && !from.IsZero() {
		filter += " AND run_created_at >= " + arg(from)
	}
	if to, err := time.Parse(time.RFC3339, q.Get("to")); err == nil && !to.IsZero() {
		filter += " AND run_created_at < " + arg(to)
	}
	if status := q.Get("status"); status != "" {
		filter += " AND payload->>'status' = " + arg(status)
	}
	if name := q.Get("workflow"); name != "" {
		filter += " AND payload#>>'{definition,name}' = " + arg(name)
	}
	if needle := strings.ToLower(q.Get("q")); needle != "" {
		filter += " AND strpos(lower(concat_ws(' ', payload#>>'{definition,name}', record_key, payload->>'correlationId')), " + arg(needle) + ") > 0"
	}
	limit, _ := strconv.Atoi(q.Get("limit"))
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	offset, _ := strconv.Atoi(q.Get("offset"))
	ctx, cancel := context.WithTimeout(ctx, storageTimeout)
	defer cancel()
	tx, err := s.pg.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var total int
	if err := tx.QueryRowContext(ctx, "SELECT count(*)"+filter, args...).Scan(&total); err != nil {
		return nil, err
	}
	items := []summary{}
	if offset >= total || total == 0 {
		return Object{"total": total, "items": items}, nil
	}
	rows, err := tx.QueryContext(ctx, `
SELECT jsonb_build_object('id',record_key,'name',payload#>'{definition,name}',
    'environment', payload#>'{definition,environment}', 'version', payload#>'{definition,version}', 'status', payload->'status',
    'correlationId', payload->'correlationId','createdAt',payload->'createdAt','updatedAt',payload->'updatedAt')
`+filter+" ORDER BY run_created_at DESC, record_key LIMIT "+arg(limit)+" OFFSET "+arg(max(0, offset)), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		var run summary
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &run); err != nil {
			return nil, err
		}
		items = append(items, run)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if includeDeletion {
		if err := populatePostgresDeletionStatus(ctx, tx, items); err != nil {
			return nil, err
		}
	}
	return Object{"total": total, "items": items}, nil
}
