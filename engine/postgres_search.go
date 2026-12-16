package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
)

// All SQL expressions are fixed. Values, including workflow scopes, are bound.
// Truncate nanoseconds before PostgreSQL can round them into the next millisecond.
func millisSQL(field string) string {
	return `floor(extract(epoch from regexp_replace(payload->>'` + field + `','([.][0-9]{3})[0-9]+','\1')::timestamptz)*1000)::bigint`
}

var workflowColumns = map[string]string{
	"workflowId":            `record_key COLLATE "C"`,
	"workflowType":          `(payload#>>'{definition,name}') COLLATE "C"`,
	"status":                `(CASE payload->>'status' WHEN 'CANCELED' THEN 'TERMINATED' ELSE payload->>'status' END) COLLATE "C"`,
	"version":               `(payload#>>'{definition,version}')::int`,
	"priority":              `coalesce((payload->>'priority')::int,0)`,
	"reasonForIncompletion": `coalesce(payload->>'reasonForIncompletion','') COLLATE "C"`,
	"correlationId":         `coalesce(payload->>'correlationId','') COLLATE "C"`,
	"startTime":             millisSQL("createdAt"),
	"updateTime":            millisSQL("updatedAt"),
	"endTime":               `CASE WHEN payload->>'status' IN ` + terminalSQL + ` THEN ` + millisSQL("updatedAt") + ` END`,
}

type workflowFilter struct {
	conditions  []string
	args        []any
	unsupported bool
}

func (f *workflowFilter) bind(v any) string {
	f.args = append(f.args, v)
	return fmt.Sprintf("$%d", len(f.args))
}
func (f *workflowFilter) add(field string, values []string) {
	switch field {
	case "workflowId", "workflowType", "correlationId", "reasonForIncompletion", "status":
	default:
		f.unsupported = true
		return
	}
	args := make([]string, len(values))
	for i, v := range values {
		if strings.ContainsRune(v, 0) {
			f.unsupported = true
			return
		}
		if field == "status" {
			v = strings.ToUpper(v)
		}
		args[i] = v
	}
	f.conditions = append(f.conditions, workflowColumns[field]+" = ANY("+f.bind(args)+"::text[])")
}

// Mirror principal.allowsRun. A named child starts its own scope. Only implicit
// descendants can inherit access, to the same depth as the file backend.
func (f *workflowFilter) scope(actor principal) string {
	if actor.Role != workflowClientRole && actor.Role != approvalClientRole {
		return ""
	}
	names := []string{}
	for name, ok := range actor.Workflows {
		if ok {
			names = append(names, name)
		}
	}
	f.conditions = append(f.conditions, "record_key IN (SELECT id FROM visible)")
	return `WITH RECURSIVE visible(id,depth) AS (
 SELECT record_key,0 FROM batuta_record WHERE bucket='runs'
 AND coalesce(payload->>'implicit','false') <> 'true'
 AND payload#>>'{definition,name}' = ANY(` + f.bind(names) + `::text[])
 UNION ALL
 SELECT r.record_key,v.depth+1 FROM visible v JOIN batuta_record r
 ON r.payload->>'parentId'=v.id WHERE r.bucket='runs' AND r.payload->>'implicit'='true'
 AND v.depth < ` + f.bind(maxRunDepth) + `) `
}

func (s *Store) searchCompatibleRuns(r *http.Request, actor principal, f workflowFilter, matches predicate, needle string) (Object, error) {
	ctx, cancel := context.WithTimeout(r.Context(), storageTimeout)
	defer cancel()
	tx, err := s.pg.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	offset, limit, field, asc := searchOptions(r, workflowSearchFields, "startTime")
	prefix := f.scope(actor)
	from := " FROM batuta_record WHERE bucket='runs'"
	for _, c := range f.conditions {
		from += " AND " + c
	}
	order := " ORDER BY " + workflowColumns[field]
	if asc {
		order += " ASC NULLS FIRST"
	} else {
		order += " DESC NULLS LAST"
	}
	order += `,record_key COLLATE "C"`
	total := 0
	results := []Object{}
	if !f.unsupported {
		if err := tx.QueryRowContext(ctx, prefix+"SELECT count(*)"+from, f.args...).Scan(&total); err != nil {
			return nil, err
		}
		if total <= offset {
			return Object{"totalHits": total, "results": results}, nil
		}
		order += " LIMIT " + f.bind(limit) + " OFFSET " + f.bind(offset)
	}
	// For arbitrary expressions stream only the ordered scalar projection. Retain
	// at most one page and fetch variables only for its authorized IDs.
	rows, err := tx.QueryContext(ctx, prefix+`SELECT record_key,payload#>>'{definition,name}',payload#>>'{definition,version}',
 payload->>'status',coalesce(payload->>'correlationId',''),coalesce(payload->>'reasonForIncompletion',''),
 coalesce(payload->>'priority','0'),(payload->>'createdAt')::text,(payload->>'updatedAt')::text`+from+order, f.args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := []string{}
	byID := map[string]Object{}
	for rows.Next() {
		var run Run
		var created, updated string
		if err := rows.Scan(&run.ID, &run.Definition.Name, &run.Definition.Version, &run.Status, &run.Correlation, &run.Reason, &run.Priority, &created, &updated); err != nil {
			return nil, err
		}
		if err := run.Created.UnmarshalText([]byte(created)); err != nil {
			return nil, err
		}
		if err := run.Updated.UnmarshalText([]byte(updated)); err != nil {
			return nil, err
		}
		item := runView(&run)
		if f.unsupported {
			if !matches(item) || !containsAny(needle, run.ID, run.Definition.Name, run.Correlation) {
				continue
			}
			total++
			if total <= offset || len(results) >= limit {
				continue
			}
		}
		ids = append(ids, run.ID)
		byID[run.ID] = item
		results = append(results, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(ids) > 0 {
		vars, err := tx.QueryContext(ctx, `SELECT record_key,payload->'variables' FROM batuta_record WHERE bucket='runs' AND record_key=ANY($1::text[])`, ids)
		if err != nil {
			return nil, err
		}
		defer vars.Close()
		for vars.Next() {
			var id string
			var raw []byte
			if err := vars.Scan(&id, &raw); err != nil {
				return nil, err
			}
			if raw != nil {
				byID[id]["variables"] = json.RawMessage(raw)
			}
		}
		if err := vars.Err(); err != nil {
			return nil, err
		}
	}
	return Object{"totalHits": total, "results": results}, nil
}
