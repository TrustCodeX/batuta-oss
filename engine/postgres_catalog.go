package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
)

// Read only the records used by a console view, in a single snapshot.
// A cache miss on an unrelated scheduler revision must not hydrate every
// definition just to authenticate the request or open a single workflow.
func (s *Store) readRecords(ctx context.Context, query, key string, fn func(*State) any) (json.RawMessage, error) {
	if s.pg == nil {
		return s.readActive(fn)
	}
	ctx, cancel := context.WithTimeout(ctx, storageTimeout)
	defer cancel()
	var raw []byte
	if err := s.pg.db.QueryRowContext(ctx, query, key).Scan(&raw); err != nil {
		return nil, err
	}
	state, err := decodeState(raw)
	if err != nil {
		return nil, err
	}
	return json.Marshal(fn(&state))
}

const sessionRecords = `(WITH scheduling AS (
 SELECT bucket,record_key,payload FROM batuta_record WHERE bucket='consoleSessions' AND record_key=$1
 UNION ALL
 SELECT u.bucket,u.record_key,u.payload FROM batuta_record s
 JOIN batuta_record u ON u.bucket='localUsers' AND u.record_key=s.payload#>>'{user,subject}'
 WHERE s.bucket='consoleSessions' AND s.record_key=$1 AND s.payload#>>'{user,method}'='local'` + activeSuffix

const workflowRecords = `(WITH scheduling AS (
 SELECT bucket,record_key,payload FROM batuta_record WHERE bucket IN ('definitions','deletedDefinitions') AND record_key=$1` + activeSuffix

func (a *api) showWorkflow(w http.ResponseWriter, r *http.Request, fn func(*State) any) error {
	value, err := a.store.readRecords(r.Context(), workflowRecords, r.PathValue("name"), fn)
	return showState(w, value, err)
}

// Mirror occupiesWorkflowSlot, counting only live runs of this workflow.
func (pg *postgresStore) catalogConcurrency(ctx context.Context, name string) (concurrencyView, error) {
	ctx, cancel := context.WithTimeout(ctx, storageTimeout)
	defer cancel()
	result := concurrencyView{Workflow: name}
	err := pg.db.QueryRowContext(ctx, `SELECT coalesce((c.payload->>'limit')::int,0),
 (SELECT count(*) FROM batuta_active_run WHERE payload#>>'{definition,name}'=$1
   AND payload->>'status' IN ('RUNNING','PAUSED') AND coalesce(payload->>'parentId','')=''),
 (SELECT count(*) FROM batuta_active_run WHERE payload#>>'{definition,name}'=$1 AND payload->>'status'='QUEUED')
 FROM batuta_record d LEFT JOIN batuta_record c ON c.bucket='workflowConcurrency' AND c.record_key=$1
 WHERE d.bucket='definitions' AND d.record_key=$1 AND d.payload<>'{}'::jsonb`, name).Scan(&result.Limit, &result.Active, &result.Queued)
	if err == sql.ErrNoRows {
		return result, problem(404, "registro não encontrado")
	}
	return result, err
}
