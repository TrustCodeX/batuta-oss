package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
)

// Include completed attempts and retries. The live dispatch index contains
// only the last running attempt and cannot serve historical logs.
const taskIDs = `jsonb_path_query_array(payload,'$.tasks.*[*].id')`
const byTask = `bucket='runs' AND ` + taskIDs + ` @> jsonb_build_array($1::text)`

func loadTaskRun(row *sql.Row, state *State, caller workerAuthorization) (*Run, error) {
	var raw, cred []byte
	if err := row.Scan(&raw, &cred); err != nil {
		return nil, err
	}
	run := new(Run)
	if err := json.Unmarshal(raw, run); err != nil {
		return nil, err
	}
	if err := loadCredential(state, caller, cred); err != nil {
		return nil, err
	}
	state.Runs[run.ID] = run
	return run, nil
}

func loadCredential(state *State, caller workerAuthorization, cred []byte) error {
	if cred == nil {
		return nil
	}
	var c workerCredential
	if err := json.Unmarshal(cred, &c); err != nil {
		return err
	}
	state.WorkerCredentials = map[string]workerCredential{caller.ID: c}
	return nil
}

const taskAndCredential = `SELECT payload,(SELECT payload FROM batuta_record WHERE bucket='workerCredentials' AND record_key=$2) FROM batuta_record WHERE `

func (a *api) showTask(w http.ResponseWriter, r *http.Request, fn func(*State) any) error {
	if a.store.pg == nil {
		return a.show(w, fn)
	}
	ctx, cancel := context.WithTimeout(r.Context(), storageTimeout)
	defer cancel()
	caller := actingWorker(ctx)
	state := emptyState()
	_, err := loadTaskRun(a.store.pg.db.QueryRowContext(ctx, taskAndCredential+byTask, r.PathValue("id"), caller.ID), &state, caller)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	value, err := json.Marshal(fn(&state))
	return showState(w, value, err)
}

// Appending a log never advances a workflow. A completion may need parent
// runs, failure workflows or other definitions. In that case fall back before
// calling apply, with the complete execution projection under FOR UPDATE.
func (s *Store) updateConductorTask(scope, id string, caller workerAuthorization, apply func(*State) error) error {
	if s.pg == nil {
		return s.update(apply)
	}
	handled, err := s.independentUpdate(scope, func(ctx context.Context, tx *sql.Tx, state *State) (bool, error) {
		filter := byTask
		if scope == "conductor_update" {
			filter = "bucket='runs' AND record_key=$1"
		}
		row := tx.QueryRowContext(ctx, taskAndCredential+filter+" FOR UPDATE", id, caller.ID)
		run, err := loadTaskRun(row, state, caller)
		if errors.Is(err, sql.ErrNoRows) {
			return true, problem(404, "tarefa não encontrada")
		}
		if err != nil {
			return true, err
		}
		if scope == "conductor_log" || final(run.Status) || (run.Parent == "" && independent(run.Definition)) {
			return true, nil
		}
		return false, nil
	}, apply)
	if handled || err != nil {
		return err
	}
	return s.updateExecution(apply)
}
