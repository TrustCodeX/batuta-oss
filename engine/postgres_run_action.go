package main

import (
	"context"
	"database/sql"
)

// Actions mutate live runs and may start a replacement. A completed source
// or replay result is read-only. Look it up under the revision lock without
// adding it to the write set or the active cache.
func (s *Store) updateRunAction(apply func(*State, runLookup) error) error {
	if s.pg == nil {
		return s.update(func(state *State) error { return apply(state, state.lookupRun) })
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.updatePostgresTransaction(revisionCaller(apply), storageTimeout, aggregateExecutionState, func(ctx context.Context, tx *sql.Tx, state *State) error {
		return apply(state, func(id string) (*Run, error) {
			if run := state.Runs[id]; run != nil {
				return run, nil
			}
			return scanPostgresRun(tx.QueryRowContext(ctx, selectRunByID, id))
		})
	})
}
