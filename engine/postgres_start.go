package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

// The boolean distinguishes a removed run from a key never used.
type startLookup func(string) (*Run, bool, error)

func (s *State) lookupStart(key string) (*Run, bool, error) {
	id := s.Idempotency[key]
	return s.Runs[id], id != "", nil
}

// Resolve the key after version selection under the same revision lock as
// insertion. Keep historical runs outside the state diff and active cache.
func (s *Store) updateStart(apply func(*State, startLookup) error) error {
	if s.pg == nil {
		return s.update(func(state *State) error { return apply(state, state.lookupStart) })
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.updatePostgresTransaction(revisionCaller(apply), storageTimeout, aggregateExecutionState, func(ctx context.Context, tx *sql.Tx, state *State) error {
		return apply(state, func(key string) (*Run, bool, error) {
			var raw []byte
			err := tx.QueryRowContext(ctx, `SELECT r.payload FROM batuta_record i
 LEFT JOIN batuta_record r ON r.bucket='runs' AND r.record_key=i.payload#>>'{}'
 WHERE i.bucket='idempotency' AND i.record_key=$1`, key).Scan(&raw)
			if errors.Is(err, sql.ErrNoRows) {
				return nil, false, nil
			}
			if err != nil || raw == nil {
				return nil, true, err
			}
			var run Run
			if err = json.Unmarshal(raw, &run); err != nil {
				return nil, true, err
			}
			return &run, true, nil
		})
	})
}

func (s *Store) readValidation(ctx context.Context, fn func(*State)) error {
	if s.pg == nil {
		_, err := s.readActive(func(state *State) any { fn(state); return nil })
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, storageTimeout)
	defer cancel()
	var raw []byte
	err := s.pg.db.QueryRowContext(ctx, `SELECT jsonb_object_agg(bucket,records)
 FROM (SELECT bucket,jsonb_object_agg(record_key,payload) records FROM batuta_record
 WHERE bucket IN ('definitions','schemas','extensions','workerCredentials') GROUP BY bucket) b`).Scan(&raw)
	if err != nil {
		return err
	}
	state, err := decodeState(raw)
	if err != nil {
		return err
	}
	fn(&state)
	return nil
}
