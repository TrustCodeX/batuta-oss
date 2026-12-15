package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

const storageTimeout = 5 * time.Second
const postgresPoolSize = 8

// Records are stored by bucket and key. The revision row serializes scheduler
// decisions across replicas so a worker claim and its state change are atomic.
const postgresDDL = `
CREATE TABLE IF NOT EXISTS batuta_revision (
    id smallint PRIMARY KEY CHECK (id = 1),
    revision bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS batuta_record (
    bucket text NOT NULL,
    record_key text NOT NULL,
    payload jsonb NOT NULL,
    PRIMARY KEY (bucket, record_key)
);
ALTER TABLE batuta_record ADD COLUMN IF NOT EXISTS run_created_at timestamptz;
UPDATE batuta_record
SET run_created_at = (payload->>'createdAt')::timestamptz
WHERE bucket='runs' AND run_created_at IS NULL;
CREATE INDEX IF NOT EXISTS batuta_run_history_order
ON batuta_record (run_created_at DESC, record_key) WHERE bucket='runs';
CREATE TABLE IF NOT EXISTS batuta_payload (
    id text PRIMARY KEY,
    body bytea NOT NULL
);
INSERT INTO batuta_revision (id, revision) VALUES (1, 0) ON CONFLICT DO NOTHING;
`

const aggregateState = `(
    SELECT jsonb_object_agg(bucket, records)::text
    FROM (
        SELECT bucket, jsonb_object_agg(record_key, payload) AS records
        FROM batuta_record GROUP BY bucket
    ) AS buckets
)`

// Only nonterminal runs and the finished children needed by their live
// parents participate in scheduling. Other records are fetched on demand.
const terminalSQL = `('COMPLETED','FAILED','CANCELED','TIMED_OUT','SKIPPED')`

const aggregateActiveState = `(
    WITH active AS (
        SELECT record_key FROM batuta_record WHERE bucket='runs'
        AND coalesce(payload->>'status','') NOT IN ` + terminalSQL + `
    )
    SELECT jsonb_object_agg(bucket, records)::text
    FROM (
        SELECT bucket, jsonb_object_agg(record_key, payload) AS records
        FROM batuta_record
        WHERE bucket <> 'runs' OR record_key IN (SELECT record_key FROM active)
            OR payload->>'parentId' IN (SELECT record_key FROM active)
        GROUP BY bucket
    ) AS buckets
)`

func activeState(state State) State {
	active := map[string]*Run{}
	for id, run := range state.Runs {
		if !final(run.Status) {
			active[id] = run
		}
	}
	for id, run := range state.Runs {
		if parent := state.Runs[run.Parent]; parent != nil && !final(parent.Status) {
			active[id] = run
		}
	}
	state.Runs = active
	return state
}

type postgresStore struct {
	db        *sql.DB
	pollSlots chan struct{}
	revision  int64
}

func openPostgres(connection, importPath string) (*Store, error) {
	db, err := sql.Open("pgx", connection)
	if err != nil {
		return nil, fmt.Errorf("configuração PostgreSQL inválida")
	}
	db.SetMaxOpenConns(postgresPoolSize)
	db.SetMaxIdleConns(4)
	db.SetConnMaxIdleTime(5 * time.Minute)
	s := &Store{pg: &postgresStore{db: db, pollSlots: make(chan struct{}, postgresPoolSize/2), revision: -1}, state: emptyState()}
	if err = s.initializePostgres(importPath); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) initializePostgres(importPath string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	tx, err := s.pg.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(712093219)`); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, postgresDDL); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, postgresWorkerQueueDDL+reminderDDL); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	if importPath == "" {
		return s.refreshPostgres()
	}
	// The optional one-time migration never overwrites a database that has already
	// accepted any stored record.
	bytes, err := os.ReadFile(importPath)
	if err != nil {
		return err
	}
	imported, err := decodeState(bytes)
	if err != nil {
		return err
	}
	return s.updatePostgresTransaction(30*time.Second, false, func(ctx context.Context, tx *sql.Tx, current *State) error {
		var revision int64
		if err := tx.QueryRowContext(ctx, `SELECT revision FROM batuta_revision WHERE id=1`).Scan(&revision); err != nil {
			return err
		}
		if revision != 0 {
			return errors.New("a importação exige um banco Batuta vazio; remova BATUTA_IMPORT_SNAPSHOT depois da migração")
		}
		if err := importPayloads(ctx, tx, importPath); err != nil {
			return err
		}
		*current = imported
		return nil
	})
}

func (s *Store) ready() error {
	if s.pg == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return s.pg.db.PingContext(ctx)
}

func (s *Store) close() error {
	if s.pg == nil {
		return nil
	}
	return s.pg.db.Close()
}

func (s *Store) refreshPostgres() error {
	ctx, cancel := context.WithTimeout(context.Background(), storageTimeout)
	defer cancel()
	var revision int64
	var raw sql.NullString
	query := `SELECT revision, CASE WHEN revision = $1 THEN NULL ELSE ` + aggregateActiveState + ` END FROM batuta_revision WHERE id=1`
	if err := s.pg.db.QueryRowContext(ctx, query, s.pg.revision).Scan(&revision, &raw); err != nil {
		return err
	}
	if revision == s.pg.revision {
		return nil
	}
	state, err := decodeState([]byte(raw.String))
	if err != nil {
		return err
	}
	previous := s.state
	s.pg.revision, s.state = revision, state
	s.notifyWatchers()
	s.notifyQueues(previous, state)
	return nil
}

func (s *Store) updatePostgres(fn func(*State) error, activeOnly bool) error {
	return s.updatePostgresTransaction(storageTimeout, activeOnly, func(_ context.Context, _ *sql.Tx, state *State) error { return fn(state) })
}

func (s *Store) postgresSnapshot() (State, error) {
	ctx, cancel := context.WithTimeout(context.Background(), storageTimeout)
	defer cancel()
	var raw sql.NullString
	if err := s.pg.db.QueryRowContext(ctx, `SELECT `+aggregateState).Scan(&raw); err != nil {
		return State{}, err
	}
	return decodeState([]byte(raw.String))
}

func (s *Store) updatePostgresTransaction(timeout time.Duration, activeOnly bool, fn func(context.Context, *sql.Tx, *State) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	tx, err := s.pg.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var revision int64
	if err = tx.QueryRowContext(ctx, `SELECT revision FROM batuta_revision WHERE id=1 FOR UPDATE`).Scan(&revision); err != nil {
		return err
	}
	previous, previousRevision := s.state, s.pg.revision
	current := previous
	if !activeOnly || revision != previousRevision {
		aggregate := aggregateState
		if activeOnly {
			aggregate = aggregateActiveState
		}
		var raw sql.NullString
		if err = tx.QueryRowContext(ctx, `SELECT `+aggregate).Scan(&raw); err != nil {
			return err
		}
		current, err = decodeState([]byte(raw.String))
		if err != nil {
			return err
		}
	}
	before, after, next, err := stateChange(current, func(state *State) error { return fn(ctx, tx, state) })
	if err != nil {
		return err
	}
	if !bytes.Equal(before, after) {
		if err = writeRecords(ctx, tx, before, after); err != nil {
			return err
		}
		revision++
		if _, err = tx.ExecContext(ctx, `UPDATE batuta_revision SET revision=$1 WHERE id=1`, revision); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		// A connection failure during commit can leave the outcome unknown.
		s.pg.revision = -1
		return err
	}
	cached := activeState(next)
	if revision != previousRevision {
		s.notifyWatchers()
		s.notifyQueues(previous, cached)
	}
	s.state, s.pg.revision = cached, revision
	return nil
}

type recordsByBucket = map[string]map[string]json.RawMessage

func writeRecords(ctx context.Context, tx *sql.Tx, before, after []byte) error {
	var previous, next recordsByBucket
	if err := json.Unmarshal(before, &previous); err != nil {
		return err
	}
	if err := json.Unmarshal(after, &next); err != nil {
		return err
	}
	for bucket, records := range next {
		for key, payload := range records {
			if bytes.Equal(previous[bucket][key], payload) {
				continue
			}
			_, err := tx.ExecContext(ctx, `
    INSERT INTO batuta_record (bucket, record_key, payload, run_created_at)
    VALUES ($1,$2,$3::jsonb, CASE WHEN $1='runs' THEN ($3::jsonb->>'createdAt')::timestamptz END)
    ON CONFLICT (bucket,record_key) DO UPDATE
    SET payload=EXCLUDED.payload, run_created_at=EXCLUDED.run_created_at
   `, bucket, key, string(payload))
			if err != nil {
				return err
			}
		}
	}
	for bucket, records := range previous {
		for key := range records {
			if _, ok := next[bucket][key]; ok {
				continue
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM batuta_record WHERE bucket=$1 AND record_key=$2`, bucket, key); err != nil {
				return err
			}
		}
	}
	return nil
}
