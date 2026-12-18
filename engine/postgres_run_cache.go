package main

import (
	"context"
	"crypto/md5"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

// Bounded transactional generations, including deletions. A sequence high
// water mark would lose changes committed out of allocation order.
const runEpochDDL = `
CREATE TABLE IF NOT EXISTS batuta_run_epoch (
 shard integer PRIMARY KEY CHECK(shard BETWEEN 0 AND 63),
 epoch bigint NOT NULL DEFAULT 0
);
INSERT INTO batuta_run_epoch(shard) SELECT generate_series(0,63)
 ON CONFLICT DO NOTHING;
CREATE INDEX IF NOT EXISTS batuta_active_shard
 ON batuta_active_run ((get_byte(decode(md5(record_key),'hex'),0) % 64));
`

type runEpochs [64]int64

// MD5 is only a stable partition function shared with PostgreSQL.
func runShard(id string) int { return int(md5.Sum([]byte(id))[0] % 64) }

const epochVector = `ARRAY(SELECT epoch FROM batuta_run_epoch ORDER BY shard)`

func (r *revisionTrace) lockRuns(ctx context.Context, granular bool) error {
	if !granular {
		_, err := r.lock(ctx, true)
		return err
	}
	// ROW EXCLUSIVE is compatible with other workers. Snapshot writers
	// acquire SHARE before validation. Take the lock before any run row.
	r.mode = "run_shard"
	r.requested = time.Now()
	if _, err := r.tx.ExecContext(ctx, "LOCK TABLE batuta_run_epoch IN ROW EXCLUSIVE MODE"); err != nil {
		return err
	}
	r.acquired = time.Now()
	return nil
}

func publishRuns(ctx context.Context, tx *sql.Tx, ids []string) error {
	var seen [64]bool
	for _, id := range ids {
		seen[runShard(id)] = true
	}
	shards := make([]int32, 0, len(ids))
	for i, yes := range seen {
		if yes {
			shards = append(shards, int32(i))
		}
	}
	if len(shards) == 0 {
		return errors.New("missing run invalidation")
	}
	// Batch claims can overlap in multiple shards. Always lock in shard order.
	result, err := tx.ExecContext(ctx, `WITH locked AS MATERIALIZED (
 SELECT shard FROM batuta_run_epoch WHERE shard=ANY($1::int[]) ORDER BY shard FOR UPDATE
 ) UPDATE batuta_run_epoch e SET epoch=e.epoch+1 FROM locked l WHERE e.shard=l.shard`, shards)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != int64(len(shards)) {
		return errors.New("missing run epoch")
	}
	return err
}

type projectionReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type projectionVersion struct {
	revision int64
	epochs   runEpochs
}

func parseEpochs(raw []byte) (runEpochs, error) {
	var list []int64
	if err := json.Unmarshal(raw, &list); err != nil {
		return runEpochs{}, err
	}
	if len(list) != 64 {
		return runEpochs{}, errors.New("invalid run epochs")
	}
	return runEpochs(list), nil
}

// Data, revision and generations must come from one statement snapshot.
// Only run mutations can advance generations without a global change.
// A partial refresh never modifies the old map used by queue watchers.
func (s *Store) projectionSnapshot(ctx context.Context, db projectionReader, aggregate string, cached int64, presence bool) (projectionVersion, State, error) {
	workers := "NULL::text"
	if presence {
		workers = `CASE WHEN revision=$1 THEN (SELECT coalesce(jsonb_object_agg(record_key,payload),'{}'::jsonb)::text FROM batuta_record WHERE bucket='workers') END`
	}
	query := `WITH v AS MATERIALIZED (SELECT revision,` + epochVector + ` AS epochs FROM batuta_revision WHERE id=1)
 SELECT revision,array_to_json(epochs)::text,CASE WHEN revision<>$1 THEN ` + aggregate + `
 WHEN epochs<>$2::bigint[] THEN (
 SELECT coalesce(jsonb_object_agg(record_key,payload),'{}'::jsonb)::text FROM batuta_active_run
 WHERE get_byte(decode(md5(record_key),'hex'),0) % 64 IN
 (SELECT i-1 FROM generate_series(1,64) i WHERE epochs[i]<>($2::bigint[])[i])
 ) END,` + workers + ` FROM v`
	var v projectionVersion
	var raw, epochs, people []byte
	if err := db.QueryRowContext(ctx, query, cached, s.pg.epochs[:]).Scan(&v.revision, &epochs, &raw, &people); err != nil {
		return v, State{}, err
	}
	var err error
	if v.epochs, err = parseEpochs(epochs); err != nil {
		return v, State{}, err
	}
	if v.revision != cached {
		state, err := decodeState(raw)
		return v, state, err
	}
	state := s.state
	if v.epochs != s.pg.epochs {
		var runs map[string]*Run
		if err = json.Unmarshal(raw, &runs); err != nil {
			return v, State{}, err
		}
		for id, r := range state.Runs {
			shard := runShard(id)
			// Finished children are part of the scheduler snapshot, not active_run.
			if final(r.Status) || v.epochs[shard] == s.pg.epochs[shard] {
				runs[id] = r
			}
		}
		state.Runs = runs
		state = activeState(state)
	}
	if presence {
		state.Workers = nil
		if err = json.Unmarshal(people, &state.Workers); err != nil {
			return v, State{}, err
		}
	}
	return v, state, nil
}
