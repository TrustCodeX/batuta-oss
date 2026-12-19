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
ALTER TABLE batuta_record ADD COLUMN IF NOT EXISTS audit_batched boolean NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS batuta_run_history_order
ON batuta_record (run_created_at DESC, record_key) WHERE bucket='runs';
CREATE INDEX IF NOT EXISTS batuta_active_runs ON batuta_record (record_key)
WHERE bucket='runs' AND coalesce(payload->>'status','') NOT IN ` + terminalSQL + `;
CREATE INDEX IF NOT EXISTS batuta_finished_children ON batuta_record ((payload->>'parentId'))
WHERE bucket='runs' AND payload ? 'parentId' AND payload->>'status' IN ` + terminalSQL + `;
CREATE INDEX IF NOT EXISTS batuta_scheduler_data ON batuta_record (bucket)
WHERE bucket NOT IN ('runs','audit','idempotency');
CREATE INDEX IF NOT EXISTS batuta_audit_oldest ON batuta_record
((rtrim(payload->>'at','Z')) COLLATE "C", record_key COLLATE "C") WHERE bucket='audit';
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
        FROM (SELECT bucket, record_key, payload FROM batuta_record WHERE bucket <> 'audit'
          UNION ALL (SELECT bucket,record_key,payload FROM batuta_record WHERE bucket='audit'
          ORDER BY ` + newestAudit + ` LIMIT 5000)) visible GROUP BY bucket
    ) AS buckets
)`

// Only nonterminal runs and the finished children needed by their live
// parents participate in scheduling. Other records are fetched on demand.
const terminalSQL = `('COMPLETED','FAILED','CANCELED','TIMED_OUT','SKIPPED')`

const aggregateActiveState = activePrefix + activeSuffix
const aggregateExecutionState = activePrefix + " AND bucket NOT IN ('workers','scheduleExecutions')" + activeSuffix
const activePrefix = `(
    WITH active AS (
        SELECT 'runs'::text AS bucket,record_key,payload FROM batuta_active_run
    ), scheduling AS (
        SELECT * FROM active
        UNION ALL
        SELECT bucket, record_key, payload FROM batuta_record
        WHERE bucket='runs' AND payload ? 'parentId' AND payload->>'status' IN ` + terminalSQL + `
            AND payload->>'parentId' IN (SELECT record_key FROM active)
        UNION ALL
        SELECT bucket, record_key, payload FROM batuta_record WHERE bucket NOT IN ('runs','audit','idempotency')`
const activeSuffix = `
    )
    SELECT jsonb_object_agg(bucket, records)::text
    FROM (
        SELECT bucket, jsonb_object_agg(record_key, payload) AS records
        FROM scheduling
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
	state.Audit = nil
	state.Idempotency = map[string]string{}
	return state
}

type postgresStore struct {
	workerBatches    bool
	pollGroup        workerGroup[pollGroupKey, pollJob]
	startGroup       workerGroup[startGroupKey, startJob]
	startBatches     bool
	settleGroup      workerGroup[workerAuthorization, settleJob]
	revisionMetrics  *revisionMetrics
	db               *sql.DB
	pollSlots        chan struct{}
	independentSlots chan struct{}
	revision         int64
	epochs           runEpochs
	granular         bool
	batchedAudit     bool
	executionOnly    bool
}

func openPostgres(connection, importPath string) (*Store, error) {
	db, err := sql.Open("pgx", connection)
	if err != nil {
		return nil, fmt.Errorf("configuração PostgreSQL inválida")
	}
	db.SetMaxOpenConns(postgresPoolSize)
	// Keep burst capacity warm across probe, credential and claim queries.
	// Idle sessions still expire and the total connection budget stays fixed.
	db.SetMaxIdleConns(postgresPoolSize)
	db.SetConnMaxIdleTime(5 * time.Minute)
	pg := &postgresStore{
		revisionMetrics: newRevisionMetrics(),
		batchedAudit:    os.Getenv("BATUTA_BATCHED_AUDIT") == "true",
		db:              db, revision: -1,
		granular:         os.Getenv("BATUTA_GRANULAR_RUNS") == "true",
		pollSlots:        make(chan struct{}, postgresPoolSize/2),
		independentSlots: make(chan struct{}, postgresPoolSize/4),
	}
	pg.workerBatches = pg.granular && os.Getenv("BATUTA_WORKER_BATCHES") == "true"
	pg.startBatches = pg.granular && pg.batchedAudit && os.Getenv("BATUTA_START_BATCHES") == "true"
	if pg.startBatches {
		// Collect paced arrivals as well as bursts. Existing workers keep their
		// original collection window when the start optimization is disabled.
		pg.startGroup.delay = 12 * time.Millisecond
		pg.pollGroup.delay = 8 * time.Millisecond
		pg.settleGroup.delay = 8 * time.Millisecond
	}
	s := &Store{pg: pg, state: emptyState()}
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
	if _, err = tx.ExecContext(ctx, postgresDDL+historyFunctions); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, postgresWorkerQueueDDL+reminderDDL+activeDDL+runEpochDDL); err != nil {
		return err
	}
	if s.pg.batchedAudit {
		// One-way marker. After a switch back, legacy evictions must continue
		// considering batched rows until they age out.
		if _, err = tx.ExecContext(ctx, "UPDATE batuta_audit_size SET mixed=true WHERE id=1 AND NOT mixed"); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	if err = ensureHistoryIndexes(s.pg.db); err != nil {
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
	return s.updatePostgresTransaction("snapshot_import", 30*time.Second, aggregateState, func(ctx context.Context, tx *sql.Tx, current *State) error {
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
	return s.refreshProjection(activeProjection)
}

// A full active cache also satisfies an execution-only read. The converse
// requires reloading workers and schedule history, even at the same revision.
func (s *Store) refreshProjection(kind projectionKind) error {
	executionOnly := kind == executionProjection
	ctx, cancel := context.WithTimeout(context.Background(), storageTimeout)
	defer cancel()
	aggregate := aggregateActiveState
	if executionOnly {
		aggregate = aggregateExecutionState
	}
	cached := s.pg.revision
	if s.pg.executionOnly && !executionOnly {
		cached = -1
	}
	v, state, err := s.projectionSnapshot(ctx, s.pg.db, aggregate, cached, kind == presenceProjection)
	if err != nil {
		return err
	}
	if v.revision != s.pg.revision || v.epochs != s.pg.epochs {
		s.notifyWatchers()
		s.notifyQueues(s.state, state)
	}
	if v.revision != cached {
		s.pg.executionOnly = executionOnly
	}
	s.pg.revision, s.pg.epochs, s.state = v.revision, v.epochs, state
	return nil
}

// Starts and worker results need neither presence nor schedule history.
// Keep credentials and every live run in scope. Reads and fallback polls
// must reload the complete active snapshot even on a revision match.
func (s *Store) updateExecution(fn func(*State) error) error {
	if s.pg == nil {
		return s.updateActive(fn)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.updatePostgresTransaction(revisionCaller(fn), storageTimeout, aggregateExecutionState, func(_ context.Context, _ *sql.Tx, state *State) error { return fn(state) })
}

func (s *Store) updatePostgres(operation string, fn func(*State) error, activeOnly bool) error {
	aggregate := aggregateState
	if activeOnly {
		aggregate = aggregateActiveState
	}
	return s.updatePostgresTransaction(operation, storageTimeout, aggregate, func(_ context.Context, _ *sql.Tx, state *State) error { return fn(state) })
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

// Read the data and revision from one MVCC snapshot. Prepare an isolated
// copy before excluding dispatchers. Never retry a mutation callback: it may
// produce a response, write an export, or consume an external resource.
func (s *Store) preparePostgresChange(ctx context.Context, tx *sql.Tx, aggregate string, cached int64) (projectionVersion, []byte, State, error) {
	v, current, err := s.projectionSnapshot(ctx, tx, aggregate, cached, false)
	if err != nil {
		return v, nil, State{}, err
	}
	before, err := json.Marshal(current)
	if err != nil {
		return v, nil, State{}, err
	}
	next, err := decodeState(before)
	return v, before, next, err
}

func (s *Store) updatePostgresTransaction(caller string, timeout time.Duration, aggregate string, fn func(context.Context, *sql.Tx, *State) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	tx, err := s.pg.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	scope := "full"
	registryOnly := aggregate == aggregateDefinitionRegistry
	if aggregate == aggregateActiveState {
		scope = "active"
	} else if aggregate == aggregateExecutionState {
		scope = "execution"
	} else if registryOnly {
		scope = "definition_registry"
	}
	trace := s.pg.revisionMetrics.trace(tx, caller, scope)
	defer trace.finish()
	previous, previousRevision := s.state, s.pg.revision
	activeOnly := aggregate != aggregateState
	executionOnly := aggregate == aggregateExecutionState
	cachedRevision := previousRevision
	if registryOnly || !activeOnly || s.pg.executionOnly != executionOnly {
		cachedRevision = -1
	}
	observed, before, next, err := s.preparePostgresChange(ctx, tx, aggregate, cachedRevision)
	if err != nil {
		return err
	}
	revision, err := trace.lock(ctx, false)
	if err != nil {
		return err
	}
	// The statement acquiring the fence can have an older MVCC snapshot.
	var vector []byte
	if err = tx.QueryRowContext(ctx, "SELECT array_to_json("+epochVector+")::text").Scan(&vector); err != nil {
		return err
	}
	epochs, err := parseEpochs(vector)
	if err != nil {
		return err
	}
	if observed.revision != revision || observed.epochs != epochs {
		// A peer committed during preparation. Reload under the fence once to
		// guarantee progress even if the revision is changing continuously.
		reload := time.Now()
		_, before, next, err = s.preparePostgresChange(ctx, tx, aggregate, -1)
		trace.reload = time.Since(reload)
		if err != nil {
			return err
		}
	}
	// Hidden overflow must not resurface if a full writer removes a visible entry.
	if !activeOnly {
		if _, err = tx.ExecContext(ctx, trimAudit, maxAuditEntries); err != nil {
			return err
		}
	}
	apply := time.Now()
	err = fn(ctx, tx, &next)
	trace.apply = time.Since(apply)
	if err != nil {
		return err
	}
	after, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if !bytes.Equal(before, after) {
		// Active snapshots omit historical audit entries. Only new entries are
		// present in next.Audit. Evict under the same revision lock as the
		// append, before inserting, so even a late event is retained.
		if activeOnly && len(next.Audit) > 0 {
			if _, err = tx.ExecContext(ctx, trimAudit, maxAuditEntries-len(next.Audit)); err != nil {
				return err
			}
		}
		persist := writeRecords
		if registryOnly {
			persist = writeRegistryDelta
		}
		if err = persist(ctx, tx, before, after); err != nil {
			return err
		}
		trace.publishing()
		revision++
		if _, err = tx.ExecContext(ctx, `UPDATE batuta_revision SET revision=$1 WHERE id=1`, revision); err != nil {
			return err
		}
	}
	if err = trace.commit(); err != nil {
		// A connection failure during commit can leave the outcome unknown.
		s.pg.revision = -1
		return err
	}
	if registryOnly {
		// Never install a partial registry snapshot as the scheduler cache.
		// Existing readers reload on the next revision check.
		if revision != previousRevision {
			s.notifyWatchers()
		}
		return nil
	}
	cached := activeState(next)
	if revision != previousRevision || epochs != s.pg.epochs {
		s.notifyWatchers()
		s.notifyQueues(previous, cached)
	}
	s.state, s.pg.revision, s.pg.executionOnly, s.pg.epochs = cached, revision, executionOnly, epochs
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

// Batuta writes UTC RFC3339Nano. Strip the Z so whole seconds sort before
// fractional seconds, preserving sub-microsecond ties by ID.
const newestAudit = `rtrim(payload->>'at','Z') COLLATE "C" DESC, record_key COLLATE "C" DESC`
const auditExcess = `
DELETE FROM batuta_record WHERE bucket='audit' AND record_key IN (
 SELECT record_key FROM batuta_record WHERE bucket='audit'
 ORDER BY ` + newestAudit + ` OFFSET $1`
const trimAudit = auditExcess + `)`

// Multiple replicas may sweep. Serialize only sweepers and legacy evictions.
// The epoch fence protects full-state mutations. Independent inserts proceed.
func (s *Store) compactAudit(ctx context.Context) error {
	tx, err := s.pg.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "LOCK TABLE batuta_run_epoch IN ROW EXCLUSIVE MODE"); err != nil {
		return err
	}
	var acquired bool
	if err = tx.QueryRowContext(ctx, "SELECT pg_try_advisory_xact_lock(712093220)").Scan(&acquired); err != nil || !acquired {
		return err
	}
	if _, err = tx.ExecContext(ctx, auditExcess+" LIMIT 2048)", maxAuditEntries); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) readAudit(fn func(*State) any) (json.RawMessage, error) {
	if s.pg == nil {
		return s.readActive(fn)
	}
	ctx, cancel := context.WithTimeout(context.Background(), storageTimeout)
	defer cancel()
	var raw []byte
	err := s.pg.db.QueryRowContext(ctx, `SELECT coalesce(jsonb_object_agg(record_key,payload),'{}'::jsonb) FROM (SELECT record_key,payload FROM batuta_record WHERE bucket='audit' ORDER BY `+newestAudit+` LIMIT $1) visible`, maxAuditEntries).Scan(&raw)
	if err != nil {
		return nil, err
	}
	var state State
	if err := json.Unmarshal(raw, &state.Audit); err != nil {
		return nil, err
	}
	return json.Marshal(fn(&state))
}
