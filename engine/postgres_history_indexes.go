package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"time"
)

// Persisted timestamps are RFC3339Nano with an explicit zone. Normalize only
// whole seconds through PostgreSQL so rounding cannot change the cutoff or the
// Conductor millisecond tie-break. Keep the common UTC path entirely textual.
// Version functions with their indexes: changing a function in-place would
// silently leave stale entries in existing installations.
const historyFunctions = `
CREATE OR REPLACE FUNCTION batuta_stamp_v1(at_text text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
 SELECT CASE WHEN right(at_text,1)='Z' THEN left(at_text,19)
 ELSE to_char(regexp_replace(at_text,'[.][0-9]+','')::timestamptz AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS') END
 || '.' || CASE WHEN substr(at_text,20,1)='.' THEN
 rpad(split_part(split_part(rtrim(substr(at_text,21),'Z'),'+',1),'-',1),9,'0')
 ELSE '000000000' END
$$;
CREATE OR REPLACE FUNCTION batuta_links_v1(j jsonb) RETURNS text[]
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
 SELECT ARRAY(SELECT id FROM jsonb_array_elements_text(
 jsonb_build_array(j->>'parentId',j->>'previousId') ||
 jsonb_path_query_array(j,'$.tasks.*[*].child') ||
 jsonb_path_query_array(j,'$.tasks.*[*].children[*]')) AS ref(id)
 WHERE id IS NOT NULL AND id<>'')
$$;
`

const expiryStamp = `batuta_stamp_v1(payload->>'updatedAt') COLLATE "C"`
const startOrder = `left(batuta_stamp_v1(payload->>'createdAt'),23) COLLATE "C"`
const compatibleStatus = `(CASE payload->>'status' WHEN 'CANCELED' THEN 'TERMINATED' ELSE payload->>'status' END) COLLATE "C"`

// Build outside the schema transaction so an upgrade can index large histories
// without blocking writers on the other replicas. A canceled concurrent build
// leaves an invalid index which IF NOT EXISTS alone would silently skip.
func ensureHistoryIndexes(db *sql.DB) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	// Use the same session for the lock and concurrent DDL. An idle guard
	// transaction on a second connection can itself pin an old snapshot.
	defer func() {
		unlock, cancel := context.WithTimeout(context.Background(), storageTimeout)
		defer cancel()
		if _, err := conn.ExecContext(unlock, "SELECT pg_advisory_unlock(712093220)"); err != nil {
			// Never put a potentially locked session back in the pool.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}()
	// A blocking advisory-lock query would retain its statement snapshot
	// while waiting. CREATE INDEX CONCURRENTLY on the other connection can
	// itself wait for that snapshot. Probe instead, with no open snapshot
	// between attempts under READ COMMITTED.
	for {
		var acquired bool
		if err = conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock(712093220)").Scan(&acquired); err != nil {
			return err
		}
		if acquired {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	for _, idx := range []struct{ name, definition string }{
		{"batuta_task_ids_v1", `USING gin ((` + taskIDs + `) jsonb_path_ops) WHERE bucket='runs'`},
		{"batuta_expiry_v1", `(` + expiryStamp + `,record_key) WHERE bucket='runs' AND payload->>'status' IN ` + terminalSQL},
		{"batuta_backlinks_v1", `USING gin(batuta_links_v1(payload)) WHERE bucket='runs' AND cardinality(batuta_links_v1(payload))>0`},
		{"batuta_start_v1", `(` + startOrder + ` DESC NULLS LAST, record_key COLLATE "C") WHERE bucket='runs'`},
		{"batuta_status_type_v1", `(` + compatibleStatus + `, (payload#>>'{definition,name}') COLLATE "C") WHERE bucket='runs'`},
	} {
		var valid bool
		err := conn.QueryRowContext(ctx, `SELECT indisvalid FROM pg_index WHERE indrelid='batuta_record'::regclass AND indexrelid=to_regclass($1)`, idx.name).Scan(&valid)
		if err == nil && valid {
			continue
		}
		if err != nil && err != sql.ErrNoRows {
			return err
		}
		if err == nil {
			if _, err = conn.ExecContext(ctx, "DROP INDEX CONCURRENTLY "+idx.name); err != nil {
				return err
			}
		}
		if _, err = conn.ExecContext(ctx, "CREATE INDEX CONCURRENTLY "+idx.name+" ON batuta_record "+idx.definition); err != nil {
			return err
		}
	}
	return nil
}
