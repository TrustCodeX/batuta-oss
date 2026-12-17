package main

import (
	"context"
	"encoding/json"
	"net/http"
	"time"
)

// Compare the exact credential checked by probe, including grants and digest.
// FOR SHARE orders this statement against revocation without taking a lock
// on the global revision. A throttled upsert is still an authorized poll.
const scopedPresence = `
WITH allowed AS (
 SELECT 1 FROM batuta_record
 WHERE bucket='workerCredentials' AND record_key=$4 AND payload=$5::jsonb
   AND (payload->>'expiresAt')::timestamptz > clock_timestamp()
   AND payload->>'revokedAt' IS NULL
 FOR SHARE
), saved AS (
 INSERT INTO batuta_record (bucket,record_key,payload)
 SELECT 'workers',$1,$2::jsonb FROM allowed
 ON CONFLICT (bucket,record_key) DO UPDATE SET payload=excluded.payload
 WHERE (batuta_record.payload->>'seenAt')::timestamptz <= $3
)
SELECT EXISTS(SELECT 1 FROM allowed)`

func (p queuePollRequest) renewPresence(ctx context.Context, pg *postgresStore, credential []byte) error {
	start := time.Now()
	defer func() { pg.revisionMetrics.presence.Observe(time.Since(start).Seconds()) }()
	key := queueKey(p.queue, p.domain) + "/" + p.worker
	now := start.UTC()
	worker, err := json.Marshal(Worker{ID: p.worker, Queue: p.queue, Domain: p.domain, Seen: now})
	if err != nil {
		return err
	}
	cutoff := now.Add(-10 * time.Second)
	if p.caller.ID != "" {
		var allowed bool
		if err := pg.db.QueryRowContext(ctx, scopedPresence, key, worker, cutoff, p.caller.ID, credential).Scan(&allowed); err != nil {
			return err
		}
		if !allowed {
			return problem(http.StatusUnauthorized, "credencial de worker expirada ou revogada")
		}
		return nil
	}
	_, err = pg.db.ExecContext(ctx, `
 INSERT INTO batuta_record (bucket,record_key,payload) VALUES ('workers',$1,$2::jsonb)
 ON CONFLICT (bucket,record_key) DO UPDATE SET payload=excluded.payload
 WHERE (batuta_record.payload->>'seenAt')::timestamptz <= $3`, key, worker, cutoff)
	return err
}

func (s *Store) readPresence(fn func(*State) any) (json.RawMessage, error) {
	return s.readProjection(presenceProjection, fn)
}

func (a *api) showPresence(w http.ResponseWriter, fn func(*State) any) error {
	value, err := a.store.readPresence(fn)
	return showState(w, value, err)
}
