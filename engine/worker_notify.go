package main

import (
	"context"
	"database/sql"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

// The transactional outbox is the ready projection itself. A reservation
// throttles reminders but never consumes a task. Removing the projection
// (claim, cancellation, etc.) atomically removes its reminder.
const reminderDDL = `
CREATE TABLE IF NOT EXISTS batuta_worker_reminder (
 task_id text PRIMARY KEY REFERENCES batuta_worker_queue(task_id) ON DELETE CASCADE,
 retry_at timestamptz NOT NULL
);
ALTER TABLE batuta_worker_reminder ADD COLUMN IF NOT EXISTS repeated boolean NOT NULL DEFAULT false;
ALTER TABLE batuta_worker_reminder ADD COLUMN IF NOT EXISTS reservation text;`

type wakeRoute struct{ queue, domain, subject string }
type wakePublisher func(context.Context, string) error

// No database lock is held during broker I/O. If a replica crashes between
// reservation and publish, another replica can retry after the cooldown.
// A hint can race another claim. Recheck the first missed reservation
// promptly, then rate-limit reminders for queues without consumers.
func reserveBatch(ctx context.Context, db *sql.DB, route wakeRoute, stats *notificationStats, reservation string) (int, error) {
	var count, retries int
	err := db.QueryRowContext(ctx, `WITH reserved AS (
 INSERT INTO batuta_worker_reminder AS m (task_id,retry_at,reservation)
 SELECT q.task_id, now()+interval '25 milliseconds',$4
 FROM batuta_worker_queue q
 LEFT JOIN batuta_worker_reminder r ON r.task_id=q.task_id
 WHERE q.queue=$1 AND q.domain=$2 AND q.kind='WORKER' AND q.ready_at<=now()
 AND (r.retry_at IS NULL OR r.retry_at<=now())
 AND NOT EXISTS (SELECT 1 FROM batuta_record WHERE bucket='pausedQueues' AND record_key=$3)
 ORDER BY q.priority DESC,q.ready_at,q.task_id
 LIMIT 32 FOR UPDATE OF q SKIP LOCKED
 ON CONFLICT (task_id) DO UPDATE SET retry_at=now()+interval '15 seconds', repeated=true,reservation=excluded.reservation WHERE m.retry_at<=now() RETURNING repeated) SELECT count(*), count(*) FILTER (WHERE repeated) FROM reserved`,
		route.queue, route.domain, queueKey(route.queue, route.domain), reservation).Scan(&count, &retries)
	stats.repeated.Add(uint64(retries))
	return count, err
}

type notificationStats struct {
	published, repeated, errors, claimed, stale atomic.Uint64
}

func (n *notificationStats) snapshot() map[string]uint64 {
	return map[string]uint64{"published": n.published.Load(), "repeated": n.repeated.Load(), "errors": n.errors.Load(), "claimed": n.claimed.Load(), "empty": n.stale.Load()}
}

// A failed batch may include acknowledged hints. Releasing its remaining
// rows can cause stale hints, but a lease still requires an atomic claim.
// A later reservation on another replica must never be released here.
func releaseFailedBatch(ctx context.Context, db *sql.DB, reservation string) error {
	op, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	_, err := db.ExecContext(op, `DELETE FROM batuta_worker_reminder WHERE reservation=$1`, reservation)
	return err
}

func dispatchHints(ctx context.Context, s *Store, routes []wakeRoute, publish wakePublisher) {
	// A slow broker subject must not stall unrelated queues.
	var wg sync.WaitGroup
	for _, route := range routes {
		wg.Go(func() {
			key := queueKey(route.queue, route.domain)
			watch := s.watchQueue(key)
			defer s.releaseQueueWatch(key, watch)
			stats := s.notificationSnapshot()[key]
			for ctx.Err() == nil {
				// Subscribe before inspecting the projection so a concurrent commit
				// cannot get lost between the scan and the wait.
				changed := s.queueChange(watch)
				op, cancel := context.WithTimeout(ctx, 2*time.Second)
				reservation := newID()
				count, err := reserveBatch(op, s.pg.db, route, stats, reservation)
				if err == nil && count > 0 {
					parallel := 1
					if s.pg.startBatches {
						parallel = 4
					}
					err = publishHints(op, route.subject, count, parallel, stats, publish)
				}
				cancel()
				if ctx.Err() != nil {
					return
				}
				delay := time.Second // reconcile remote commits, retries and scheduled work
				if err != nil {
					if count > 0 {
						if releaseErr := releaseFailedBatch(ctx, s.pg.db, reservation); releaseErr != nil {
							log.Printf("could not release failed worker reminders for %s: %v", key, releaseErr)
						}
					}
					stats.errors.Add(1)
					log.Printf("worker notification failed for %s, retrying: %v", key, err)
					changed = nil
					delay = 2 * time.Second
				} else if count == 32 {
					continue
				}
				select {
				case <-ctx.Done():
					return
				case <-changed:
				case <-time.After(delay):
				}
			}
		})
	}
	wg.Wait()
}

// Ready messages carry no task identity or ordering. Pipeline a bounded
// number of acknowledgements and join all senders before releasing a failed
// reservation. A lease is still issued only by the PostgreSQL claim.
func publishHints(ctx context.Context, subject string, count, parallel int, stats *notificationStats, publish wakePublisher) error {
	send := func(ctx context.Context, n int) error {
		for range n {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := publish(ctx, subject); err != nil {
				return err
			}
			stats.published.Add(1)
		}
		return nil
	}
	if parallel <= 1 || count <= 1 {
		return send(ctx, count)
	}
	op, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var wg sync.WaitGroup
	for i := range min(count, parallel) {
		wg.Go(func() {
			if err := send(op, 1+(count-1-i)/parallel); err != nil {
				cancel(err)
			}
		})
	}
	wg.Wait()
	return context.Cause(op)
}
