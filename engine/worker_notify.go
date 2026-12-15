package main

import (
	"context"
	"database/sql"
	"log"
	"time"
)

// The transactional outbox is the ready projection itself. A reservation
// throttles reminders but never consumes a task. Removing the projection
// (claim, cancellation, etc.) atomically removes its reminder.
const reminderDDL = `
CREATE TABLE IF NOT EXISTS batuta_worker_reminder (
 task_id text PRIMARY KEY REFERENCES batuta_worker_queue(task_id) ON DELETE CASCADE,
 retry_at timestamptz NOT NULL
);`

type wakeRoute struct{ queue, domain, subject string }
type wakePublisher func(context.Context, string) error

// No database lock is held during broker I/O. If a replica crashes between
// reservation and publish, another replica can retry after the cooldown.
func reserveHints(ctx context.Context, db *sql.DB, route wakeRoute) (int, error) {
	result, err := db.ExecContext(ctx, `
 INSERT INTO batuta_worker_reminder AS m (task_id,retry_at)
 SELECT q.task_id, now()+interval '15 seconds'
 FROM batuta_worker_queue q
 LEFT JOIN batuta_worker_reminder r ON r.task_id=q.task_id
 WHERE q.queue=$1 AND q.domain=$2 AND q.kind='WORKER' AND q.ready_at<=now()
 AND (r.retry_at IS NULL OR r.retry_at<=now())
 AND NOT EXISTS (SELECT 1 FROM batuta_record WHERE bucket='pausedQueues' AND record_key=$3)
 ORDER BY q.priority DESC,q.ready_at,q.task_id
 LIMIT 32 FOR UPDATE OF q SKIP LOCKED
 ON CONFLICT (task_id) DO UPDATE SET retry_at=excluded.retry_at WHERE m.retry_at<=now()`,
		route.queue, route.domain, queueKey(route.queue, route.domain))
	if err != nil {
		return 0, err
	}
	n, err := result.RowsAffected()
	return int(n), err
}

func dispatchHints(ctx context.Context, db *sql.DB, routes []wakeRoute, publish wakePublisher) {
	delay := time.Duration(0)
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		delay = 100 * time.Millisecond
		for _, route := range routes {
			op, cancel := context.WithTimeout(ctx, 2*time.Second)
			count, err := reserveHints(op, db, route)
			for i := 0; i < count && err == nil; i++ {
				err = publish(op, route.subject)
			}
			cancel()
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("worker notification failed, retrying: %v", err)
				delay = 2 * time.Second
				break
			}
		}
	}
}
