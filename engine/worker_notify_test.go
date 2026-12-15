package main

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"testing"
)

func notificationDB(t *testing.T) (*sql.DB, string) {
	t.Helper()
	dsn := os.Getenv("BATUTA_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("BATUTA_TEST_DATABASE_URL not set")
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := "wake_" + newID()
	if _, err = admin.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Exec("DROP SCHEMA " + schema + " CASCADE"); admin.Close() })
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	s, err := openPostgres(u.String(), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.close() })
	return s.pg.db, u.String()
}

// Keep the first reservation live even if opening a second DB connection
// takes longer than the production cooldown. Check the actual deadline
// before freezing it. Tests explicitly advance retry_at to simulate expiry.
func freezeInitialReminder(t *testing.T, db *sql.DB) {
	t.Helper()
	if _, err := db.Exec(`CREATE FUNCTION freeze_reminder() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 IF NEW.retry_at IS DISTINCT FROM now()+interval '25 milliseconds' THEN
 RAISE EXCEPTION 'unexpected initial reminder deadline';
 END IF;
 NEW.retry_at := 'infinity';
 RETURN NEW;
 END $$;
 CREATE TRIGGER freeze_initial BEFORE INSERT ON batuta_worker_reminder
 FOR EACH ROW EXECUTE FUNCTION freeze_reminder()`); err != nil {
		t.Fatal(err)
	}
}

func TestWorkerReminders(t *testing.T) {
	db, _ := notificationDB(t)
	freezeInitialReminder(t, db)
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	stats := &notificationStats{}
	check := func(want int) {
		t.Helper()
		n, err := reserveBatch(context.Background(), db, wakeRoute{"stock", "west", "test"}, stats, newID())
		if err != nil || n != want {
			t.Fatalf("got %d, want %d: %v", n, want, err)
		}
	}
	exec(`INSERT INTO batuta_worker_queue VALUES
 ('a','r','ref','stock','west','WORKER',now(),1),
 ('b','r','ref','stock','east','WORKER',now(),1),
 ('c','r','ref','stock','west','AGENT',now(),1),
 ('d','r','ref','stock','west','WORKER',now()+interval '1 day',1)`)
	exec(`INSERT INTO batuta_record(bucket,record_key,payload) VALUES('pausedQueues','stock@west','{}')`)
	check(0)
	exec("DELETE FROM batuta_record WHERE bucket='pausedQueues'")
	check(1)
	check(0)
	exec("UPDATE batuta_worker_reminder SET retry_at=now()")
	check(1)
	exec("DELETE FROM batuta_worker_queue WHERE task_id='a'")
	check(0)
	if stats.repeated.Load() != 1 {
		t.Fatal("expected one reminder")
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM batuta_worker_reminder").Scan(&n); err != nil || n != 0 {
		t.Fatalf("orphan reminders: %d %v", n, err)
	}
}

func TestNotificationReplicaReservation(t *testing.T) {
	db, _ := notificationDB(t)
	freezeInitialReminder(t, db)
	if _, err := db.Exec("INSERT INTO batuta_worker_queue VALUES ('x','r','ref','stock','','WORKER',now(),1)"); err != nil {
		t.Fatal(err)
	}
	results := make(chan int, 2)
	for range 2 {
		go func() {
			n, err := reserveBatch(context.Background(), db, wakeRoute{queue: "stock"}, &notificationStats{}, newID())
			if err != nil {
				t.Error(err)
			}
			results <- n
		}()
	}
	if total := <-results + <-results; total != 1 {
		t.Fatalf("reserved %d hints", total)
	}
}

func TestNotificationDisabled(t *testing.T) {
	for _, name := range []string{"URL", "STREAM", "QUEUES", "CREDS"} {
		t.Setenv("BATUTA_WORKER_NATS_"+name, "")
	}
	done, err := startWorkerNotifications(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	default:
		t.Fatal("notification loop active without configuration")
	}
	t.Setenv("BATUTA_WORKER_NATS_QUEUES", "stock")
	if _, err := startWorkerNotifications(context.Background(), nil); err == nil {
		t.Fatal("expected configuration error")
	}
}

func TestFailedBatchCannotReleaseNewReservation(t *testing.T) {
	db, _ := notificationDB(t)
	ctx := context.Background()
	if _, err := db.Exec("INSERT INTO batuta_worker_queue VALUES ('a','r','ref','stock','','WORKER',now(),1)"); err != nil {
		t.Fatal(err)
	}
	reserve := func(key string, want int) {
		t.Helper()
		n, err := reserveBatch(ctx, db, wakeRoute{queue: "stock"}, &notificationStats{}, key)
		if err != nil || n != want {
			t.Fatalf("reservation %s: %d %v", key, n, err)
		}
	}
	reserve("old", 1)
	if _, err := db.Exec("UPDATE batuta_worker_reminder SET retry_at=now()"); err != nil {
		t.Fatal(err)
	}
	reserve("new", 1)
	if err := releaseFailedBatch(ctx, db, "old"); err != nil {
		t.Fatal(err)
	}
	reserve("third", 0)
	if err := releaseFailedBatch(ctx, db, "new"); err != nil {
		t.Fatal(err)
	}
	reserve("third", 1)
}
