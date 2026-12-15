package main

import (
	"context"
	"fmt"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"os"
	"strings"
	"testing"
	"time"
)

func TestWakeRoutes(t *testing.T) {
	for _, raw := range []string{"", "unsafe.*", "stock@", "stock,stock", "q@x@y", "a.b", ">"} {
		if _, err := wakeRoutes(raw); err == nil {
			t.Fatal(raw)
		}
	}
	r, err := wakeRoutes("stock,stock@west")
	if err != nil || r[0].subject != "batuta.work.stock" || r[1].subject != "batuta.work.stock.west" {
		t.Fatal(r, err)
	}
}

func TestWorkerJetStream(t *testing.T) {
	target := os.Getenv("BATUTA_TEST_NATS_URL")
	if target == "" {
		t.Skip("BATUTA_TEST_NATS_URL not set")
	}
	db, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	nc, err := nats.Connect(target)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	name := "test" + newID()[:10]
	subject := "batuta.work." + name + ".west"
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: name, Subjects: []string{subject}, Storage: jetstream.MemoryStorage})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), name)
	consumer, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "worker", FilterSubject: subject, AckPolicy: jetstream.AckExplicitPolicy})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("BATUTA_WORKER_NATS_URL", target)
	t.Setenv("BATUTA_WORKER_NATS_QUEUES", name+"@west")
	t.Setenv("BATUTA_WORKER_NATS_STREAM", name)
	done, err := startWorkerNotifications(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { cancel(); <-done }()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	const insert = "INSERT INTO batuta_worker_queue VALUES ('private-id','run','ref',$1,'west','WORKER',now(),1)"
	if _, err = tx.Exec(insert, name); err != nil {
		t.Fatal(err)
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err = consumer.Next(jetstream.FetchMaxWait(350 * time.Millisecond)); err != nats.ErrTimeout {
		t.Fatalf("rollback: %v", err)
	}
	if _, err = db.Exec(insert, name); err != nil {
		t.Fatal(err)
	}
	msg, err := consumer.Next(jetstream.FetchMaxWait(3 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if string(msg.Data()) != "ready" || msg.Subject() != subject {
		t.Fatal("unexpected hint")
	}
	if err = msg.DoubleAck(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestNotifiedPollExcludesAgents(t *testing.T) {
	for _, backend := range []string{"file", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			s, err := openStore("")
			if backend == "postgres" {
				_, dsn := notificationDB(t)
				s, err = openPostgres(dsn, "")
			}
			if err != nil {
				t.Fatal(err)
			}
			defer s.close()
			h := (&api{s, testAdmin, testWorker}).router()
			token := parse[issuedWorkerCredential](t, call(t, h, "POST", "/api/worker-credentials", testAdmin, `{"name":"stock-review","grants":[{"queue":"stock"}],"expiresInDays":7}`, 201)).Token
			call(t, h, "PUT", "/api/workflows/mixed/1", testAdmin, `{"steps":[{"id":"review","type":"AGENT","queue":"stock","priority":9},{"id":"work","type":"WORKER","queue":"stock"}]}`, 201)
			call(t, h, "POST", "/api/workflows/mixed/1/start", testAdmin, `{}`, 201)
			const path = "/api/worker/poll/stock"
			const hint = `{"workerId":"test","notified":true}`
			call(t, h, "POST", path+"/batch", token, hint, 400)
			call(t, h, "POST", path, token, `{"workerId":"test","notified":true,"waitMs":1}`, 400)
			call(t, h, "POST", "/api/worker/poll/private", token, hint, 403)
			claim := parse[Claim](t, call(t, h, "POST", path, token, hint, 200))
			if claim.Task.Type != "WORKER" {
				t.Fatal("hint claimed agent")
			}
			call(t, h, "POST", path, token, hint, 204)
			agent := parse[Claim](t, call(t, h, "POST", path, token, `{"workerId":"test"}`, 200))
			if agent.Task.Type != "AGENT" {
				t.Fatal("missing agent")
			}
		})
	}
}

func TestNotificationCounters(t *testing.T) {
	s, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	stats := &notificationStats{}
	stats.published.Add(2)
	stats.repeated.Add(1)
	stats.errors.Add(1)
	s.notifications = map[string]*notificationStats{"stock@west": stats}
	s.metricsToken = "test-notification-metrics-token"
	h := (&api{s, testAdmin, testWorker}).router()
	call(t, h, "PUT", "/api/workflows/observe/1", testAdmin, `{"steps":[{"id":"work","type":"WORKER","queue":"stock","domain":"west"}]}`, 201)
	call(t, h, "POST", "/api/workflows/observe/1/start", testAdmin, `{}`, 201)
	for _, status := range []int{200, 204} {
		call(t, h, "POST", "/api/worker/poll/stock", testWorker, `{"workerId":"w","domain":"west","notified":true}`, status)
	}
	overview := parse[struct {
		JetStream map[string]uint64 `json:"jetstream"`
	}](t, call(t, h, "GET", "/api/queues/stock?domain=west", testAdmin, "", 200))
	metrics := string(call(t, h, "GET", "/metrics", s.metricsToken, "", 200))
	for name, value := range map[string]uint64{"published": 2, "claimed": 1, "empty": 1, "repeated": 1, "errors": 1} {
		if overview.JetStream[name] != value || !strings.Contains(metrics, fmt.Sprintf(`batuta_worker_notifications_total{event="%s",queue="stock@west"} %d`, name, value)) {
			t.Errorf("missing %s=%d, overview: %v", name, value, overview)
		}
	}
}
