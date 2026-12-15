package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestTransportAccess(t *testing.T) {
	s, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	h := (&api{s, testAdmin, testWorker}).router()
	const path = "/api/queues/orders/transport"
	call(t, h, "GET", path, testWorker, "", 401)
	call(t, h, "PUT", path, testWorker, `{"mode":"http"}`, 401)
	call(t, h, "GET", path+"?domain=*", testAdmin, "", 400)
	call(t, h, "PUT", path, testAdmin, `{"mode":"http"}`, 409)
	if viewerCanRead("GET /api/queues/{queue}/transport") {
		t.Fatal("profile names must be admin-only")
	}
}

func TestHotQueueTransport(t *testing.T) {
	target := os.Getenv("BATUTA_TEST_NATS_URL")
	if target == "" {
		t.Skip("needs JetStream")
	}
	db, dsn := notificationDB(t)
	for _, name := range []string{"URL", "CREDS", "QUEUES", "STREAM"} {
		t.Setenv("BATUTA_WORKER_NATS_"+name, "")
	}
	path := t.TempDir() + "/profiles.json"
	t.Setenv("BATUTA_WORKER_NATS_PROFILES", path)
	nc, err := nats.Connect(target)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	name := "hot" + newID()[:10]
	subject := "batuta.work." + name + ".west"
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: name, Subjects: []string{subject}, Storage: jetstream.MemoryStorage})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), name)
	replica := func() http.Handler {
		s, err := openPostgres(dsn, "")
		if err != nil {
			t.Fatal(err)
		}
		done, err := startWorkerNotifications(ctx, s)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cancel(); <-done; s.close() })
		return (&api{s, testAdmin, testWorker}).router()
	}
	a, b := replica(), replica()
	if err := os.WriteFile(path, []byte(fmt.Sprintf(`{"warehouse":{"url":%q}}`, target)), 0600); err != nil {
		t.Fatal(err)
	}
	base := "/api/queues/" + name + "/transport"
	west := base + "?domain=west"
	type info struct {
		Current queueTransport `json:"current"`
		Applied bool           `json:"applied"`
	}
	read := func(h http.Handler, path string) info {
		raw := call(t, h, "GET", path, testAdmin, "", 200)
		if strings.Contains(string(raw), target) {
			t.Fatal("endpoint disclosed")
		}
		return parse[info](t, raw)
	}
	waitFor := func(mode string) {
		for range 80 {
			x, y := read(a, west), read(b, west)
			if x.Current.Mode == mode && y.Current == x.Current && x.Applied && y.Applied {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatal("both replicas did not apply", mode)
	}
	cfg := fmt.Sprintf(`{"mode":"jetstream","profile":"warehouse","stream":%q}`, name)
	call(t, a, "PUT", west, testAdmin, strings.Replace(cfg, name, "unknown", 1), 422)
	call(t, a, "POST", base+"/test?domain=west", testAdmin, cfg, 200)
	if read(b, west).Current.Mode != "http" {
		t.Fatal("test changed state")
	}
	call(t, a, "PUT", west, testAdmin, cfg, 200)
	waitFor("jetstream")
	if read(a, base).Current.Mode != "http" {
		t.Fatal("domain isolation")
	}
	call(t, b, "PUT", west, testAdmin, `{"mode":"http"}`, 409)
	call(t, b, "PUT", "/api/workflows/"+name+"/1", testAdmin, fmt.Sprintf(`{"steps":[{"id":"job","type":"WORKER","queue":%q,"domain":"west"}]}`, name), 201)
	start := "/api/workflows/" + name + "/1/start"
	call(t, b, "POST", start, testAdmin, `{}`, 201)
	for range 60 {
		if state, err := stream.Info(ctx); err == nil && state.State.Msgs > 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	state, err := stream.Info(ctx)
	if err != nil || state.State.Msgs == 0 {
		t.Fatal("no wakeup", err)
	}
	claim := parse[Claim](t, call(t, a, "POST", "/api/worker/poll/"+name, testWorker, `{"workerId":"one","domain":"west","notified":true}`, 200))
	save := func(mode string) {
		call(t, b, "PUT", west, testAdmin, fmt.Sprintf(`{"mode":%q,"revision":%q}`, mode, read(b, west).Current.Revision), 200)
	}
	save("http")
	waitFor("http")
	call(t, b, "POST", "/api/worker/tasks/"+claim.Task.ID+"/complete", testWorker, fmt.Sprintf(`{"lease":%q,"output":{}}`, claim.Task.Lease), 204)
	before, err := stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	call(t, a, "POST", start, testAdmin, `{}`, 201)
	time.Sleep(1200 * time.Millisecond)
	after, err := stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if before.State.LastSeq != after.State.LastSeq {
		t.Fatal("HTTP queue emitted notices")
	}
	call(t, b, "POST", "/api/worker/poll/"+name, testWorker, `{"workerId":"two","domain":"west"}`, 200)
	save("default")
	var n int
	if err := db.QueryRow("SELECT count(*) FROM batuta_record WHERE bucket='audit' AND payload->>'action' LIKE 'queue.transport.%'").Scan(&n); err != nil || n != 3 {
		t.Fatalf("audit %d %v", n, err)
	}
}

func TestEnvironmentTransportOverride(t *testing.T) {
	_, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	t.Setenv("BATUTA_WORKER_NATS_URL", "nats://127.0.0.1:1")
	t.Setenv("BATUTA_WORKER_NATS_STREAM", "WAREHOUSE")
	t.Setenv("BATUTA_WORKER_NATS_QUEUES", "stock@west,stock@east")
	t.Setenv("BATUTA_WORKER_NATS_CREDS", "")
	t.Setenv("BATUTA_WORKER_NATS_PROFILES", t.TempDir()+"/profiles.json")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done, err := startWorkerNotifications(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { cancel(); <-done }()
	h := (&api{s, testAdmin, testWorker}).router()
	const path = "/api/queues/stock/transport?domain=west"
	read := func() queueTransport {
		return parse[struct {
			Current queueTransport `json:"current"`
		}](t, call(t, h, "GET", path, testAdmin, "", 200)).Current
	}
	original := read()
	if original.Mode != "jetstream" || original.Stream != "WAREHOUSE" {
		t.Fatal(original)
	}
	call(t, h, "PUT", path, testAdmin, `{"mode":"http"}`, 200)
	cfg := read()
	if cfg.Mode != "http" || cfg.Revision == "" {
		t.Fatal(cfg)
	}
	list := parse[map[string]map[string]int](t, call(t, h, "GET", "/api/queues", testAdmin, "", 200))
	if list["stock@west"]["jetstream"] != 0 || list["stock@east"]["jetstream"] != 1 {
		t.Fatal(list)
	}
	call(t, h, "PUT", path, testAdmin, fmt.Sprintf(`{"mode":"default","revision":%q}`, cfg.Revision), 200)
	if read() != original {
		t.Fatal("environment default lost")
	}
}
