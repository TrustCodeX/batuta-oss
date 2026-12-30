package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type mockTransport func(*http.Request) (*http.Response, error)

func (t mockTransport) RoundTrip(r *http.Request) (*http.Response, error) { return t(r) }

func TestHTTPTaskRoutesOnlyToConfiguredOrigin(t *testing.T) {
	executor, err := newHTTPExecutor("https://internal.example")
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	executor.client.Transport = mockTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.URL.Host != "internal.example" || r.Header.Get("Idempotency-Key") != "run:send" {
			t.Fatal(r.URL, r.Header)
		}
		body, _ := io.ReadAll(r.Body)
		if string(body) != `{"shipment":"B42"}` {
			t.Fatal(string(body))
		}
		response := httptest.NewRecorder()
		response.Header().Set("Set-Cookie", "internal=token")
		response.WriteHeader(201)
		_, _ = response.WriteString(`{"id":"created"}`)
		return response.Result(), nil
	})
	claim := &Claim{RunID: "run", Task: &Task{Ref: "send", Input: Object{"http_request": Object{
		"uri": "https://internal.example/orders", "method": "POST", "body": Object{"shipment": "B42"},
	}}}}
	result, err := executor.execute(t.Context(), claim)
	if err != nil {
		t.Fatal(err)
	}
	response := result["response"].(Object)
	if response["body"].(Object)["id"] != "created" || response["headers"].(http.Header).Get("Set-Cookie") != "" {
		t.Fatal(result)
	}
	claim.Task.Input = Object{"uri": "https://unconfigured.example/private"}
	if _, err = executor.execute(t.Context(), claim); err == nil || calls != 1 {
		t.Fatalf("%d %v", calls, err)
	}
}

func TestWebhookDeduplicatesAndHidesCredential(t *testing.T) {
	s, _ := openStore("")
	router := (&api{s, testAdmin, testWorker}).router()
	call(t, router, "PUT", "/api/workflows/status/1", testAdmin, `{"steps":[{"id":"wait","type":"EVENT","event":"orders:received"}]}`, 201)
	call(t, router, "PUT", "/api/triggers/order", ""+testAdmin, `{"event":"orders:received","workflow":"status","version":1,"enabled":true,"when":{"path":"event.payload.source","equals":"fixture"}}`, 200)
	hook := parse[Object](t, call(t, router, "PUT", "/api/webhooks/order", testAdmin, `{"event":"orders:received","enabled":true}`, 200))
	token := hook["secret"].(string)
	read := string(call(t, router, "GET", "/api/webhooks", testAdmin, "", 200))
	if strings.Contains(read, token) || strings.Contains(read, "secretHash") {
		t.Fatal("webhook credential exposed")
	}
	fire := func(secret, body string, want int) string {
		request := httptest.NewRequest("POST", "/api/hooks/order", strings.NewReader(body))
		request.Header.Set("Authorization", "Bearer "+secret)
		request.Header.Set("Idempotency-Key", "id-from-caller")
		response := httptest.NewRecorder()
		router.ServeHTTP(response, request)
		if response.Code != want {
			t.Fatalf("%d %s", response.Code, response.Body)
		}
		return response.Body.String()
	}
	if first, again := fire(token, `{"source":"fixture"}`, 202), fire(token, `{"source":"fixture"}`, 200); first != again {
		t.Fatal(first, again)
	}
	fire(token, `{"source":"other"}`, 409)
	call(t, router, "POST", "/api/webhooks/order/rotate", testAdmin, "", 200)
	fire(token, `{"source":"fixture"}`, 401)
	items := parse[Object](t, call(t, router, "GET", "/api/runs", testAdmin, "", 200))
	if items["total"] != float64(1) {
		t.Fatal(items)
	}
}

func TestWebhookStartsWorkflowAndResumesCorrelatedEvent(t *testing.T) {
	s, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	router := (&api{s, testAdmin, testWorker}).router()
	call(t, router, "PUT", "/api/workflows/pedidos/1", testAdmin, `{
		"steps":[{"id":"aguardar_pagamento","type":"EVENT","event":"pagamento.confirmado"}],
		"output":{"status":"${aguardar_pagamento.output.status}"}
	}`, 201)
	call(t, router, "PUT", "/api/triggers/pedido", testAdmin,
		`{"event":"pedido.criado","workflow":"pedidos","version":1,"enabled":true}`, 200)
	createHook := func(name, event string) string {
		t.Helper()
		hook := parse[Object](t, call(t, router, "PUT", "/api/webhooks/"+name, testAdmin,
			`{"event":"`+event+`","enabled":true}`, 200))
		return hook["secret"].(string)
	}
	orders := createHook("pedidos", "pedido.criado")
	payments := createHook("pagamentos", "pagamento.confirmado")
	fire := func(name, token, correlation, payload string) {
		t.Helper()
		req := httptest.NewRequest("POST", "/api/hooks/"+name, strings.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("X-Correlation-ID", correlation)
		res := httptest.NewRecorder()
		router.ServeHTTP(res, req)
		if res.Code != 202 {
			t.Fatalf("%s: got %d, want 202: %s", name, res.Code, res.Body)
		}
	}
	fire("pagamentos", payments, "pedido-B42", `{"status":"antecipado"}`)
	fire("pedidos", orders, "pedido-B42", `{"pedido":"B42"}`)
	runs := parse[struct{ Items []Run }](t, call(t, router, "GET", "/api/runs", testAdmin, "", 200))
	if len(runs.Items) != 1 || runs.Items[0].Correlation != "pedido-B42" {
		t.Fatal(runs)
	}
	path := "/api/runs/" + runs.Items[0].ID
	waiting := func() {
		t.Helper()
		run := parse[Run](t, call(t, router, "GET", path, testAdmin, "", 200))
		if run.Input["pedido"] != "B42" || run.Tasks["aguardar_pagamento"][0].Status != "WAITING" {
			t.Fatal(run)
		}
	}
	waiting()
	sandbox := parse[Object](t, call(t, router, "PUT", "/api/webhooks/teste", testAdmin,
		`{"environment":"sandbox","event":"pagamento.confirmado","enabled":true}`, 200))
	call(t, router, "PUT", "/api/webhooks/teste", testAdmin,
		`{"environment":"production","event":"pagamento.confirmado","enabled":true}`, 409)
	fire("teste", sandbox["secret"].(string), "pedido-B42", `{"environment":"production","status":"outro-ambiente"}`)
	waiting()
	fire("pagamentos", payments, "pedido-B43", `{"status":"outra-execucao"}`)
	waiting()
	fire("pagamentos", payments, "pedido-B42", `{"status":"confirmado"}`)
	run := parse[Run](t, call(t, router, "GET", path, testAdmin, "", 200))
	if run.Status != "COMPLETED" || run.Output["status"] != "confirmado" {
		t.Fatal(run)
	}
}

func TestJetStreamBridge(t *testing.T) {
	for _, env := range []string{"", "dev"} {
		t.Run(integrationEnvironment(env), func(t *testing.T) { checkJetStreamBridge(t, env) })
	}
}

func checkJetStreamBridge(t *testing.T, env string) {
	target := os.Getenv("BATUTA_TEST_NATS_URL")
	if target == "" {
		t.Skip("BATUTA_TEST_NATS_URL not set")
	}
	connection, err := nats.Connect(target, nats.Timeout(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	js, err := jetstream.New(connection)
	if err != nil {
		t.Fatal(err)
	}
	streamName := "BATUTA_" + newID()[:10]
	in := "batuta.test." + streamName + ".in"
	out := "batuta.test." + streamName + ".out"
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: streamName, Subjects: []string{in, out}, Storage: jetstream.MemoryStorage})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), streamName)
	if _, err = stream.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "batuta", FilterSubject: in, AckPolicy: jetstream.AckExplicitPolicy}); err != nil {
		t.Fatal(err)
	}
	bridge, err := openEventBridge(natsConfig{URL: target, SubscribeStream: streamName, Durable: "batuta", PublishSubjects: out, PublishStream: streamName})
	if err != nil {
		t.Fatal(err)
	}
	defer bridge.close()
	bridge.environment = env
	profiles := environmentIntegrations{integrationEnvironment(env): {nats: bridge}}
	store, _ := openStore("")
	h := (&api{store, testAdmin, testWorker}).router()
	call(t, h, "PUT", "/api/workflows/nats/1", testAdmin,
		`{"environment":"`+env+`","steps":[{"id":"send","type":"NATS_PUBLISH","input":{"subject":"`+out+`","payload":{"ok":true}}}]}`, 201)
	call(t, h, "PUT", "/api/triggers/ingest", testAdmin, `{"event":"test.ingress","workflow":"nats","version":1,"enabled":true}`, 200)
	if err = bridge.subscribe(ctx, store); err != nil {
		t.Fatal(err)
	}
	publishDone := make(chan struct{})
	go func() { defer close(publishDone); runSystemWork(ctx, store, "NATS_PUBLISH", profiles.execute) }()
	defer func() { cancel(); <-publishDone }()
	for i := 0; i < 2; i++ {
		if _, err = js.Publish(ctx, in, []byte(`{"id":"once","environment":"sandbox","name":"test.ingress","payload":{"ok":true}}`)); err != nil {
			t.Fatal(err)
		}
	}
	until := time.NewTicker(60 * time.Millisecond)
	defer until.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatal("JetStream test did not settle", ctx.Err())
		case <-until.C:
			raw, err := store.read(func(s *State) any {
				status := ""
				for _, r := range s.Runs {
					status = r.Status
				}
				return Object{"count": len(s.Runs), "status": status}
			})
			if err != nil {
				t.Fatal(err)
			}
			var result Object
			if err = json.Unmarshal(raw, &result); err != nil {
				t.Fatal(err)
			}
			if result["count"].(float64) > 1 {
				t.Fatal("duplicate event started multiple runs", result)
			}
			if result["status"] == "FAILED" {
				t.Fatal("publishing to configured stream failed")
			}
			if result["status"] == "COMPLETED" {
				info, err := stream.Info(ctx)
				if err != nil || info.State.Msgs != 3 {
					t.Fatal(info, err)
				}
				return
			}
		}
	}
}

func TestPostgresWebhookSkipsFinishedHistory(t *testing.T) {
	db, dsn := notificationDB(t)
	s, err := openPostgres(dsn, "")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	router := (&api{s, testAdmin, testWorker}).router()
	call(t, router, "PUT", "/api/workflows/entry/1", testAdmin, `{"steps":[{"id":"save","type":"SET","input":{"ok":true}}]}`, 201)
	call(t, router, "PUT", "/api/triggers/entry", testAdmin, `{"event":"entry.created","workflow":"entry","version":1,"enabled":true}`, 200)
	hook := parse[Object](t, call(t, router, "PUT", "/api/webhooks/entry", testAdmin, `{"event":"entry.created","enabled":true}`, 200))
	// A sentinel that fails Run decoding if either authorization or delivery
	// reads unrelated completed history. This test owns an isolated schema.
	if _, err = db.Exec(`INSERT INTO batuta_record(bucket,record_key,payload) VALUES ('runs','old','{"id":"old","status":"COMPLETED","tasks":"sentinel"}')`); err != nil {
		t.Fatal(err)
	}
	for _, want := range []int{202, 200} {
		req := httptest.NewRequest("POST", "/api/hooks/entry", strings.NewReader(`{"value":42}`))
		req.Header.Set("Authorization", "Bearer "+hook["secret"].(string))
		req.Header.Set("Idempotency-Key", "event-1")
		res := httptest.NewRecorder()
		router.ServeHTTP(res, req)
		if res.Code != want {
			t.Fatalf("want %d, got %d: %s", want, res.Code, res.Body)
		}
	}
	var n int
	if err = db.QueryRow(`SELECT count(*) FROM batuta_record WHERE bucket='runs' AND record_key<>'old' AND payload->>'status'='COMPLETED'`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("completed runs: %d, err: %v", n, err)
	}
}
