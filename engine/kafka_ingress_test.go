package main

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestKafkaIngressRejectsInvalidEnvelope(t *testing.T) {
	store, err := openStore(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	ingress := &kafkaIngress{namespace: "fixture"}
	invalid := &kgo.Record{Topic: "orders", Partition: 2, Offset: 10, Value: []byte(`{"private":"do not record me"}`)}
	valid := &kgo.Record{Topic: "orders", Partition: 2, Offset: 11, Value: []byte(`{"correlationId":"order1","payload":{"amount":12}}`)}
	if err := ingress.persist(store, []*kgo.Record{invalid, valid, invalid, valid}); err != nil {
		t.Fatal(err)
	}
	reopened, err := openStore(store.path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = reopened.read(func(s *State) any {
		if len(s.Events) != 1 || len(s.EventExecutions) != 1 {
			t.Fatalf("want one durable event and one rejection, got %d and %d", len(s.Events), len(s.EventExecutions))
		}
		for _, event := range s.Events {
			if event.Name != "kafka:orders" || event.Correlation != "order1" {
				t.Fatalf("unexpected event: %+v", event)
			}
		}
		for _, rejection := range s.EventExecutions {
			if rejection.Status != "FAILED" || !strings.Contains(rejection.Message, "partição 2, offset 10") ||
				strings.Contains(rejection.Message, "do not record") {
				t.Fatalf("unexpected rejection: %+v", rejection)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestKafkaWorkflowIngress(t *testing.T) {
	settings := kafkaTestSettings(t)
	topic := setting("BATUTA_TEST_KAFKA_INGRESS_TOPIC", "batuta.ingress.test")
	store, err := openStore(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	a := &api{store, testAdmin, testWorker}
	h := a.router()
	call(t, h, "PUT", "/api/workflows/kafka-ingress/1", testAdmin,
		`{"name":"kafka-ingress","version":1,"steps":[{"id":"done","type":"SET","input":{"processed":true}}]}`, 201)
	call(t, h, "PUT", "/api/triggers/kafka-ingress", testAdmin,
		`{"name":"kafka-ingress","event":"kafka:`+topic+`","workflow":"kafka-ingress","version":1,"enabled":true}`, 200)
	options, err := kafkaConnectionOptions(settings)
	if err != nil {
		t.Fatal(err)
	}
	producer, err := kgo.NewClient(append(options, kgo.RequiredAcks(kgo.AllISRAcks()))...)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	fixture := newID()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	invalid := &kgo.Record{Topic: topic, Value: []byte("invalid-payload-" + fixture)}
	first := &kgo.Record{Topic: topic, Value: []byte(`{"correlationId":"` + fixture + `","payload":{"payment":"accepted"}}`)}
	if err := producer.ProduceSync(ctx, invalid, first).FirstErr(); err != nil {
		t.Fatal(err)
	}
	start := func(group string) func() {
		ingress, err := newKafkaIngress(settings, []string{topic}, group, "fixture")
		if err != nil {
			t.Fatal(err)
		}
		consumeCtx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); ingress.consume(consumeCtx, store) }()
		return func() { stop(); <-done }
	}
	rejectionID := "kafka-" + fingerprint([]any{"fixture", invalid.Topic, invalid.Partition, invalid.Offset}) + "-rejected"
	observe := func(second string) {
		t.Helper()
		ticker := time.NewTicker(40 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				t.Fatal("Kafka events did not reach the workflow:", ctx.Err())
			case <-ticker.C:
			}
			value, err := store.read(func(s *State) any {
				counts := map[string]int{}
				for _, run := range s.Runs {
					if run.Status == "COMPLETED" && run.Input["payment"] == "accepted" {
						counts[run.Correlation]++
					}
				}
				if _, ok := s.EventExecutions[rejectionID]; ok {
					counts["rejected"] = 1
				}
				return counts
			})
			if err != nil {
				t.Fatal(err)
			}
			var counts map[string]int
			if err := json.Unmarshal(value, &counts); err != nil {
				t.Fatal(err)
			}
			if counts[fixture] > 1 {
				t.Fatalf("replayed event started multiple workflows: %v", counts)
			}
			if counts[fixture] == 1 && counts["rejected"] == 1 && (second == "" || counts[second] == 1) {
				return
			}
		}
	}
	func() {
		stop := start("batuta-ingress-" + fixture)
		defer stop()
		observe("")
	}()
	second := fixture + "-after-replay"
	payload, err := json.Marshal(Object{"correlationId": second, "payload": Object{"payment": "accepted"}})
	if err != nil {
		t.Fatal(err)
	}
	if err = producer.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: payload}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	stop := start("batuta-replay-" + fixture)
	defer stop()
	observe(second)
}
