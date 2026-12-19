package main

import (
	"context"
	"encoding/binary"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestKafkaRecordEnforcesInstallationScope(t *testing.T) {
	p := &kafkaPublisher{topics: map[string]bool{"orders": true}, brokers: map[string]bool{"broker.local:9092": true}}
	claim := &Claim{RunID: "run-1", Task: &Task{ID: "task-1", Ref: "send"}}
	input := Object{"topic": "orders", "value": Object{"paid": true}, "key": "42",
		"bootStrapServers": "broker.local:9092", "keySerializer": "org.apache.kafka.common.serialization.LongSerializer",
		"requestTimeoutMs": float64(1000), "headers": Object{"origin": "batuta"}}
	claim.Task.Input = Object{"kafka_request": input}
	record, timeout, err := p.kafkaRecord(claim)
	if err != nil || record.Topic != "orders" || string(record.Value) != `{"paid":true}` ||
		binary.BigEndian.Uint64(record.Key) != 42 || timeout != time.Second || len(record.Headers) != 2 ||
		string(record.Headers[0].Value) != "run-1:send" {
		t.Fatalf("unexpected record %+v timeout %s error %v", record, timeout, err)
	}
	for _, test := range []struct {
		key, expected string
		value         any
	}{
		{"topic", "não autorizado", "another"},
		{"bootStrapServers", "fora da configuração", "different.local:9092"},
		{"key", "fora do intervalo", "broken"},
		{"headers", "header Kafka", Object{"batuta-execution-step": "override"}},
		{"value", "excede", strings.Repeat("a", kafkaMessageLimit)},
		{"requestTimeoutMs", "deve ser um inteiro", float64(25001)},
	} {
		saved := input[test.key]
		input[test.key] = test.value
		_, _, err := p.kafkaRecord(claim)
		if err == nil || !strings.Contains(err.Error(), test.expected) {
			t.Errorf("field %s returned %v", test.key, err)
		}
		input[test.key] = saved
	}
	input["value"] = nil
	delete(input, "key")
	record, _, err = p.kafkaRecord(claim)
	if err != nil || record.Value != nil || string(record.Key) != "run-1:send" {
		t.Fatalf("invalid tombstone or default key: %+v %v", record, err)
	}
	if _, err := newKafkaPublisher(kafkaSettings{Brokers: []string{"localhost:9092"}, Topics: []string{"orders"},
		Username: "fixture", Password: "fixture"}); err == nil {
		t.Fatal("accepted SASL credentials without TLS")
	}
}

func kafkaTestSettings(t *testing.T) kafkaSettings {
	t.Helper()
	broker := os.Getenv("BATUTA_TEST_KAFKA_BROKER")
	if broker == "" {
		t.Skip("BATUTA_TEST_KAFKA_BROKER not set")
	}
	ca := os.Getenv("BATUTA_TEST_KAFKA_CA_FILE")
	return kafkaSettings{
		Brokers: []string{broker}, TLS: ca != "" || os.Getenv("BATUTA_TEST_KAFKA_TLS") == "true", CAFile: ca,
		SASL: os.Getenv("BATUTA_TEST_KAFKA_SASL"), Username: os.Getenv("BATUTA_TEST_KAFKA_USERNAME"),
		Password: os.Getenv("BATUTA_TEST_KAFKA_PASSWORD"),
	}
}

func TestKafkaWorkflowDelivery(t *testing.T) {
	for _, env := range []string{"", "sandbox"} {
		t.Run(integrationEnvironment(env), func(t *testing.T) { checkKafkaWorkflowDelivery(t, env) })
	}
}

func checkKafkaWorkflowDelivery(t *testing.T, env string) {
	settings := kafkaTestSettings(t)
	broker := settings.Brokers[0]
	topic := setting("BATUTA_TEST_KAFKA_TOPIC", "batuta.workflow.test")
	settings.Topics = []string{topic}
	publisher, err := newKafkaPublisher(settings)
	if err != nil {
		t.Fatal(err)
	}
	defer publisher.client.Close()
	options, err := kafkaConnectionOptions(settings)
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := kgo.NewClient(append(options, kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))...)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	store, err := openStore("")
	if err != nil {
		t.Fatal(err)
	}
	a := &api{store, testAdmin, testWorker}
	h := a.router()
	id := newID()
	definition := `{"name":"kafka-test","environment":"` + env + `","version":1,"tasks":[{"name":"emit","taskReferenceName":"emit","type":"KAFKA_PUBLISH",` +
		`"inputParameters":{"kafka_request":{"topic":"` + topic + `","bootStrapServers":"` + broker + `","key":"` + id + `",` +
		`"value":{"payment":"` + id + `","accepted":true},"headers":{"origin":"batuta"}}}}]}`
	call(t, h, "POST", "/api/meta/import", testAdmin, definition, 201)
	run := parse[Run](t, call(t, h, "POST", "/api/workflows/kafka-test/1/start", testAdmin, "{}", 201))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	done := make(chan struct{})
	profiles := environmentIntegrations{integrationEnvironment(env): {kafka: publisher}}
	go func() { defer close(done); runSystemWork(ctx, store, "KAFKA_PUBLISH", profiles.execute) }()
	defer func() { cancel(); <-done }()
	var message *kgo.Record
	for message == nil {
		fetches := consumer.PollFetches(ctx)
		if err := fetches.Err0(); err != nil {
			t.Fatal(err)
		}
		fetches.EachRecord(func(record *kgo.Record) {
			if string(record.Key) == id {
				message = record
			}
		})
	}
	headers := map[string]string{}
	for _, h := range message.Headers {
		headers[h.Key] = string(h.Value)
	}
	if headers["batuta-execution-step"] != run.ID+":emit" || headers["origin"] != "batuta" ||
		!strings.Contains(string(message.Value), `"accepted":true`) {
		t.Fatalf("Kafka record did not preserve workflow payload or identity")
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		state := parse[Run](t, call(t, h, "GET", "/api/runs/"+run.ID, testAdmin, "", 200))
		if final(state.Status) {
			if state.Status != "COMPLETED" || last(&state, "emit").Output["topic"] != topic {
				t.Fatalf("workflow did not observe broker acknowledgement: %+v", state)
			}
			return
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
	}
}
