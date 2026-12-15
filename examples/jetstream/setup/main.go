package main

import (
	"context"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"log"
	"os"
	"time"
)

// Run only against an isolated, disposable JetStream server.
func main() {
	url := os.Getenv("BATUTA_TEST_NATS_URL")
	if url == "" {
		log.Fatal("requires disposable JetStream")
	}
	nc, err := nats.Connect(url)
	if err != nil {
		log.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "BATUTA_WORK", Subjects: []string{"batuta.work.stock"}, MaxAge: time.Minute, Retention: jetstream.WorkQueuePolicy})
	if err != nil {
		log.Fatal(err)
	}
	_, err = s.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "stock", FilterSubject: "batuta.work.stock", AckPolicy: jetstream.AckExplicitPolicy})
	if err != nil {
		log.Fatal(err)
	}
}
