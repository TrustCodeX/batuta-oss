// Example worker for a pre-provisioned durable pull consumer.
package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"

	batuta "github.com/TrustCodeX/batuta-oss/sdk/go"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}
func run(ctx context.Context) error {
	c, err := batuta.New(os.Getenv("BATUTA_URL"), os.Getenv("BATUTA_WORKER_TOKEN"), nil)
	if err != nil {
		return err
	}
	opts := []nats.Option{nats.MaxReconnects(-1), nats.CustomReconnectDelay(batuta.ReconnectDelay)}
	if creds := os.Getenv("NATS_CREDS"); creds != "" {
		opts = append(opts, nats.UserCredentials(creds))
	}
	nc, err := nats.Connect(os.Getenv("NATS_URL"), opts...)
	if err != nil {
		return err
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	consumer, err := js.Consumer(ctx, "BATUTA_WORK", "stock")
	if err != nil {
		return err
	}
	cfg := consumer.CachedInfo().Config
	if cfg.FilterSubject != "batuta.work.stock" || cfg.DeliverSubject != "" || cfg.AckPolicy != jetstream.AckExplicitPolicy {
		return errors.New("expected explicit-ack stock pull consumer")
	}
	wait := func(ctx context.Context) (func(bool) error, error) {
		for {
			msg, err := consumer.Next(jetstream.FetchContext(ctx))
			if errors.Is(err, nats.ErrTimeout) && ctx.Err() == nil {
				continue
			}
			if err != nil {
				return nil, err
			}
			return func(ack bool) error {
				if ack {
					return msg.Ack()
				}
				return msg.NakWithDelay(batuta.ReconnectDelay(1))
			}, nil
		}
	}
	return c.RunWorker(ctx, batuta.WorkerConfig{Queue: "stock", WorkerID: "stock-demo", WaitForWork: wait, OnError: func(err error) { log.Print(err) }}, func(ctx context.Context, claim batuta.Claim) (batuta.Object, error) {
		if err := c.Log(ctx, claim.Task, "Stock checked"); err != nil {
			return nil, err
		}
		return batuta.Object{"available": true}, nil
	})
}
