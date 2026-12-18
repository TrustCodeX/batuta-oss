// Command p9workers drives the isolated transport benchmark, not a production queue.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	batuta "github.com/TrustCodeX/batuta-oss/sdk/go"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func run(ctx context.Context, i int, httpClient *http.Client) error {
	name := fmt.Sprintf("p9-%d", i)
	client, err := batuta.New([]string{"http://a:8080", "http://b:8080"}[i%2], os.Getenv("P9_TOKEN"), httpClient)
	if err != nil {
		return err
	}
	nc, err := nats.Connect("nats://js1:4222,nats://js2:4222,nats://js3:4222",
		nats.Name(name), nats.MaxReconnects(-1), nats.CustomReconnectDelay(batuta.ReconnectDelay),
		nats.DisconnectErrHandler(func(_ *nats.Conn, _ error) { fmt.Println("offline", i) }),
		nats.ReconnectHandler(func(_ *nats.Conn) { fmt.Println("online", i) }))
	if err != nil {
		return err
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	consumer, err := js.Consumer(ctx, "WORK", "bench")
	if err != nil {
		return err
	}
	wait := func(ctx context.Context) (func(bool) error, error) {
		for ctx.Err() == nil {
			msg, err := consumer.Next(jetstream.FetchMaxWait(4 * time.Second))
			if errors.Is(err, nats.ErrTimeout) {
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
		return nil, ctx.Err()
	}
	return client.RunWorker(ctx, batuta.WorkerConfig{WorkerID: name, Queue: "bench", WaitForWork: wait, OnError: func(e error) {
		var remote *batuta.APIError
		if errors.As(e, &remote) {
			fmt.Println("error", remote.Status)
		} else {
			fmt.Printf("error %q\n", e.Error())
		}
	}}, func(ctx context.Context, c batuta.Claim) (batuta.Object, error) {
		fmt.Println("claim", c.Task.Input["id"], i)
		time.Sleep(5 * time.Millisecond)
		return batuta.Object{"ok": true}, nil
	})
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer cancel()
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = 96
	tr.MaxConnsPerHost = 96
	client := &http.Client{Transport: tr, Timeout: 15 * time.Second}
	var wg sync.WaitGroup
	for i := range 1000 {
		wg.Go(func() {
			if err := run(ctx, i, client); err != nil && ctx.Err() == nil {
				log.Fatal(err)
			}
		})
		if i%20 == 19 {
			time.Sleep(30 * time.Millisecond)
		}
	}
	wg.Wait()
}
