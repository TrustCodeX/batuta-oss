package main

import (
	"context"
	"errors"
	"log"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

var wakeToken = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,96}$`)

func wakeRoutes(raw string) ([]wakeRoute, error) {
	var routes []wakeRoute
	seen := map[string]bool{}
	for _, entry := range strings.Split(raw, ",") {
		queue, domain, hasDomain := strings.Cut(strings.TrimSpace(entry), "@")
		if !validName.MatchString(queue) || hasDomain && !validName.MatchString(domain) || seen[queueKey(queue, domain)] || len(routes) >= 32 {
			return nil, errors.New("invalid or repeated worker queue (expected queue or queue@domain, max 32)")
		}
		seen[queueKey(queue, domain)] = true
		subject := "batuta.work." + queue
		if hasDomain {
			subject += "." + domain
		}
		routes = append(routes, wakeRoute{queue, domain, subject})
	}
	return routes, nil
}

func startWorkerNotifications(ctx context.Context, s *Store) (<-chan struct{}, error) {
	done := make(chan struct{})
	raw, target, stream, creds := os.Getenv("BATUTA_WORKER_NATS_QUEUES"), os.Getenv("BATUTA_WORKER_NATS_URL"), os.Getenv("BATUTA_WORKER_NATS_STREAM"), os.Getenv("BATUTA_WORKER_NATS_CREDS")
	if raw == "" && target == "" && stream == "" && creds == "" {
		close(done)
		return done, nil
	}
	if s == nil || s.pg == nil || target == "" || !wakeToken.MatchString(stream) {
		return nil, errors.New("worker notifications require PostgreSQL, BATUTA_WORKER_NATS_URL, BATUTA_WORKER_NATS_STREAM and BATUTA_WORKER_NATS_QUEUES")
	}
	routes, err := wakeRoutes(raw)
	if err != nil {
		return nil, err
	}
	opts := []nats.Option{nats.Name("batuta-worker-notices"), nats.RetryOnFailedConnect(true), nats.MaxReconnects(-1), nats.ReconnectBufSize(0)}
	if creds != "" {
		opts = append(opts, nats.UserCredentials(creds))
	}
	for _, endpoint := range strings.Split(target, ",") {
		u, err := url.Parse(strings.TrimSpace(endpoint))
		if err != nil || u.Hostname() == "" || (u.Scheme != "nats" && u.Scheme != "tls") {
			return nil, errors.New("invalid worker NATS URL")
		}
	}
	s.notifications = make(map[string]*notificationStats, len(routes))
	for _, route := range routes {
		s.notifications[queueKey(route.queue, route.domain)] = &notificationStats{}
	}
	go func() {
		defer close(done)
		var nc *nats.Conn
		for {
			conn, err := nats.Connect(target, opts...)
			if err == nil {
				nc = conn
				break
			}
			log.Print("worker NATS connection failed, retrying")
			select {
			case <-ctx.Done():
				return
			case <-time.After(3 * time.Second):
			}
		}
		defer nc.Close()
		js, err := jetstream.New(nc)
		if err != nil {
			log.Print("worker JetStream initialization failed")
			return
		}
		dispatchHints(ctx, s, routes, func(ctx context.Context, subject string) error {
			_, err := js.Publish(ctx, subject, []byte("ready"), jetstream.WithExpectStream(stream))
			return err
		})
	}()
	return done, nil
}
