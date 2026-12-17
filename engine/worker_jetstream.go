package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"maps"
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
		routes = append(routes, transportRoute(queueKey(queue, domain)))
	}
	return routes, nil
}

// Only the installation supplies broker addresses and credential paths.
// A mounted profile file lets operators add connections without restarting.
type workerBroker struct {
	URL   string `json:"url"`
	Creds string `json:"creds,omitempty"`
}

func workerBrokers() (map[string]workerBroker, error) {
	profiles := map[string]workerBroker{}
	path := setting("BATUTA_WORKER_NATS_PROFILES", "/run/secrets/batuta-worker-nats.json")
	raw, err := os.ReadFile(path)
	if err == nil {
		if json.Unmarshal(raw, &profiles) != nil || profiles == nil {
			return nil, errors.New("invalid worker NATS profiles")
		}
	} else if !os.IsNotExist(err) {
		return nil, errors.New("cannot read worker NATS profiles")
	}
	if target := os.Getenv("BATUTA_WORKER_NATS_URL"); target != "" {
		profiles["default"] = workerBroker{target, os.Getenv("BATUTA_WORKER_NATS_CREDS")}
	}
	for name, b := range profiles {
		if !validName.MatchString(name) {
			return nil, errors.New("invalid worker NATS profile name")
		}
		for _, endpoint := range strings.Split(b.URL, ",") {
			u, err := url.Parse(strings.TrimSpace(endpoint))
			if err != nil || u.Hostname() == "" || (u.Scheme != "nats" && u.Scheme != "tls") {
				return nil, errors.New("invalid worker NATS URL")
			}
		}
	}
	return profiles, nil
}

func (b workerBroker) connect(retry bool) (*nats.Conn, error) {
	opts := []nats.Option{nats.Name("batuta-worker-notices"), nats.Timeout(2 * time.Second), nats.ReconnectBufSize(0)}
	if retry {
		opts = append(opts, nats.RetryOnFailedConnect(true), nats.MaxReconnects(-1))
	} else {
		opts = append(opts, nats.NoReconnect())
	}
	if b.Creds != "" {
		opts = append(opts, nats.UserCredentials(b.Creds))
	}
	return nats.Connect(b.URL, opts...)
}

func (s *Store) notificationSnapshot() map[string]*notificationStats {
	s.notificationMu.RLock()
	defer s.notificationMu.RUnlock()
	return s.notifications // immutable map, atomic counters
}

func startWorkerNotifications(ctx context.Context, s *Store) (<-chan struct{}, error) {
	done := make(chan struct{})
	raw, stream := os.Getenv("BATUTA_WORKER_NATS_QUEUES"), os.Getenv("BATUTA_WORKER_NATS_STREAM")
	profiles, err := workerBrokers()
	if err != nil {
		return nil, err
	}
	if s == nil || s.pg == nil {
		if raw != "" || stream != "" || os.Getenv("BATUTA_WORKER_NATS_URL") != "" || os.Getenv("BATUTA_WORKER_NATS_CREDS") != "" {
			return nil, errors.New("worker notifications require PostgreSQL")
		}
		close(done)
		return done, nil
	}
	s.transportDefaults = map[string]queueTransport{}
	if raw != "" || stream != "" {
		if _, ok := profiles["default"]; !ok || !wakeToken.MatchString(stream) {
			return nil, errors.New("worker defaults require a default NATS connection, stream and queues")
		}
		routes, err := wakeRoutes(raw)
		if err != nil {
			return nil, err
		}
		for _, r := range routes {
			s.transportDefaults[queueKey(r.queue, r.domain)] = queueTransport{Mode: "jetstream", Profile: "default", Stream: stream}
		}
	}
	go func() { defer close(done); s.watchTransports(ctx) }()
	return done, nil
}

type notificationGroup struct {
	broker workerBroker
	routes map[string]queueTransport
	cancel context.CancelFunc
	done   chan struct{}
}

func (g *notificationGroup) stop() { g.cancel(); <-g.done }

func (g *notificationGroup) run(ctx context.Context, s *Store) {
	defer close(g.done)
	var routes []wakeRoute
	streams := map[string]string{}
	for key, cfg := range g.routes {
		route := transportRoute(key)
		routes = append(routes, route)
		streams[route.subject] = cfg.Stream
	}
	for ctx.Err() == nil {
		nc, err := g.broker.connect(true)
		if err == nil {
			js, err := jetstream.New(nc)
			if err == nil {
				dispatchHints(ctx, s, routes, func(ctx context.Context, subject string) error {
					_, err := js.Publish(ctx, subject, []byte("ready"), jetstream.WithExpectStream(streams[subject]))
					return err
				})
			}
			nc.Close()
		}
		if ctx.Err() != nil {
			return
		}
		log.Print("worker NATS connection failed, retrying")
		select {
		case <-ctx.Done():
			return
		case <-time.After(3 * time.Second):
		}
	}
}

func (s *Store) watchTransports(ctx context.Context) {
	groups := map[string]*notificationGroup{}
	defer func() {
		for _, g := range groups {
			g.stop()
		}
	}()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		if err := s.reconcileTransports(ctx, groups); err != nil && ctx.Err() == nil {
			log.Print("cannot fully refresh worker transports, retrying")
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (s *Store) reconcileTransports(ctx context.Context, groups map[string]*notificationGroup) error {
	op, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var raw []byte
	if err := s.pg.db.QueryRowContext(op, `SELECT coalesce(jsonb_object_agg(record_key,payload),'{}'::jsonb) FROM batuta_record WHERE bucket='queueTransports'`).Scan(&raw); err != nil {
		return err
	}
	wanted := maps.Clone(s.transportDefaults)
	if err := json.Unmarshal(raw, &wanted); err != nil {
		return err
	}
	profiles, profileErr := workerBrokers()
	// Continue reconciling HTTP overrides even if the mounted file is
	// temporarily unreadable. Keep the last working broker for active routes.
	if profileErr != nil {
		profiles = map[string]workerBroker{}
		for name, g := range groups {
			profiles[name] = g.broker
		}
	}
	next := map[string]*notificationGroup{}
	stats := map[string]*notificationStats{}
	previous := s.notificationSnapshot()
	for key, cfg := range wanted {
		if cfg.Mode != "jetstream" {
			continue
		}
		b, ok := profiles[cfg.Profile]
		if !ok {
			delete(wanted, key)
			continue
		}
		if next[cfg.Profile] == nil {
			next[cfg.Profile] = &notificationGroup{broker: b, routes: map[string]queueTransport{}}
		}
		next[cfg.Profile].routes[key] = cfg
		stats[key] = previous[key]
		if stats[key] == nil {
			stats[key] = &notificationStats{}
		}
	}
	for name, g := range groups {
		replacement := next[name]
		if replacement != nil && replacement.broker == g.broker && maps.Equal(replacement.routes, g.routes) {
			continue
		}
		g.stop()
		delete(groups, name)
	}
	s.notificationMu.Lock()
	s.notifications = stats
	s.appliedTransports = wanted
	s.notificationMu.Unlock()
	for name, g := range next {
		if groups[name] != nil {
			continue
		}
		child, stop := context.WithCancel(ctx)
		g.cancel, g.done = stop, make(chan struct{})
		groups[name] = g
		go g.run(child, s)
	}
	return profileErr
}
