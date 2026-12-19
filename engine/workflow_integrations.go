package main

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
)

// Each environment has its own clients, allowlists and inbound subscriptions.
// In particular an unset development variable must never inherit production.
type workflowIntegrations struct {
	http    *httpExecutor
	nats    *eventBridge
	kafka   *kafkaPublisher
	ingress *kafkaIngress
}

type environmentIntegrations map[string]*workflowIntegrations

func openIntegrations() (environmentIntegrations, error) {
	result := environmentIntegrations{}
	for _, env := range []string{"", "dev", "sandbox"} {
		profile, err := openWorkflowIntegrations(env)
		if err != nil {
			result.close()
			return nil, err
		}
		result[integrationEnvironment(env)] = profile
	}
	return result, nil
}

func openWorkflowIntegrations(environment string) (*workflowIntegrations, error) {
	prefix := "BATUTA_"
	if environment != "" {
		prefix += strings.ToUpper(environment) + "_"
	}
	get := func(key string) string { return os.Getenv(prefix + key) }
	executor, err := newHTTPExecutor(get("HTTP_ORIGINS"))
	if err != nil {
		return nil, err
	}
	executor.credentials, err = newInfisicalHTTP(get("INFISICAL_URL"), get("INFISICAL_TOKEN"), get("HTTP_CREDENTIALS"), executor.client)
	if err != nil {
		return nil, err
	}
	bridge, err := openEventBridge(natsConfig{
		URL: get("NATS_URL"), Creds: get("NATS_CREDS"),
		SubscribeStream: get("NATS_INGRESS_STREAM"), Durable: get("NATS_DURABLE"),
		PublishSubjects: get("NATS_PUBLISH_SUBJECTS"), PublishStream: get("NATS_PUBLISH_STREAM"),
	})
	if err != nil {
		return nil, err
	}
	kafka, ingress, err := kafkaFromEnv(get)
	if err != nil {
		if bridge != nil {
			bridge.close()
		}
		return nil, err
	}
	if bridge != nil {
		bridge.environment = environment
	}
	if ingress != nil {
		ingress.environment = environment
	}
	return &workflowIntegrations{executor, bridge, kafka, ingress}, nil
}

func (all environmentIntegrations) close() {
	for _, p := range all {
		if p.nats != nil {
			p.nats.close()
		}
		if p.kafka != nil {
			p.kafka.client.Close()
		}
		p.http.client.CloseIdleConnections()
	}
}

func (all environmentIntegrations) execute(ctx context.Context, claim *Claim) (Object, error) {
	profile := all[integrationEnvironment(claim.environment)]
	if profile == nil {
		return nil, errors.New("ambiente sem integrações")
	}
	switch claim.Task.Type {
	case "HTTP":
		return profile.http.execute(ctx, claim)
	case "KAFKA_PUBLISH":
		return profile.kafka.publishTask(ctx, claim)
	case "NATS_PUBLISH":
		return profile.nats.publishTask(ctx, claim)
	}
	return nil, errors.New("integração desconhecida")
}

func (all environmentIntegrations) start(ctx context.Context, store *Store) (func(), error) {
	var workers sync.WaitGroup
	for _, p := range all {
		if p.nats != nil {
			if err := p.nats.subscribe(ctx, store); err != nil {
				return nil, err
			}
		}
	}
	for _, p := range all {
		if p.ingress != nil {
			workers.Go(func() { p.ingress.consume(ctx, store) })
		}
	}
	for _, kind := range []string{"HTTP", "NATS_PUBLISH", "KAFKA_PUBLISH"} {
		workers.Go(func() { runSystemWork(ctx, store, kind, all.execute) })
	}
	return workers.Wait, nil
}
