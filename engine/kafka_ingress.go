package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type kafkaIngress struct {
	environment string
	options     []kgo.Opt
	namespace   string
}

func newKafkaIngress(settings kafkaSettings, topics []string, group, namespace string) (*kafkaIngress, error) {
	if len(topics) == 0 || !kafkaTopicName.MatchString(group) || !validName.MatchString(namespace) {
		return nil, errors.New("informe tópicos, grupo e namespace válidos para o ingresso Kafka")
	}
	for _, topic := range topics {
		if !kafkaTopicName.MatchString(topic) || topic == "." || topic == ".." || !validEventName.MatchString("kafka:"+topic) {
			return nil, errors.New("tópico do ingresso Kafka precisa formar um nome de evento válido")
		}
	}
	options, err := kafkaConnectionOptions(settings)
	if err != nil {
		return nil, err
	}
	options = append(options, kgo.ClientID("batuta-ingress"), kgo.ConsumeTopics(topics...),
		kgo.ConsumerGroup(group), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.FetchMaxBytes(6*dataLimit), kgo.FetchMaxPartitionBytes(2*dataLimit))
	return &kafkaIngress{options: options, namespace: namespace}, nil
}

func (ingress *kafkaIngress) consume(ctx context.Context, store *Store) {
	if ingress == nil {
		return
	}
	for ctx.Err() == nil {
		err := ingress.consumeGroup(ctx, store)
		if ctx.Err() != nil {
			return
		}
		log.Printf("Kafka ingress vai reconectar: %v", err)
		timer := time.NewTimer(2 * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (ingress *kafkaIngress) consumeGroup(ctx context.Context, store *Store) error {
	client, err := kgo.NewClient(ingress.options...)
	if err != nil {
		return err
	}
	defer client.CloseAllowingRebalance()
	for ctx.Err() == nil {
		fetches := client.PollRecords(ctx, 16)
		records := fetches.Records()
		if len(records) > 0 {
			if err := ingress.persist(store, records); err != nil {
				return err
			}
			commitCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
			err = client.CommitRecords(commitCtx, records...)
			cancel()
			if err != nil {
				return err
			}
		}
		client.AllowRebalance()
		if err := fetches.Err(); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (ingress *kafkaIngress) persist(store *Store, records []*kgo.Record) error {
	now := time.Now().UTC()
	return store.update(func(s *State) error {
		changed := false
		for _, record := range records {
			// Group changes and broker redelivery keep the same source identity.
			eventID := "kafka-" + fingerprint([]any{ingress.namespace, record.Topic, record.Partition, record.Offset})
			failureID := eventID + "-rejected"
			if _, rejected := s.EventExecutions[failureID]; rejected {
				continue
			}
			var envelope struct {
				Correlation string `json:"correlationId"`
				Payload     Object `json:"payload"`
			}
			var reason string
			if len(record.Value) > dataLimit {
				reason = "mensagem Kafka excede 1 MiB"
			} else if json.Unmarshal(record.Value, &envelope) != nil || envelope.Payload == nil {
				reason = "envelope Kafka precisa conter um objeto payload"
			} else {
				_, created, err := s.publishEvent(Event{
					Environment: ingress.environment, ID: eventID, Source: "kafka", Name: "kafka:" + record.Topic, Correlation: envelope.Correlation, Payload: envelope.Payload,
				}, now)
				if err == nil {
					changed = changed || created
					continue
				}
				var invalid apiError
				if !errors.As(err, &invalid) || invalid.status >= 500 {
					return err
				}
				reason = invalid.message
			}
			s.EventExecutions[failureID] = EventExecution{
				ID: failureID, EventID: eventID, Handler: "kafka:" + record.Topic, Status: "FAILED",
				Message: fmt.Sprintf("partição %d, offset %d: %s", record.Partition, record.Offset, reason), At: now,
			}
		}
		if changed {
			s.tick(now)
		}
		return nil
	})
}
