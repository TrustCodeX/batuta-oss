package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"regexp"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

type natsConfig struct {
	URL             string
	Creds           string
	SubscribeStream string
	Durable         string
	PublishSubjects string
	PublishStream   string
}

type eventBridge struct {
	environment     string
	connection      *nats.Conn
	stream          jetstream.JetStream
	consumer        jetstream.Consumer
	consumeContext  jetstream.ConsumeContext
	publishSubjects map[string]bool
	publishStream   string
}

var natsSubject = regexp.MustCompile(`^[a-zA-Z0-9_-]+(?:\.[a-zA-Z0-9_-]+)*$`)

func openEventBridge(config natsConfig) (*eventBridge, error) {
	if config.URL == "" {
		if config.SubscribeStream != "" || config.Durable != "" || config.PublishSubjects != "" || config.PublishStream != "" || config.Creds != "" {
			return nil, errors.New("informe BATUTA_NATS_URL para configurar o conector")
		}
		return nil, nil
	}
	if (config.SubscribeStream == "") != (config.Durable == "") {
		return nil, errors.New("informe stream e consumer durável para o ingresso NATS")
	}
	subjects := map[string]bool{}
	for _, subject := range strings.Split(config.PublishSubjects, ",") {
		subject = strings.TrimSpace(subject)
		if subject == "" {
			continue
		}
		if !natsSubject.MatchString(subject) || len(subject) > 180 {
			return nil, fmt.Errorf("subject NATS inválido: %q", subject)
		}
		subjects[subject] = true
	}
	if len(subjects) > 0 && config.PublishStream == "" {
		return nil, errors.New("informe o stream esperado para publicação no NATS")
	}
	options := []nats.Option{nats.Name("batuta"), nats.Timeout(3 * time.Second), nats.MaxReconnects(-1)}
	if config.Creds != "" {
		options = append(options, nats.UserCredentials(config.Creds))
	}
	connection, err := nats.Connect(config.URL, options...)
	if err != nil {
		return nil, errors.New("não foi possível conectar ao NATS configurado")
	}
	js, err := jetstream.New(connection)
	if err != nil {
		connection.Close()
		return nil, err
	}
	result := &eventBridge{connection: connection, stream: js, publishSubjects: subjects, publishStream: config.PublishStream}
	if config.SubscribeStream != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		consumer, err := js.Consumer(ctx, config.SubscribeStream, config.Durable)
		if err != nil {
			connection.Close()
			return nil, fmt.Errorf("não foi possível encontrar o consumer JetStream: %w", err)
		}
		info := consumer.CachedInfo()
		if info != nil && (info.Config.AckPolicy != jetstream.AckExplicitPolicy || info.Config.DeliverSubject != "") {
			connection.Close()
			return nil, errors.New("o consumer JetStream precisa usar pull e acknowledgment explícito")
		}
		result.consumer = consumer
	}
	return result, nil
}

func (bridge *eventBridge) close() {
	if bridge.consumeContext != nil {
		bridge.consumeContext.Stop()
	}
	bridge.connection.Close()
}

func (bridge *eventBridge) subscribe(ctx context.Context, store *Store) error {
	if bridge.consumer == nil {
		return nil
	}
	consumer, err := bridge.consumer.Consume(func(message jetstream.Msg) {
		if ctx.Err() != nil {
			return
		}
		var event Event
		data := message.Data()
		if len(data) > dataLimit || json.Unmarshal(data, &event) != nil || !validEventName.MatchString(event.Name) {
			log.Printf("JetStream event descartado: envelope inválido (subject %s)", message.Subject())
			_ = message.Term()
			return
		}
		meta, err := message.Metadata()
		if err != nil {
			_ = message.Nak()
			return
		}
		// The stream sequence is stable even if the broker redelivers the message.
		// A caller-provided ID additionally deduplicates re-publications to the same subject.
		key := event.ID
		if key == "" {
			key = fmt.Sprint(meta.Sequence.Stream)
		}
		event.ID = fingerprint([]string{meta.Stream, message.Subject(), key})
		event.Origin, event.Source, event.Environment = "", "nats", bridge.environment
		err = store.update(func(s *State) error {
			now := time.Now().UTC()
			_, created, err := s.publishEvent(event, now)
			if err == nil && created {
				s.tick(now)
			}
			return err
		})
		if err != nil {
			var invalid apiError
			if errors.As(err, &invalid) && invalid.status < 500 {
				_ = message.Term()
			} else {
				_ = message.NakWithDelay(2 * time.Second)
			}
			return
		}
		ackCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if err = message.DoubleAck(ackCtx); err != nil {
			log.Printf("JetStream ack: %v", err)
		}
	}, jetstream.PullMaxMessages(16))
	if err != nil {
		return err
	}
	bridge.consumeContext = consumer
	return nil
}

func (bridge *eventBridge) publishTask(ctx context.Context, claim *Claim) (Object, error) {
	if bridge == nil {
		return nil, errors.New("publicação NATS não configurada")
	}
	subject, _ := claim.Task.Input["subject"].(string)
	if !bridge.publishSubjects[subject] {
		return nil, errors.New("subject não autorizado para esta instalação")
	}
	payload, ok := claim.Task.Input["payload"]
	if !ok {
		payload = Object{}
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	if len(data) > dataLimit {
		return nil, errors.New("mensagem NATS excede 1 MiB")
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	ack, err := bridge.stream.Publish(ctx, subject, data,
		jetstream.WithMsgID(claim.RunID+":"+claim.Task.Ref), jetstream.WithExpectStream(bridge.publishStream))
	if err != nil {
		return nil, fmt.Errorf("publicação JetStream recusada: %w", err)
	}
	return Object{"stream": ack.Stream, "sequence": ack.Sequence, "duplicate": ack.Duplicate}, nil
}
