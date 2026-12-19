package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

const kafkaMessageLimit = 1 << 20

var kafkaTopicName = regexp.MustCompile(`^[A-Za-z0-9._-]{1,249}$`)

type kafkaSettings struct {
	Brokers  []string
	Topics   []string
	TLS      bool
	CAFile   string
	SASL     string
	Username string
	Password string
}

type kafkaPublisher struct {
	client  *kgo.Client
	brokers map[string]bool
	topics  map[string]bool
}

func kafkaFromEnv(get func(string) string) (*kafkaPublisher, *kafkaIngress, error) {
	brokers := envList(get("KAFKA_BROKERS"))
	publish := envList(get("KAFKA_TOPICS"))
	subscribe := envList(get("KAFKA_INGRESS_TOPICS"))
	group := get("KAFKA_INGRESS_GROUP")
	namespace := get("KAFKA_INGRESS_NAMESPACE")
	if namespace == "" {
		namespace = "default"
	}
	if len(brokers) == 0 && len(publish) == 0 && len(subscribe) == 0 && group == "" {
		return nil, nil, nil
	}
	if len(brokers) == 0 || len(publish) == 0 && len(subscribe) == 0 || (len(subscribe) > 0) != (group != "") {
		return nil, nil, errors.New("configure BATUTA_KAFKA_BROKERS, tópicos e, para ingresso, o grupo Kafka")
	}
	tlsSetting := get("KAFKA_TLS")
	if tlsSetting == "" {
		tlsSetting = "true"
	}
	secure, err := strconv.ParseBool(tlsSetting)
	if err != nil {
		return nil, nil, errors.New("BATUTA_KAFKA_TLS precisa ser true ou false")
	}
	settings := kafkaSettings{
		Brokers: brokers, Topics: publish, TLS: secure,
		CAFile: get("KAFKA_CA_FILE"), SASL: get("KAFKA_SASL"),
		Username: get("KAFKA_USERNAME"), Password: get("KAFKA_PASSWORD"),
	}
	var ingress *kafkaIngress
	if len(subscribe) > 0 {
		ingress, err = newKafkaIngress(settings, subscribe, group, namespace)
		if err != nil {
			return nil, nil, err
		}
	}
	var publisher *kafkaPublisher
	if len(publish) > 0 {
		publisher, err = newKafkaPublisher(settings)
		if err != nil {
			return nil, nil, err
		}
	}
	return publisher, ingress, nil
}

func newKafkaPublisher(settings kafkaSettings) (*kafkaPublisher, error) {
	if len(settings.Topics) == 0 {
		return nil, errors.New("configure BATUTA_KAFKA_TOPICS")
	}
	options, err := kafkaConnectionOptions(settings)
	if err != nil {
		return nil, err
	}
	result := &kafkaPublisher{brokers: map[string]bool{}, topics: map[string]bool{}}
	for _, address := range settings.Brokers {
		result.brokers[strings.ToLower(address)] = true
	}
	for _, topic := range settings.Topics {
		if !kafkaTopicName.MatchString(topic) || topic == "." || topic == ".." {
			return nil, errors.New("nome de tópico Kafka inválido na configuração")
		}
		result.topics[topic] = true
	}
	options = append(options, kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordDeliveryTimeout(25*time.Second))
	client, err := kgo.NewClient(options...)
	if err != nil {
		return nil, fmt.Errorf("configuração do cliente Kafka inválida: %w", err)
	}
	result.client = client
	return result, nil
}

func kafkaConnectionOptions(settings kafkaSettings) ([]kgo.Opt, error) {
	if len(settings.Brokers) == 0 {
		return nil, errors.New("configure BATUTA_KAFKA_BROKERS")
	}
	for _, address := range settings.Brokers {
		host, port, err := net.SplitHostPort(address)
		number, invalidPort := strconv.ParseUint(port, 10, 16)
		if err != nil || invalidPort != nil || number == 0 || host == "" || strings.ContainsAny(host, " /@?#") {
			return nil, errors.New("broker Kafka precisa ser host:porta")
		}
	}
	options := []kgo.Opt{kgo.SeedBrokers(settings.Brokers...), kgo.ClientID("batuta")}
	if settings.TLS {
		config := &tls.Config{MinVersion: tls.VersionTLS12}
		if settings.CAFile != "" {
			trusted, err := x509.SystemCertPool()
			if err != nil {
				return nil, fmt.Errorf("carregando certificados do sistema para Kafka: %w", err)
			}
			certificate, err := os.ReadFile(settings.CAFile)
			if err != nil {
				return nil, fmt.Errorf("carregando CA do Kafka: %w", err)
			}
			if !trusted.AppendCertsFromPEM(certificate) {
				return nil, errors.New("BATUTA_KAFKA_CA_FILE não contém certificados PEM válidos")
			}
			config.RootCAs = trusted
		}
		options = append(options, kgo.DialTLSConfig(config))
	} else if settings.CAFile != "" {
		return nil, errors.New("BATUTA_KAFKA_CA_FILE requer TLS")
	}
	if settings.Username != "" || settings.Password != "" || settings.SASL != "" {
		if !settings.TLS || settings.Username == "" || settings.Password == "" {
			return nil, errors.New("SASL para Kafka requer TLS, usuário e senha")
		}
		switch strings.ToUpper(settings.SASL) {
		case "", "SCRAM-SHA-256":
			options = append(options, kgo.SASL(scram.Auth{User: settings.Username, Pass: settings.Password}.AsSha256Mechanism()))
		case "SCRAM-SHA-512":
			options = append(options, kgo.SASL(scram.Auth{User: settings.Username, Pass: settings.Password}.AsSha512Mechanism()))
		case "PLAIN":
			options = append(options, kgo.SASL(plain.Auth{User: settings.Username, Pass: settings.Password}.AsMechanism()))
		default:
			return nil, errors.New("mecanismo BATUTA_KAFKA_SASL inválido")
		}
	}
	return options, nil
}

func kafkaKey(input Object, fallback string) ([]byte, error) {
	value, specified := input["key"]
	if !specified || value == nil {
		return []byte(fallback), nil
	}
	key, stringKey := value.(string)
	if !stringKey {
		if number, numeric := value.(float64); numeric {
			key = strconv.FormatFloat(number, 'f', -1, 64)
		} else {
			return nil, errors.New("chave Kafka precisa ser texto ou número")
		}
	}
	serializer, _ := input["keySerializer"].(string)
	serializer = strings.TrimPrefix(serializer, "org.apache.kafka.common.serialization.")
	switch serializer {
	case "", "StringSerializer":
		return []byte(key), nil
	case "IntegerSerializer":
		number, err := strconv.ParseInt(key, 10, 32)
		if err != nil {
			return nil, errors.New("chave Kafka fora do intervalo de IntegerSerializer")
		}
		return binary.BigEndian.AppendUint32(nil, uint32(number)), nil
	case "LongSerializer":
		number, err := strconv.ParseInt(key, 10, 64)
		if err != nil {
			return nil, errors.New("chave Kafka fora do intervalo de LongSerializer")
		}
		return binary.BigEndian.AppendUint64(nil, uint64(number)), nil
	default:
		return nil, errors.New("keySerializer Kafka desconhecido")
	}
}

func (p *kafkaPublisher) kafkaRecord(claim *Claim) (*kgo.Record, time.Duration, error) {
	input := claim.Task.Input
	if supplied, has := input["kafka_request"]; has {
		var ok bool
		input, ok = supplied.(Object)
		if !ok {
			return nil, 0, errors.New("kafka_request precisa ser um objeto")
		}
	}
	if supplied, has := input["bootStrapServers"]; has {
		address, ok := supplied.(string)
		brokers := envList(address)
		if !ok || len(brokers) == 0 {
			return nil, 0, errors.New("bootStrapServers precisa listar brokers configurados")
		}
		for _, broker := range brokers {
			if !p.brokers[strings.ToLower(broker)] {
				return nil, 0, errors.New("broker Kafka fora da configuração da instalação")
			}
		}
	}
	topic, _ := input["topic"].(string)
	if !p.topics[topic] {
		return nil, 0, errors.New("tópico Kafka não autorizado para esta instalação")
	}
	key, err := kafkaKey(input, claim.RunID+":"+claim.Task.Ref)
	if err != nil {
		return nil, 0, err
	}
	if len(key) > 8192 {
		return nil, 0, errors.New("chave Kafka excede 8 KiB")
	}
	raw, exists := input["value"]
	if !exists {
		return nil, 0, errors.New("mensagem Kafka ausente")
	}
	var value []byte
	switch body := raw.(type) {
	case nil:
	case string:
		value = []byte(body)
	default:
		value, err = json.Marshal(body)
		if err != nil {
			return nil, 0, err
		}
	}
	headers := []kgo.RecordHeader{{Key: "batuta-execution-step", Value: []byte(claim.RunID + ":" + claim.Task.Ref)}}
	length := len(value) + len(key) + len(headers[0].Key) + len(headers[0].Value)
	if inputHeaders, exists := input["headers"]; exists {
		fields, ok := inputHeaders.(Object)
		if !ok || len(fields) > 32 {
			return nil, 0, errors.New("headers Kafka precisa ser um objeto com até 32 campos")
		}
		names := make([]string, 0, len(fields))
		for name := range fields {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			field, ok := fields[name].(string)
			if !ok || len(name) == 0 || len(name) > 128 || strings.EqualFold(name, headers[0].Key) {
				return nil, 0, errors.New("nome ou valor inválido no header Kafka")
			}
			length += len(name) + len(field)
			headers = append(headers, kgo.RecordHeader{Key: name, Value: []byte(field)})
		}
	}
	if length > kafkaMessageLimit {
		return nil, 0, errors.New("registro Kafka excede 1 MiB")
	}
	timeout := 8 * time.Second
	if rawTimeout, exists := input["requestTimeoutMs"]; exists {
		value, ok := rawTimeout.(float64)
		if !ok || value < 1 || value > 25000 || float64(int(value)) != value {
			return nil, 0, errors.New("requestTimeoutMs deve ser um inteiro de 1 a 25000")
		}
		timeout = time.Duration(value) * time.Millisecond
	}
	return &kgo.Record{Topic: topic, Key: key, Value: value, Headers: headers}, timeout, nil
}

func (p *kafkaPublisher) publishTask(ctx context.Context, claim *Claim) (Object, error) {
	if p == nil {
		return nil, errors.New("publicação Kafka não configurada")
	}
	record, timeout, err := p.kafkaRecord(claim)
	if err != nil {
		return nil, err
	}
	if claim.Task.Deadline != nil {
		timeout = min(timeout, time.Until(*claim.Task.Deadline))
	}
	publish, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	result := p.client.ProduceSync(publish, record)
	first, err := result.First()
	if err != nil {
		return nil, fmt.Errorf("publicação Kafka falhou: %w", err)
	}
	return Object{"topic": first.Topic, "partition": first.Partition, "offset": first.Offset}, nil
}
