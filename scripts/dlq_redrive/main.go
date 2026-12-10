package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/Tanmoy095/FleetToll-Engine/internal/kafkaredrive"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

const (
	defaultBrokers        = "localhost:9092"
	defaultDLQTopic       = "obudata.dlq"
	readRecordTimeout     = 15 * time.Second
	deliveryRecordTimeout = 15 * time.Second
)

type auditEntry struct {
	RecordedAt      time.Time `json:"recorded_at"`
	Status          string    `json:"status"`
	Operator        string    `json:"operator"`
	DLQTopic        string    `json:"dlq_topic"`
	DLQPartition    int32     `json:"dlq_partition"`
	DLQOffset       int64     `json:"dlq_offset"`
	SourceTopic     string    `json:"source_topic"`
	SourcePartition int32     `json:"source_partition"`
	SourceOffset    int64     `json:"source_offset"`
	RedriveTopic    string    `json:"redrive_topic"`
	PayloadSHA256   string    `json:"payload_sha256"`
	Detail          string    `json:"detail,omitempty"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	brokers := flag.String("brokers", envOr("KAFKA_BROKERS", defaultBrokers), "Kafka bootstrap servers")
	dlqTopic := flag.String("dlq-topic", envOr("KAFKA_DLQ_TOPIC", defaultDLQTopic), "dead-letter topic")
	partition := flag.Int("partition", -1, "DLQ partition to inspect")
	offset := flag.Int64("offset", -1, "DLQ offset to inspect")
	execute := flag.Bool("execute", false, "publish the selected event to the configured redrive topic (default: preview only)")
	confirmDurable := flag.Bool("confirm-durable-state", false, "confirm the calculator uses PostgreSQL-backed event idempotency")
	auditPath := flag.String("audit-file", "", "required JSONL audit file for an executed redrive")
	flag.Parse()
	if *partition < 0 || *offset < 0 || strings.TrimSpace(*brokers) == "" || strings.TrimSpace(*dlqTopic) == "" {
		return errors.New("-partition, -offset, brokers and DLQ topic are required and must be valid")
	}
	key, err := redriveKeyFromEnv()
	if err != nil {
		return err
	}
	operator := strings.TrimSpace(os.Getenv("FLEETTOLL_REDRIVE_OPERATOR"))
	if len(operator) == 0 || len(operator) > 128 || strings.ContainsAny(operator, "\r\n\x00") {
		return errors.New("FLEETTOLL_REDRIVE_OPERATOR must be set to a valid operator identifier")
	}
	consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":  *brokers,
		"group.id":           fmt.Sprintf("fleettoll-dlq-inspect-%d-%d", os.Getpid(), time.Now().UnixNano()),
		"enable.auto.commit": false,
		"auto.offset.reset":  "error",
	})
	if err != nil {
		return fmt.Errorf("create DLQ reader: %w", err)
	}
	defer consumer.Close()
	if err := consumer.Assign([]kafka.TopicPartition{{Topic: dlqTopic, Partition: int32(*partition), Offset: kafka.Offset(*offset)}}); err != nil {
		return fmt.Errorf("assign DLQ record: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), readRecordTimeout)
	defer cancel()
	var record *kafka.Message
	for record == nil {
		message, err := consumer.ReadMessage(500 * time.Millisecond)
		if err == nil {
			record = message
			break
		}
		if kafkaErr, ok := err.(kafka.Error); ok && kafkaErr.Code() == kafka.ErrTimedOut {
			if ctx.Err() != nil {
				return fmt.Errorf("read selected DLQ record: %w", ctx.Err())
			}
			continue
		}
		return fmt.Errorf("read selected DLQ record: %w", err)
	}
	source, err := validateSelectedRecord(record, int32(*partition), *offset, key)
	if err != nil {
		return err
	}
	hash := sha256.Sum256(record.Value)
	entry := auditEntry{
		RecordedAt: time.Now().UTC(), Operator: operator,
		DLQTopic: *dlqTopic, DLQPartition: int32(*partition), DLQOffset: *offset,
		SourceTopic: source.Topic, SourcePartition: source.Partition, SourceOffset: source.Offset,
		PayloadSHA256: hex.EncodeToString(hash[:]),
		RedriveTopic:  redriveTopicFor(source.Topic),
	}
	fmt.Printf("selected dlq=%s[%d]@%d source=%s[%d]@%d payload_sha256=%s\n", entry.DLQTopic, entry.DLQPartition, entry.DLQOffset, entry.SourceTopic, entry.SourcePartition, entry.SourceOffset, entry.PayloadSHA256)
	if !*execute {
		fmt.Println("preview only; pass -execute and an audit file to publish")
		return nil
	}
	if !*confirmDurable {
		return errors.New("-confirm-durable-state is required: verify the calculator uses PostgreSQL-backed event idempotency before replay")
	}
	if strings.TrimSpace(*auditPath) == "" {
		return errors.New("-audit-file is required for an executed redrive")
	}
	entry.Status = "started"
	if err := appendAudit(*auditPath, entry); err != nil {
		return fmt.Errorf("write redrive start audit: %w", err)
	}
	if err := publishRedrive(*brokers, source, record, operator); err != nil {
		entry.Status = "failed"
		entry.Detail = err.Error()
		_ = appendAudit(*auditPath, entry)
		return err
	}
	entry.Status = "published"
	if err := appendAudit(*auditPath, entry); err != nil {
		return fmt.Errorf("redrive was published but completion audit failed: %w", err)
	}
	fmt.Println("redrive published; consumer processing and invoice outcome must be verified separately")
	return nil
}

func validateSelectedRecord(message *kafka.Message, expectedPartition int32, expectedOffset int64, key []byte) (kafkaredrive.Source, error) {
	if message == nil || message.TopicPartition.Topic == nil {
		return kafkaredrive.Source{}, errors.New("selected DLQ record is missing")
	}
	if message.TopicPartition.Partition != expectedPartition || int64(message.TopicPartition.Offset) != expectedOffset {
		return kafkaredrive.Source{}, fmt.Errorf("broker returned %s[%d]@%v, selected %s[%d]@%d", *message.TopicPartition.Topic, message.TopicPartition.Partition, message.TopicPartition.Offset, *message.TopicPartition.Topic, expectedPartition, expectedOffset)
	}
	source, signed, err := kafkaredrive.ParseAndVerify(message.Headers, message.Key, message.Value, key)
	if err != nil {
		return kafkaredrive.Source{}, fmt.Errorf("selected DLQ record has invalid signed provenance: %w", err)
	}
	if !signed {
		return kafkaredrive.Source{}, errors.New("selected DLQ record has no signed source provenance and cannot be safely redriven")
	}
	var cause []byte
	var foundCause bool
	for _, header := range message.Headers {
		if header.Key == "fleet-toll-error" {
			if foundCause {
				return kafkaredrive.Source{}, errors.New("selected DLQ record has duplicate processing-error headers")
			}
			foundCause = true
			cause = header.Value
		}
	}
	if !strings.HasPrefix(string(cause), "aggregate distance for OBU ") {
		return kafkaredrive.Source{}, errors.New("automatic redrive is limited to exhausted aggregation failures; repair malformed or calculation failures separately")
	}
	return source, nil
}

func publishRedrive(brokers string, source kafkaredrive.Source, record *kafka.Message, operator string) error {
	producer, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers":  brokers,
		"enable.idempotence": true,
		"acks":               "all",
		"message.timeout.ms": int(deliveryRecordTimeout.Milliseconds()),
		"client.id":          "fleettoll-dlq-redrive",
	})
	if err != nil {
		return fmt.Errorf("create redrive producer: %w", err)
	}
	defer producer.Close()
	targetTopic := redriveTopicFor(source.Topic)
	headers := append([]kafka.Header(nil), record.Headers...)
	headers = append(headers,
		kafka.Header{Key: kafkaredrive.HeaderDLQTopic, Value: append([]byte(nil), (*record.TopicPartition.Topic)...)},
		kafka.Header{Key: kafkaredrive.HeaderDLQPartition, Value: []byte(fmt.Sprint(record.TopicPartition.Partition))},
		kafka.Header{Key: kafkaredrive.HeaderDLQOffset, Value: []byte(record.TopicPartition.Offset.String())},
		kafka.Header{Key: kafkaredrive.HeaderRedriveOperator, Value: []byte(operator)},
		kafka.Header{Key: kafkaredrive.HeaderRedriveTimestamp, Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
	)
	delivery := make(chan kafka.Event, 1)
	if err := producer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &targetTopic, Partition: source.Partition},
		Key:            append([]byte(nil), record.Key...), Value: append([]byte(nil), record.Value...),
		Timestamp: time.Unix(0, source.TimestampUnixNano), Headers: headers,
	}, delivery); err != nil {
		return fmt.Errorf("enqueue redrive to %s[%d]: %w", source.Topic, source.Partition, err)
	}
	timer := time.NewTimer(deliveryRecordTimeout)
	defer timer.Stop()
	select {
	case <-timer.C:
		return errors.New("redrive delivery timed out")
	case event := <-delivery:
		message, ok := event.(*kafka.Message)
		if !ok {
			return fmt.Errorf("unexpected redrive delivery event %T", event)
		}
		if message.TopicPartition.Error != nil {
			return fmt.Errorf("redrive delivery failed: %w", message.TopicPartition.Error)
		}
		return nil
	}
}

func appendAudit(path string, entry auditEntry) error {
	file, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	if err := file.Chmod(0o600); err != nil {
		return err
	}
	if err := json.NewEncoder(file).Encode(entry); err != nil {
		return err
	}
	return file.Sync()
}

func redriveKeyFromEnv() ([]byte, error) {
	key := []byte(os.Getenv("FLEETTOLL_REDRIVE_KEY"))
	if len(key) < kafkaredrive.MinSigningKeyBytes {
		return nil, fmt.Errorf("FLEETTOLL_REDRIVE_KEY must contain at least %d bytes", kafkaredrive.MinSigningKeyBytes)
	}
	return key, nil
}

func envOr(name, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(name)); value != "" {
		return value
	}
	return fallback
}

func redriveTopicFor(sourceTopic string) string {
	if topic := strings.TrimSpace(os.Getenv("KAFKA_REDRIVE_TOPIC")); topic != "" {
		return topic
	}
	return sourceTopic + ".redrive"
}
