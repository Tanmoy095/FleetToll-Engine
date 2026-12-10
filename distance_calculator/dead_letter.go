package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/Tanmoy095/FleetToll-Engine/internal/kafkaredrive"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

const (
	defaultDeadLetterTopic = "obudata.dlq"
	deadLetterTimeout      = 15 * time.Second
)

// kafkaDeadLetterPublisher publishes the unmodified event bytes together with
// source coordinates in Kafka headers. This is quarantine, not auto replay.
type kafkaDeadLetterPublisher struct {
	producer *kafka.Producer
	topic    string
	key      []byte
}

func deadLetterTopicFromEnv() string {
	if topic := strings.TrimSpace(os.Getenv("KAFKA_DLQ_TOPIC")); topic != "" {
		return topic
	}
	return defaultDeadLetterTopic
}

func newKafkaDeadLetterPublisher(brokers, topic string, key []byte) (*kafkaDeadLetterPublisher, error) {
	if strings.TrimSpace(brokers) == "" || strings.TrimSpace(topic) == "" {
		return nil, fmt.Errorf("Kafka brokers and dead-letter topic are required")
	}
	if len(key) < kafkaredrive.MinSigningKeyBytes {
		return nil, fmt.Errorf("redrive signing key must contain at least %d bytes", kafkaredrive.MinSigningKeyBytes)
	}
	producer, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers":  brokers,
		"enable.idempotence": true,
		"acks":               "all",
		"message.timeout.ms": int(deadLetterTimeout.Milliseconds()),
		"client.id":          "fleettoll-dead-letter-publisher",
	})
	if err != nil {
		return nil, fmt.Errorf("create producer: %w", err)
	}
	return &kafkaDeadLetterPublisher{producer: producer, topic: topic, key: append([]byte(nil), key...)}, nil
}

func (p *kafkaDeadLetterPublisher) Publish(ctx context.Context, source *kafka.Message, cause error) error {
	if source == nil {
		return fmt.Errorf("source Kafka message is required")
	}
	if cause == nil {
		return fmt.Errorf("processing error is required")
	}
	sourceTopic := ""
	if source.TopicPartition.Topic != nil {
		sourceTopic = *source.TopicPartition.Topic
	}
	sourceMetadata, signed, metadataErr := kafkaredrive.ParseAndVerify(source.Headers, source.Key, source.Value, p.key)
	if metadataErr != nil {
		return fmt.Errorf("validate existing redrive metadata: %w", metadataErr)
	}
	if !signed {
		sourceMetadata = kafkaredrive.Source{Topic: sourceTopic, Partition: source.TopicPartition.Partition, Offset: int64(source.TopicPartition.Offset)}
		sourceMetadata.TimestampUnixNano = source.Timestamp.UnixNano()
		if sourceMetadata.TimestampUnixNano <= 0 {
			sourceMetadata.TimestampUnixNano = 1
		}
	}
	sourceHeaders, err := kafkaredrive.Headers(sourceMetadata, source.Key, source.Value, p.key)
	if err != nil {
		return fmt.Errorf("sign dead-letter source metadata: %w", err)
	}
	if signed {
		// Retain the original signature so another operator redrive can preserve
		// the event identity after a later processing failure.
		sourceHeaders = source.Headers
	}
	delivery := make(chan kafka.Event, 1)
	headers := append(append([]kafka.Header(nil), sourceHeaders...), kafka.Header{Key: "fleet-toll-error", Value: []byte(cause.Error())})
	message := &kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &p.topic, Partition: kafka.PartitionAny},
		Key:            append([]byte(nil), source.Key...),
		Value:          append([]byte(nil), source.Value...),
		Timestamp:      time.Unix(0, sourceMetadata.TimestampUnixNano),
		Headers:        headers,
	}
	if err := p.producer.Produce(message, delivery); err != nil {
		return fmt.Errorf("enqueue dead-letter event: %w", err)
	}
	timer := time.NewTimer(deadLetterTimeout)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return fmt.Errorf("wait for dead-letter delivery: %w", ctx.Err())
	case <-timer.C:
		return fmt.Errorf("dead-letter delivery timed out after %s", deadLetterTimeout)
	case event := <-delivery:
		result, ok := event.(*kafka.Message)
		if !ok {
			return fmt.Errorf("unexpected dead-letter delivery event %T", event)
		}
		if result.TopicPartition.Error != nil {
			return fmt.Errorf("dead-letter delivery failed: %w", result.TopicPartition.Error)
		}
		return nil
	}
}

func (p *kafkaDeadLetterPublisher) Close() error {
	remaining := p.producer.Flush(int(deadLetterTimeout.Milliseconds()))
	p.producer.Close()
	if remaining > 0 {
		return fmt.Errorf("dead-letter producer closed with %d undelivered messages", remaining)
	}
	return nil
}
