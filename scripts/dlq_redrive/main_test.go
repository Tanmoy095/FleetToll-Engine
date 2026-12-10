package main

import (
	"bytes"
	"testing"

	"github.com/Tanmoy095/FleetToll-Engine/internal/kafkaredrive"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func TestValidateSelectedDeadLetterRecord(t *testing.T) {
	key := bytes.Repeat([]byte{0x2a}, 32)
	source := kafkaredrive.Source{Topic: "obudata", Partition: 1, Offset: 82, TimestampUnixNano: 1796900000000000000}
	messageKey := []byte("2:42")
	payload := []byte(`{"tenantID":2,"obuID":42,"lat":1,"long":2}`)
	headers, err := kafkaredrive.Headers(source, messageKey, payload, key)
	if err != nil {
		t.Fatal(err)
	}
	headers = append(headers, kafka.Header{Key: "fleet-toll-error", Value: []byte("aggregate distance for OBU 42 failed after retries")})
	dlqTopic := "obudata.dlq"
	message := &kafka.Message{TopicPartition: kafka.TopicPartition{Topic: &dlqTopic, Partition: 0, Offset: 13}, Key: messageKey, Value: payload, Headers: headers}
	got, err := validateSelectedRecord(message, 0, 13, key)
	if err != nil || got != source {
		t.Fatalf("validateSelectedRecord = (%+v,%v), want %+v", got, err, source)
	}
	if _, err := validateSelectedRecord(message, 0, 12, key); err == nil {
		t.Fatal("accepted a DLQ record other than the selected offset")
	}
	message.Headers[len(message.Headers)-1].Value = []byte("decode telemetry: malformed JSON")
	if _, err := validateSelectedRecord(message, 0, 13, key); err == nil {
		t.Fatal("accepted a malformed payload for automated redrive")
	}
	message.Headers[len(message.Headers)-1].Value = []byte("aggregate distance for OBU 42 failed after retries")
	message.Value = []byte(`{"tenantID":2,"obuID":43,"lat":1,"long":2}`)
	if _, err := validateSelectedRecord(message, 0, 13, key); err == nil {
		t.Fatal("accepted a payload that does not match its signed source metadata")
	}
}
