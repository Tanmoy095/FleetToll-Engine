//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strconv"
	"testing"
	"time"

	fleettollv1 "github.com/Tanmoy095/FleetToll-Engine/api/fleettoll/v1"
	"github.com/Tanmoy095/FleetToll-Engine/distance_calculator/client"
	"github.com/Tanmoy095/FleetToll-Engine/internal/kafkaredrive"
	"github.com/Tanmoy095/FleetToll-Engine/types"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"google.golang.org/grpc"
)

func TestKafkaConsumerProcessesRealTelemetryIntoAggregator(t *testing.T) {
	brokers := os.Getenv("KAFKA_TEST_BROKERS")
	if brokers == "" {
		t.Skip("set KAFKA_TEST_BROKERS to run against a real Kafka broker")
	}
	t.Setenv("KAFKA_BROKERS", brokers)
	t.Setenv("FLEETTOLL_REDRIVE_KEY", "integration-redrive-key-0123456789")
	topic := fmt.Sprintf("fleettoll-consumer-integration-%d", time.Now().UnixNano())
	t.Setenv("KAFKA_CONSUMER_GROUP", topic)
	t.Setenv("KAFKA_REDRIVE_TOPIC", topic+".redrive")

	admin, err := kafka.NewAdminClient(&kafka.ConfigMap{"bootstrap.servers": brokers})
	if err != nil {
		t.Fatalf("create Kafka admin client: %v", err)
	}
	defer admin.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	results, err := admin.CreateTopics(ctx, []kafka.TopicSpecification{
		{Topic: topic, NumPartitions: 1, ReplicationFactor: 1},
		{Topic: topic + ".redrive", NumPartitions: 1, ReplicationFactor: 1},
	})
	if err != nil {
		t.Fatalf("create test topic: %v", err)
	}
	for _, result := range results {
		if result.Error.Code() != kafka.ErrNoError {
			t.Fatalf("create test topic %s: %v", result.Topic, result.Error)
		}
	}
	waitForKafkaTopicMetadata(t, ctx, admin, topic)
	waitForKafkaTopicMetadata(t, ctx, admin, topic+".redrive")
	defer func() {
		deleteCtx, deleteCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer deleteCancel()
		_, _ = admin.DeleteTopics(deleteCtx, []string{topic, topic + ".redrive"})
	}()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen for test aggregator gRPC: %v", err)
	}
	aggregated := make(chan types.Distance, 3)
	rpcServer := grpc.NewServer()
	fleettollv1.RegisterAggregatorServiceServer(rpcServer, &recordingIntegrationAggregator{UnimplementedAggregatorServiceServer: fleettollv1.UnimplementedAggregatorServiceServer{}, aggregated: aggregated})
	go func() { _ = rpcServer.Serve(listener) }()
	defer rpcServer.Stop()
	defer listener.Close()
	aggregatorClient, err := client.DialGRPC(ctx, listener.Addr().String(), "service-test-token-0123456789abcdef")
	if err != nil {
		t.Fatalf("create aggregator gRPC client: %v", err)
	}
	defer aggregatorClient.Close()

	consumer, err := NewKafkaConsumer(topic, NewCalculatorService(), aggregatorClient)
	if err != nil {
		t.Fatalf("create distance consumer: %v", err)
	}
	producer, err := kafka.NewProducer(&kafka.ConfigMap{"bootstrap.servers": brokers})
	if err != nil {
		t.Fatalf("create test producer: %v", err)
	}
	defer producer.Close()

	first := types.OBUData{TenantID: types.LegacyTenantID, OBUID: 71, Latitude: 0, Longitude: 0}
	second := types.OBUData{TenantID: types.LegacyTenantID, OBUID: 71, Latitude: 0, Longitude: 1}
	produceTelemetry := func(data types.OBUData) (*kafka.Message, time.Time, error) {
		payload, err := json.Marshal(data)
		if err != nil {
			return nil, time.Time{}, err
		}
		delivery := make(chan kafka.Event, 1)
		timestamp := time.Now().UTC().Truncate(time.Millisecond)
		if err := producer.Produce(&kafka.Message{
			TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
			Key:            []byte(strconv.Itoa(data.OBUID)),
			Value:          payload,
			Timestamp:      timestamp,
		}, delivery); err != nil {
			return nil, time.Time{}, err
		}
		select {
		case event := <-delivery:
			if message, ok := event.(*kafka.Message); ok {
				if message.TopicPartition.Error != nil {
					return nil, time.Time{}, message.TopicPartition.Error
				}
				return message, timestamp, nil
			}
			return nil, time.Time{}, fmt.Errorf("unexpected Kafka delivery event %T", event)
		case <-ctx.Done():
			return nil, time.Time{}, ctx.Err()
		}
	}
	firstRecord, firstTimestamp, err := produceTelemetry(first)
	if err != nil {
		t.Fatalf("produce first telemetry point: %v", err)
	}
	if _, _, err := produceTelemetry(second); err != nil {
		t.Fatalf("produce second telemetry point: %v", err)
	}

	runCtx, stop := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() { runDone <- consumer.Start(runCtx) }()
	got := make([]types.Distance, 0, 3)
	for len(got) < 2 {
		select {
		case distance := <-aggregated:
			got = append(got, distance)
		case <-ctx.Done():
			stop()
			t.Fatalf("timed out waiting for aggregator requests: received %d", len(got))
		}
	}
	// Replay the first record's exact bytes and signed original coordinates to
	// the separate topic. The consumer must restore the original aggregate ID.
	redriveKey := []byte(os.Getenv("FLEETTOLL_REDRIVE_KEY"))
	source := kafkaredrive.Source{
		Topic: topic, Partition: firstRecord.TopicPartition.Partition,
		Offset: int64(firstRecord.TopicPartition.Offset), TimestampUnixNano: firstTimestamp.UnixNano(),
	}
	headers, err := kafkaredrive.Headers(source, firstRecord.Key, firstRecord.Value, redriveKey)
	if err != nil {
		stop()
		t.Fatalf("sign source metadata: %v", err)
	}
	redriveTopic := topic + ".redrive"
	redriveDelivery := make(chan kafka.Event, 1)
	if err := producer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &redriveTopic, Partition: source.Partition},
		Key:            firstRecord.Key, Value: firstRecord.Value, Timestamp: firstRecord.Timestamp, Headers: headers,
	}, redriveDelivery); err != nil {
		stop()
		t.Fatalf("produce signed redrive: %v", err)
	}
	select {
	case event := <-redriveDelivery:
		message, ok := event.(*kafka.Message)
		if !ok || message.TopicPartition.Error != nil {
			stop()
			t.Fatalf("signed redrive delivery failed: %v", event)
		}
	case <-ctx.Done():
		stop()
		t.Fatal("timed out publishing signed redrive")
	}
	for len(got) < 3 {
		select {
		case distance := <-aggregated:
			got = append(got, distance)
		case <-ctx.Done():
			stop()
			t.Fatalf("timed out waiting for redrive aggregation: received %d", len(got))
		}
	}
	// The handler signals before the HTTP response is fully consumed by the
	// calculator. Allow the consumer to complete the response and commit both
	// offsets before cancellation exercises its graceful poll exit.
	time.Sleep(300 * time.Millisecond)
	stop()
	if err := <-runDone; err != nil {
		t.Fatalf("consumer stopped with error: %v", err)
	}
	if got[0].OBUID != first.OBUID || got[0].Value != 0 {
		t.Errorf("first aggregate = %+v, want OBU %d with zero initial distance", got[0], first.OBUID)
	}
	if got[1].OBUID != second.OBUID || got[1].Value < 111.19 || got[1].Value > 111.20 {
		t.Errorf("second aggregate = %+v, want about 111.195 km for OBU %d", got[1], second.OBUID)
	}
	if got[2].EventID != got[0].EventID || got[2].Unix != got[0].Unix {
		t.Errorf("redrive aggregate identity = %s/%d, want original %s/%d", got[2].EventID, got[2].Unix, got[0].EventID, got[0].Unix)
	}
}

func TestKafkaConsumerPublishesMalformedTelemetryToDLQ(t *testing.T) {
	brokers := os.Getenv("KAFKA_TEST_BROKERS")
	if brokers == "" {
		t.Skip("set KAFKA_TEST_BROKERS to run against a real Kafka broker")
	}
	t.Setenv("KAFKA_BROKERS", brokers)
	t.Setenv("FLEETTOLL_REDRIVE_KEY", "integration-redrive-key-0123456789")
	sourceTopic := fmt.Sprintf("fleettoll-dlq-source-%d", time.Now().UnixNano())
	dlqTopic := sourceTopic + ".dlq"
	redriveTopic := sourceTopic + ".redrive"
	groupID := sourceTopic + ".group"
	t.Setenv("KAFKA_CONSUMER_GROUP", groupID)
	t.Setenv("KAFKA_DLQ_TOPIC", dlqTopic)
	t.Setenv("KAFKA_REDRIVE_TOPIC", redriveTopic)

	admin, err := kafka.NewAdminClient(&kafka.ConfigMap{"bootstrap.servers": brokers})
	if err != nil {
		t.Fatalf("create Kafka admin client: %v", err)
	}
	defer admin.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	created, err := admin.CreateTopics(ctx, []kafka.TopicSpecification{
		{Topic: sourceTopic, NumPartitions: 1, ReplicationFactor: 1},
		{Topic: dlqTopic, NumPartitions: 1, ReplicationFactor: 1},
		{Topic: redriveTopic, NumPartitions: 1, ReplicationFactor: 1},
	})
	if err != nil {
		t.Fatalf("create Kafka test topics: %v", err)
	}
	for _, result := range created {
		if result.Error.Code() != kafka.ErrNoError {
			t.Fatalf("create topic %s: %v", result.Topic, result.Error)
		}
	}
	waitForKafkaTopicMetadata(t, ctx, admin, sourceTopic)
	waitForKafkaTopicMetadata(t, ctx, admin, dlqTopic)
	waitForKafkaTopicMetadata(t, ctx, admin, redriveTopic)
	defer func() {
		deleteCtx, deleteCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer deleteCancel()
		_, _ = admin.DeleteTopics(deleteCtx, []string{sourceTopic, dlqTopic, redriveTopic})
	}()

	consumer, err := NewKafkaConsumer(sourceTopic, NewCalculatorService(), &retryRecordingAggregator{})
	if err != nil {
		t.Fatalf("create distance consumer: %v", err)
	}
	producer, err := kafka.NewProducer(&kafka.ConfigMap{"bootstrap.servers": brokers})
	if err != nil {
		t.Fatalf("create source producer: %v", err)
	}
	defer producer.Close()
	badPayload := []byte(`{"obuID":`)
	delivery := make(chan kafka.Event, 1)
	if err := producer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &sourceTopic, Partition: kafka.PartitionAny},
		Key:            []byte("tenant-3:obu-71"),
		Value:          badPayload,
	}, delivery); err != nil {
		t.Fatalf("produce malformed source record: %v", err)
	}
	select {
	case event := <-delivery:
		if message, ok := event.(*kafka.Message); !ok || message.TopicPartition.Error != nil {
			t.Fatalf("source delivery failed: %v", event)
		}
	case <-ctx.Done():
		t.Fatal("timed out producing source record")
	}

	runCtx, stop := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() { runDone <- consumer.Start(runCtx) }()

	deadLetterConsumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": brokers,
		"group.id":          groupID + ".verify",
		"auto.offset.reset": "earliest",
	})
	if err != nil {
		stop()
		t.Fatalf("create DLQ verification consumer: %v", err)
	}
	defer deadLetterConsumer.Close()
	if err := deadLetterConsumer.SubscribeTopics([]string{dlqTopic}, nil); err != nil {
		stop()
		t.Fatalf("subscribe to DLQ: %v", err)
	}
	var deadLetter *kafka.Message
	for deadLetter == nil {
		select {
		case runErr := <-runDone:
			stop()
			t.Fatalf("consumer stopped before publishing dead-letter event: %v", runErr)
		default:
		}
		message, err := deadLetterConsumer.ReadMessage(500 * time.Millisecond)
		if err != nil {
			if kafkaErr, ok := err.(kafka.Error); ok && kafkaErr.Code() == kafka.ErrTimedOut {
				select {
				case <-ctx.Done():
					stop()
					t.Fatalf("timed out waiting for DLQ record: %v", ctx.Err())
				default:
					continue
				}
			}
			stop()
			t.Fatalf("read DLQ record: %v", err)
		}
		deadLetter = message
	}
	// A consumer may observe the appended DLQ record before the publisher sees
	// its delivery acknowledgment. Wait for the source offset commit to prove
	// the consumer completed the required publish-before-commit sequence.
	for {
		offsetResult, err := admin.ListConsumerGroupOffsets(ctx, []kafka.ConsumerGroupTopicPartitions{{
			Group: groupID,
			Partitions: []kafka.TopicPartition{{
				Topic: &sourceTopic, Partition: 0,
			}},
		}})
		if err == nil && len(offsetResult.ConsumerGroupsTopicPartitions) == 1 {
			partitions := offsetResult.ConsumerGroupsTopicPartitions[0].Partitions
			if len(partitions) == 1 && partitions[0].Error == nil && partitions[0].Offset >= kafka.Offset(1) {
				break
			}
		}
		select {
		case runErr := <-runDone:
			stop()
			t.Fatalf("consumer stopped before source offset commit: %v", runErr)
		case <-ctx.Done():
			stop()
			t.Fatalf("timed out waiting for source offset commit after DLQ delivery: %v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	stop()
	if err := <-runDone; err != nil {
		t.Fatalf("consumer stopped after cancellation: %v", err)
	}
	if string(deadLetter.Value) != string(badPayload) {
		t.Fatalf("DLQ payload = %q, want original bytes %q", deadLetter.Value, badPayload)
	}
	if string(deadLetter.Key) != "tenant-3:obu-71" {
		t.Fatalf("DLQ key = %q, want original key", deadLetter.Key)
	}
	gotHeaders := map[string]string{}
	for _, header := range deadLetter.Headers {
		gotHeaders[header.Key] = string(header.Value)
	}
	if gotHeaders["fleet-toll-source-topic"] != sourceTopic || gotHeaders["fleet-toll-source-partition"] != "0" || gotHeaders["fleet-toll-source-offset"] != "0" {
		t.Fatalf("DLQ source coordinates = %#v", gotHeaders)
	}
	if gotHeaders["fleet-toll-error"] == "" {
		t.Fatal("DLQ record did not include processing error metadata")
	}
}

func waitForKafkaTopicMetadata(t *testing.T, ctx context.Context, admin *kafka.AdminClient, topic string) {
	t.Helper()
	for {
		metadata, err := admin.GetMetadata(&topic, false, 1000)
		if err == nil {
			if topicMetadata, ok := metadata.Topics[topic]; ok && topicMetadata.Error.Code() == kafka.ErrNoError && len(topicMetadata.Partitions) > 0 {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for Kafka topic %q metadata: %v", topic, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

type recordingIntegrationAggregator struct {
	fleettollv1.UnimplementedAggregatorServiceServer
	aggregated chan<- types.Distance
}

func (s *recordingIntegrationAggregator) AggregateDistance(_ context.Context, request *fleettollv1.AggregateDistanceRequest) (*fleettollv1.AggregateDistanceResponse, error) {
	s.aggregated <- types.Distance{TenantID: types.LegacyTenantID, EventID: request.GetEventId(), OBUID: int(request.GetObuId()), Value: request.GetDistanceKm(), Unix: request.GetEventUnixNano()}
	return &fleettollv1.AggregateDistanceResponse{Accepted: true}, nil
}
