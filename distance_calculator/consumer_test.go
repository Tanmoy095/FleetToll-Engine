package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Tanmoy095/FleetToll-Engine/distance_calculator/client"
	"github.com/Tanmoy095/FleetToll-Engine/internal/kafkaredrive"
	"github.com/Tanmoy095/FleetToll-Engine/types"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type fakeKafkaConsumer struct {
	mu              sync.Mutex
	message         *kafka.Message
	readErrors      []error
	commits         int
	commitErr       error
	messageRead     chan struct{}
	closed          bool
	stopAfterCommit bool
}

func (f *fakeKafkaConsumer) ReadMessage(timeout time.Duration) (*kafka.Message, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.readErrors) > 0 {
		err := f.readErrors[0]
		f.readErrors = f.readErrors[1:]
		return nil, err
	}
	if f.message != nil {
		msg := f.message
		f.message = nil
		close(f.messageRead)
		return msg, nil
	}
	if f.stopAfterCommit && f.commits > 0 {
		return nil, kafka.NewError(kafka.ErrFatal, "test complete", false)
	}
	return nil, kafka.NewError(kafka.ErrTimedOut, "poll timeout", false)
}

func TestKafkaConsumerRetriesWhileTopicMetadataPropagates(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	reader := &fakeKafkaConsumer{
		message:         &kafka.Message{Value: []byte(`{"obuID":7,"lat":23.7,"long":90.4}`)},
		readErrors:      []error{kafka.NewError(kafka.ErrUnknownTopicOrPart, "topic metadata is propagating", false)},
		messageRead:     make(chan struct{}),
		stopAfterCommit: true,
	}
	consumer := newKafkaConsumerWithReader(reader, NewCalculatorService(), client.NewClient(server.URL))
	if err := consumer.run(context.Background()); err == nil || !strings.Contains(err.Error(), "test complete") {
		t.Fatalf("consumer run error = %v, want post-commit test stop", err)
	}
	reader.mu.Lock()
	defer reader.mu.Unlock()
	if reader.commits != 1 {
		t.Fatalf("commits = %d, want 1 after metadata retry and successful processing", reader.commits)
	}
}

func (f *fakeKafkaConsumer) CommitMessage(*kafka.Message) ([]kafka.TopicPartition, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.commits++
	return nil, f.commitErr
}

func (f *fakeKafkaConsumer) SubscribeTopics([]string, kafka.RebalanceCb) error { return nil }
func (f *fakeKafkaConsumer) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}

func TestKafkaConsumerCommitsOnlyAfterAggregationSucceeds(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	reader := &fakeKafkaConsumer{
		message:     &kafka.Message{Value: []byte(`{"obuID":7,"lat":23.7,"long":90.4}`)},
		messageRead: make(chan struct{}),
	}
	c := newKafkaConsumerWithReader(reader, NewCalculatorService(), client.NewClient(server.URL))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.run(ctx) }()

	select {
	case <-reader.messageRead:
	case <-time.After(time.Second):
		t.Fatal("consumer did not read the Kafka message")
	}
	deadline := time.Now().Add(time.Second)
	for {
		reader.mu.Lock()
		commits := reader.commits
		reader.mu.Unlock()
		if commits == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("message was not committed after successful aggregation")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run returned error after cancellation: %v", err)
	}
}

func TestKafkaConsumerDoesNotCommitWhenAggregationFails(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer server.Close()

	reader := &fakeKafkaConsumer{
		message:     &kafka.Message{Value: []byte(`{"obuID":7,"lat":23.7,"long":90.4}`)},
		messageRead: make(chan struct{}),
	}
	c := newKafkaConsumerWithReader(reader, NewCalculatorService(), client.NewClient(server.URL))
	if err := c.run(context.Background()); err == nil {
		t.Fatal("expected downstream aggregation error")
	}
	reader.mu.Lock()
	commits := reader.commits
	reader.mu.Unlock()
	if commits != 0 {
		t.Fatalf("commits = %d, want 0 after aggregation failure", commits)
	}
}

func TestKafkaConsumerDoesNotCommitMalformedTelemetry(t *testing.T) {
	reader := &fakeKafkaConsumer{
		message:     &kafka.Message{Value: []byte(`{"obuID":`)},
		messageRead: make(chan struct{}),
	}
	c := newKafkaConsumerWithReader(reader, NewCalculatorService(), client.NewClient("http://127.0.0.1:1"))
	if err := c.run(context.Background()); err == nil {
		t.Fatal("expected malformed telemetry error")
	}
	reader.mu.Lock()
	commits := reader.commits
	reader.mu.Unlock()
	if commits != 0 {
		t.Fatalf("commits = %d, want 0 for malformed telemetry", commits)
	}
}

func TestKafkaConsumerStopsWhenOffsetCommitFails(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	reader := &fakeKafkaConsumer{
		message:     &kafka.Message{Value: []byte(`{"obuID":7,"lat":23.7,"long":90.4}`)},
		messageRead: make(chan struct{}),
		commitErr:   errors.New("coordinator unavailable"),
	}
	c := newKafkaConsumerWithReader(reader, NewCalculatorService(), client.NewClient(server.URL))
	if err := c.run(context.Background()); err == nil {
		t.Fatal("expected offset commit error")
	}
	reader.mu.Lock()
	commits := reader.commits
	reader.mu.Unlock()
	if commits != 1 {
		t.Fatalf("commit attempts = %d, want 1", commits)
	}
}

func TestKafkaConsumerStartClosesReaderAfterCancellation(t *testing.T) {
	reader := &fakeKafkaConsumer{messageRead: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c := newKafkaConsumerWithReader(reader, NewCalculatorService(), client.NewClient("http://127.0.0.1:1"))
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start returned error after cancellation: %v", err)
	}
	reader.mu.Lock()
	closed := reader.closed
	reader.mu.Unlock()
	if !closed {
		t.Fatal("consumer reader was not closed by Start")
	}
}

type recordingDeadLetterPublisher struct {
	mu       sync.Mutex
	messages []*kafka.Message
	errors   []string
	err      error
	called   chan struct{}
}

func (p *recordingDeadLetterPublisher) Publish(_ context.Context, message *kafka.Message, cause error) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.messages = append(p.messages, message)
	p.errors = append(p.errors, cause.Error())
	if p.called != nil {
		select {
		case p.called <- struct{}{}:
		default:
		}
	}
	return p.err
}

func TestKafkaConsumerQuarantinesMalformedRecordBeforeCommit(t *testing.T) {
	reader := &fakeKafkaConsumer{
		message:         &kafka.Message{Value: []byte(`{"obuID":`), TopicPartition: kafka.TopicPartition{Topic: stringPointer("obudata"), Partition: 2, Offset: 17}},
		messageRead:     make(chan struct{}),
		stopAfterCommit: true,
	}
	dlq := &recordingDeadLetterPublisher{}
	c := newKafkaConsumerWithReader(reader, NewCalculatorService(), client.NewClient("http://127.0.0.1:1"), dlq)
	if err := c.run(context.Background()); err == nil {
		t.Fatal("expected consumer to stop after quarantining one record")
	}
	reader.mu.Lock()
	commits := reader.commits
	reader.mu.Unlock()
	if commits != 1 {
		t.Fatalf("commits = %d, want 1 after successful DLQ publication", commits)
	}
	if len(dlq.messages) != 1 || len(dlq.errors) != 1 {
		t.Fatalf("DLQ calls = %d, want exactly one", len(dlq.messages))
	}
	if got := string(dlq.messages[0].Value); got != `{"obuID":` {
		t.Fatalf("DLQ payload = %q, want original bytes", got)
	}
}

func TestKafkaConsumerDoesNotCommitWhenDeadLetterPublishFails(t *testing.T) {
	reader := &fakeKafkaConsumer{
		message:     &kafka.Message{Value: []byte(`{"obuID":`)},
		messageRead: make(chan struct{}),
	}
	dlq := &recordingDeadLetterPublisher{err: errors.New("broker unavailable")}
	c := newKafkaConsumerWithReader(reader, NewCalculatorService(), client.NewClient("http://127.0.0.1:1"), dlq)
	if err := c.run(context.Background()); err == nil {
		t.Fatal("expected DLQ publish error")
	}
	reader.mu.Lock()
	commits := reader.commits
	reader.mu.Unlock()
	if commits != 0 {
		t.Fatalf("commits = %d, want 0 when DLQ publication fails", commits)
	}
}

type retryRecordingAggregator struct {
	calls    int
	failures int
	requests []types.Distance
}

type eventTimeRecordingCalculator struct {
	eventID   string
	eventUnix int64
}

func (c *eventTimeRecordingCalculator) CalculateDistance(types.OBUData) (float64, error) {
	return 0, nil
}
func (c *eventTimeRecordingCalculator) CalculateEventAt(_ context.Context, eventID string, _ types.OBUData, eventUnix int64) (float64, error) {
	c.eventID, c.eventUnix = eventID, eventUnix
	return 0, nil
}

func (a *retryRecordingAggregator) AggregateInvoiceContext(_ context.Context, distance types.Distance) error {
	a.calls++
	a.requests = append(a.requests, distance)
	if a.calls <= a.failures {
		return errors.New("temporary aggregator failure")
	}
	return nil
}

func TestKafkaConsumerRetriesAggregationWithStableEvent(t *testing.T) {
	aggregator := &retryRecordingAggregator{failures: 2}
	consumer := newKafkaConsumerWithReader(&fakeKafkaConsumer{}, NewCalculatorService(), aggregator)
	message := &kafka.Message{
		Value:          []byte(`{"tenantID":3,"obuID":71,"lat":0,"long":1}`),
		TopicPartition: kafka.TopicPartition{Topic: stringPointer("obudata"), Partition: 4, Offset: 29},
	}
	if err := consumer.processMessage(context.Background(), message); err != nil {
		t.Fatalf("processMessage returned error after retry succeeded: %v", err)
	}
	if aggregator.calls != 3 {
		t.Fatalf("aggregation calls = %d, want 3", aggregator.calls)
	}
	for _, request := range aggregator.requests {
		if request.TenantID != 3 || request.EventID != "obudata:4:29" || request.OBUID != 71 {
			t.Errorf("retry changed event identity or scope: %+v", request)
		}
	}
	for i := 1; i < len(aggregator.requests); i++ {
		if aggregator.requests[i] != aggregator.requests[0] {
			t.Fatalf("retry payload %d differs: got %+v, want %+v", i, aggregator.requests[i], aggregator.requests[0])
		}
	}
}

func TestKafkaConsumerUsesStableSourceTimestampForReplay(t *testing.T) {
	aggregator := &retryRecordingAggregator{}
	consumer := newKafkaConsumerWithReader(&fakeKafkaConsumer{}, NewCalculatorService(), aggregator)
	sourceTime := time.Date(2026, 12, 10, 12, 30, 0, 0, time.UTC)
	message := &kafka.Message{
		Value:          []byte(`{"tenantID":3,"obuID":71,"lat":0,"long":1}`),
		Timestamp:      sourceTime,
		TopicPartition: kafka.TopicPartition{Topic: stringPointer("obudata"), Partition: 4, Offset: 30},
	}
	if err := consumer.processMessage(context.Background(), message); err != nil {
		t.Fatalf("first processMessage: %v", err)
	}
	if err := consumer.processMessage(context.Background(), message); err != nil {
		t.Fatalf("replayed processMessage: %v", err)
	}
	if len(aggregator.requests) != 2 || aggregator.requests[0] != aggregator.requests[1] {
		t.Fatalf("replayed aggregate requests differ: %+v", aggregator.requests)
	}
	if got := aggregator.requests[0].Unix; got != sourceTime.UnixNano() {
		t.Fatalf("event timestamp = %d, want Kafka source timestamp %d", got, sourceTime.UnixNano())
	}
	if aggregator.requests[0].Latitude != 0 || aggregator.requests[0].Longitude != 1 {
		t.Fatalf("location was not forwarded to aggregator: %+v", aggregator.requests[0])
	}
}

func TestKafkaConsumerRestoresSignedRedriveIdentityAndTimestamp(t *testing.T) {
	key := strings.Repeat("r", kafkaredrive.MinSigningKeyBytes)
	t.Setenv("FLEETTOLL_REDRIVE_KEY", key)
	payload := []byte(`{"tenantID":3,"obuID":71,"lat":0,"long":1}`)
	messageKey := []byte("3:71")
	source := kafkaredrive.Source{Topic: "obudata", Partition: 4, Offset: 29, TimestampUnixNano: time.Date(2026, 12, 10, 12, 30, 0, 0, time.UTC).UnixNano()}
	headers, err := kafkaredrive.Headers(source, messageKey, payload, []byte(key))
	if err != nil {
		t.Fatal(err)
	}
	aggregator := &retryRecordingAggregator{}
	consumer := newKafkaConsumerWithReader(&fakeKafkaConsumer{}, NewCalculatorService(), aggregator)
	consumer.inputTopic = "obudata"
	consumer.redriveTopic = "obudata.redrive"
	message := &kafka.Message{
		Key: messageKey, Value: payload, Headers: headers,
		TopicPartition: kafka.TopicPartition{Topic: stringPointer("obudata.redrive"), Partition: 4, Offset: 2},
	}
	if err := consumer.processMessage(context.Background(), message); err != nil {
		t.Fatalf("process signed redrive: %v", err)
	}
	if got := aggregator.requests[0]; got.EventID != source.EventID() || got.Unix != source.TimestampUnixNano {
		t.Fatalf("redrive aggregate request = %+v, want event %s at %d", got, source.EventID(), source.TimestampUnixNano)
	}

	aggregator.requests = nil
	message.Value = append([]byte(nil), payload...)
	message.Value[len(message.Value)-2] ^= 1
	if err := consumer.processMessage(context.Background(), message); err == nil {
		t.Fatal("accepted a redrive record after payload tampering")
	}
	if len(aggregator.requests) != 0 {
		t.Fatal("aggregator called for tampered redrive event")
	}
}

func TestKafkaConsumerPassesStableEventTimeToDurableCalculator(t *testing.T) {
	key := strings.Repeat("t", kafkaredrive.MinSigningKeyBytes)
	t.Setenv("FLEETTOLL_REDRIVE_KEY", key)
	payload := []byte(`{"tenantID":3,"obuID":71,"lat":0,"long":1}`)
	messageKey := []byte("3:71")
	source := kafkaredrive.Source{Topic: "obudata", Partition: 2, Offset: 42, TimestampUnixNano: time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC).UnixNano()}
	headers, err := kafkaredrive.Headers(source, messageKey, payload, []byte(key))
	if err != nil {
		t.Fatal(err)
	}
	calculator := &eventTimeRecordingCalculator{}
	consumer := newKafkaConsumerWithReader(&fakeKafkaConsumer{}, calculator, &retryRecordingAggregator{})
	consumer.inputTopic = "obudata"
	consumer.redriveTopic = "obudata.redrive"
	message := &kafka.Message{Key: messageKey, Value: payload, Headers: headers, TopicPartition: kafka.TopicPartition{Topic: stringPointer("obudata.redrive"), Partition: 0, Offset: 1}}
	if err := consumer.processMessage(context.Background(), message); err != nil {
		t.Fatal(err)
	}
	if calculator.eventID != source.EventID() || calculator.eventUnix != source.TimestampUnixNano {
		t.Fatalf("durable calculation got event %q at %d, want %q at %d", calculator.eventID, calculator.eventUnix, source.EventID(), source.TimestampUnixNano)
	}
}

func TestKafkaConsumerQuarantinesAfterBoundedAggregationRetries(t *testing.T) {
	aggregator := &retryRecordingAggregator{failures: maxAggregateAttempts}
	reader := &fakeKafkaConsumer{
		message:         &kafka.Message{Value: []byte(`{"tenantID":3,"obuID":71,"lat":0,"long":1}`), TopicPartition: kafka.TopicPartition{Topic: stringPointer("obudata"), Partition: 4, Offset: 29}},
		messageRead:     make(chan struct{}),
		stopAfterCommit: true,
	}
	dlq := &recordingDeadLetterPublisher{}
	consumer := newKafkaConsumerWithReader(reader, NewCalculatorService(), aggregator, dlq)
	if err := consumer.run(context.Background()); err == nil {
		t.Fatal("expected fake reader to stop the consumer after one quarantined record")
	}
	if aggregator.calls != maxAggregateAttempts {
		t.Fatalf("aggregation attempts = %d, want %d", aggregator.calls, maxAggregateAttempts)
	}
	reader.mu.Lock()
	commits := reader.commits
	reader.mu.Unlock()
	if commits != 1 {
		t.Fatalf("commits = %d, want 1 after DLQ publication", commits)
	}
	if len(dlq.messages) != 1 || !strings.Contains(dlq.errors[0], "after 3 attempts") {
		t.Fatalf("DLQ messages/errors = %d/%v, want one bounded-retry failure", len(dlq.messages), dlq.errors)
	}
}

func stringPointer(value string) *string { return &value }
