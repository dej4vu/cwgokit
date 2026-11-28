package kq

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dej4vu/cwgokit/queue/kq/internal"
	"github.com/dej4vu/cwgokit/queue/kq/message"

	"github.com/bytedance/sonic"
	"github.com/segmentio/kafka-go"
)

func TestNewDlqMessage_PreservesMetadata(t *testing.T) {
	now := time.Now()
	src := buildTestKafkaMessage("src-topic", 2, 42, "biz-key", `{"x":1}`, now)
	src.Headers = []kafka.Header{{Key: "trace-id", Value: []byte("abc")}}
	consumeErr := "handler boom"

	env := newDlqMessage(src, 3, testErr(consumeErr), "src-group")
	if env.Topic != "src-topic" || env.Partition != 2 || env.Offset != 42 {
		t.Errorf("envelope source identity = %s/%d/%d, want src-topic/2/42", env.Topic, env.Partition, env.Offset)
	}
	if env.Version != DlqVersion {
		t.Errorf("Version = %d, want %d", env.Version, DlqVersion)
	}
	if env.Group != "src-group" {
		t.Errorf("Group = %q, want src-group", env.Group)
	}
	if len(env.Headers) != 1 || env.Headers[0].Key != "trace-id" || string(env.Headers[0].Value) != "abc" {
		t.Errorf("Headers = %+v, want the original trace-id header", env.Headers)
	}
	if string(env.Key) != "biz-key" {
		t.Errorf("Key = %q, want biz-key", env.Key)
	}
	if string(env.Value) != `{"x":1}` {
		t.Errorf("Value = %q", env.Value)
	}
	if !env.Timestamp.Equal(now) {
		t.Errorf("Timestamp = %v, want %v", env.Timestamp, now)
	}
	if env.Retries != 3 {
		t.Errorf("Retries = %d, want 3", env.Retries)
	}
	if env.Error != consumeErr {
		t.Errorf("Error = %q, want %q", env.Error, consumeErr)
	}
	if env.DlqTime.IsZero() {
		t.Error("DlqTime should be set")
	}
}

func TestBuildDlqRecord_HeadersAndRoundTrip(t *testing.T) {
	env := &DlqMessage{
		Version:   DlqVersion,
		Topic:     "src-topic",
		Partition: 0,
		Offset:    7,
		Group:     "src-group",
		Key:       []byte("k1"),
		Value:     []byte("payload"),
		Headers:   []DlqHeader{{Key: "trace-id", Value: []byte{0x00, 0xff}}},
		Timestamp: time.Unix(1700000000, 0),
		Retries:   2,
		Error:     "boom",
		DlqTime:   time.Now(),
	}

	rec, err := buildDlqRecord(env, "src-group")
	if err != nil {
		t.Fatalf("buildDlqRecord: %v", err)
	}
	if string(rec.Key) != "k1" {
		t.Errorf("record Key = %q, want k1 (original key preserved)", rec.Key)
	}

	// headers 便于不反序列化信封即可初筛
	headers := map[string]string{}
	for _, h := range rec.Headers {
		headers[h.Key] = string(h.Value)
	}
	if headers[HeaderDlq] != "true" {
		t.Errorf("header %s = %q, want true", HeaderDlq, headers[HeaderDlq])
	}
	if headers[HeaderSrcTopic] != "src-topic" {
		t.Errorf("header %s = %q", HeaderSrcTopic, headers[HeaderSrcTopic])
	}
	if headers[HeaderSrcGroup] != "src-group" {
		t.Errorf("header %s = %q", HeaderSrcGroup, headers[HeaderSrcGroup])
	}
	if headers[HeaderError] != "boom" {
		t.Errorf("header %s = %q", HeaderError, headers[HeaderError])
	}
	if headers[HeaderRetries] != "2" {
		t.Errorf("header %s = %q", HeaderRetries, headers[HeaderRetries])
	}
	if headers[HeaderDlqVersion] != "2" {
		t.Errorf("header %s = %q, want 2", HeaderDlqVersion, headers[HeaderDlqVersion])
	}

	// 信封 value 可无损还原
	var got DlqMessage
	if err := sonic.Unmarshal(rec.Value, &got); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}
	if got.Topic != env.Topic || got.Offset != env.Offset || got.Retries != env.Retries || got.Error != env.Error {
		t.Errorf("round-trip mismatch: %+v", got)
	}
	if string(got.Key) != "k1" || string(got.Value) != "payload" {
		t.Errorf("round-trip key/value mismatch: %q/%q", got.Key, got.Value)
	}
	if got.Version != DlqVersion || got.Group != "src-group" {
		t.Errorf("round-trip envelope metadata = version %d group %q", got.Version, got.Group)
	}
	if len(got.Headers) != 1 || got.Headers[0].Key != "trace-id" || !bytes.Equal(got.Headers[0].Value, []byte{0x00, 0xff}) {
		t.Errorf("round-trip headers = %+v, want trace-id binary value preserved", got.Headers)
	}
}

func TestDlqMessage_V1EnvelopeCompatibility(t *testing.T) {
	const v1 = `{"topic":"src-topic","partition":1,"offset":9,"key":"azE=","value":"cGF5bG9hZA==","timestamp":"2026-11-27T00:00:00Z","retries":2,"error":"boom","dlq_time":"2026-11-27T00:00:01Z"}`
	var env DlqMessage
	if err := sonic.Unmarshal([]byte(v1), &env); err != nil {
		t.Fatalf("unmarshal v1 envelope: %v", err)
	}
	if env.Version != 0 {
		t.Errorf("Version = %d, want 0 for a v1 envelope", env.Version)
	}
	if env.Group != "" || env.Headers != nil {
		t.Errorf("v1 envelope got group=%q headers=%+v, want empty", env.Group, env.Headers)
	}
	if env.Topic != "src-topic" || env.Offset != 9 || string(env.Value) != "payload" {
		t.Errorf("v1 envelope fields not preserved: %+v", env)
	}
}

func TestNewQueue_DlqDisabledByDefault(t *testing.T) {
	q := newTestQueue(t, ConsumerConfig{}, newFakeReader(), failHandler{})
	defer q.Stop()
	if q.dlq != nil {
		t.Error("dlq writer should be nil when DlqTopic is empty")
	}
}

func TestNewQueue_DlqEnabled(t *testing.T) {
	// newQueueWithReader 不构造真实 writer(不连 broker),用注入的 publisher 验证接线。
	injected := &fakeDlq{}
	q, err := newQueueWithReader(testConsumerCfg("src.dlq"), failHandler{}, newFakeReader(), WithDlqPublisher(injected))
	if err != nil {
		t.Fatalf("newQueueWithReader: %v", err)
	}
	defer q.Stop()
	if q.dlq != injected {
		t.Fatal("dlq publisher should be wired when DlqTopic is set")
	}
}

func TestNewDlqWriter_Config(t *testing.T) {
	w := newDlqWriter(testConsumerCfg("src.dlq"))
	defer w.Close()
	if w.writer.Topic != "src.dlq" {
		t.Errorf("dlq writer topic = %q, want src.dlq", w.writer.Topic)
	}
	// P0-3: DLQ 的"先落 DLQ 再提交 offset"依赖 broker ack,否则死信可能静默丢失。
	if got := w.writer.RequiredAcks; got != kafka.RequireAll {
		t.Errorf("dlq writer RequiredAcks = %d, want RequireAll(%d)", got, kafka.RequireAll)
	}
	if w.writer.Async {
		t.Error("dlq writer Async = true, want false")
	}
}

// P0-1: handler panic 不能终止消费循环。panic 应被转成 error,
// 走正常的重试 → DLQ 路径。
func TestHandleWithRetry_PanicBecomesError(t *testing.T) {
	calls := 0
	h := handlerFunc(func(_ context.Context, _ message.Message) error {
		calls++
		panic("poison message")
	})
	cfg := testConsumerCfg("")
	cfg.MaxRetries, cfg.RetryBackoff = 2, time.Millisecond
	q := newTestQueue(t, cfg, newFakeReader(), h)
	defer q.Stop()

	src := buildTestKafkaMessage("t", 0, 1, "k", "v", time.Now())
	attempts, err := q.handleWithRetry(context.Background(), src)
	if err == nil {
		t.Fatal("expected error from a panicking handler, got nil")
	}
	if attempts != 3 {
		t.Errorf("attempts = %d, want 3", attempts)
	}
	if !errors.Is(err, internal.ErrHandlerPanic) {
		t.Errorf("error = %v, want it to wrap ErrHandlerPanic", err)
	}
	if !strings.Contains(err.Error(), "poison message") {
		t.Errorf("error should carry the panic value, got: %v", err)
	}
	if calls != 3 {
		t.Errorf("handler calls = %d, want 3 (1 attempt + 2 retries)", calls)
	}
}

func TestHandleWithRetry_Exhausted(t *testing.T) {
	cfg := testConsumerCfg("")
	cfg.MaxRetries, cfg.RetryBackoff = 2, time.Millisecond
	q := newTestQueue(t, cfg, newFakeReader(), failHandler{})
	defer q.Stop()

	src := buildTestKafkaMessage("t", 0, 1, "k", "v", time.Now())
	if _, err := q.handleWithRetry(context.Background(), src); err == nil {
		t.Error("expected error after retries exhausted")
	}
}

func TestHandleWithRetry_SucceedsOnAttempt(t *testing.T) {
	h := &flakyHandler{failTimes: 2}
	cfg := testConsumerCfg("")
	cfg.MaxRetries, cfg.RetryBackoff = 5, time.Millisecond
	q := newTestQueue(t, cfg, newFakeReader(), h)
	defer q.Stop()

	src := buildTestKafkaMessage("t", 0, 1, "k", "v", time.Now())
	attempts, err := q.handleWithRetry(context.Background(), src)
	if err != nil {
		t.Fatalf("handleWithRetry: %v", err)
	}
	if attempts != 3 {
		t.Errorf("attempts = %d, want 3", attempts)
	}
	if h.calls != 3 {
		t.Errorf("handler calls = %d, want 3 (fail twice then succeed)", h.calls)
	}
}

func TestHandleWithRetry_ZeroRetries(t *testing.T) {
	var calls int
	h := handlerFunc(func(_ context.Context, _ message.Message) error {
		calls++
		return testErr("boom")
	})
	q := newTestQueue(t, testConsumerCfg(""), newFakeReader(), h)
	defer q.Stop()

	src := buildTestKafkaMessage("t", 0, 1, "k", "v", time.Now())
	if _, err := q.handleWithRetry(context.Background(), src); err == nil {
		t.Error("expected error")
	}
	if calls != 1 {
		t.Errorf("handler calls = %d, want 1 (MaxRetries=0)", calls)
	}
}

// ---- 测试辅助 ----

type testErr string

func (e testErr) Error() string { return string(e) }

type failHandler struct{}

func (failHandler) Handle(_ context.Context, _ message.Message) error { return testErr("always fail") }

type handlerFunc func(ctx context.Context, msg message.Message) error

func (f handlerFunc) Handle(ctx context.Context, msg message.Message) error { return f(ctx, msg) }

// flakyHandler 前 failTimes 次失败,之后成功
type flakyHandler struct {
	failTimes int
	calls     int
}

func (h *flakyHandler) Handle(_ context.Context, _ message.Message) error {
	h.calls++
	if h.calls <= h.failTimes {
		return testErr("transient failure")
	}
	return nil
}

func testConsumerCfg(dlqTopic string) ConsumerConfig {
	return ConsumerConfig{
		Brokers:  []string{"localhost:9092"},
		Group:    "test-group",
		Topic:    "test-topic",
		DlqTopic: dlqTopic,
	}
}

func buildTestKafkaMessage(topic string, partition int, offset int64, key, value string, ts time.Time) *kafka.Message {
	return &kafka.Message{
		Topic:     topic,
		Partition: partition,
		Offset:    offset,
		Key:       []byte(key),
		Value:     []byte(value),
		Time:      ts,
	}
}
