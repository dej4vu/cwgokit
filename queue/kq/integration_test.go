// 集成测试:需要本地 Kafka(brokers 见 testBrokers)。
// broker 不可达时自动 skip,不影响 make test mod=common。
package kq_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dej4vu/cwgokit/queue/kq"
	"github.com/dej4vu/cwgokit/queue/kq/handler"
	"github.com/dej4vu/cwgokit/queue/kq/message"

	"github.com/bytedance/sonic"
	"github.com/segmentio/kafka-go"
)

const (
	defaultTestBrokers = "localhost:9092"
)

// testBrokers 可用环境变量 KQ_TEST_BROKERS 覆盖,便于对接非默认端口的本地 broker。
var testBrokers = envOr("KQ_TEST_BROKERS", defaultTestBrokers)

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

// requireBroker 探测 broker,不可达时 skip 整个用例
func requireBroker(t *testing.T) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", testBrokers, 2*time.Second)
	if err != nil {
		t.Skipf("kafka broker %s unreachable, skip integration test: %v", testBrokers, err)
	}
	_ = conn.Close()
}

// waitForCondition 轮询直到 cond 成立或超时。
// 固定 sleep 不可靠:consumer group join 的耗时随环境变化,等短了误报、等长了浪费时间。
func waitForCondition(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, what)
}

// createTestTopics 显式创建测试 topic(本地 broker 可能关闭 auto.create.topics)
func createTestTopics(t *testing.T, topics ...string) {
	t.Helper()
	addr := kafka.TCP(testBrokers)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	cfgs := make([]kafka.TopicConfig, 0, len(topics))
	for _, tp := range topics {
		cfgs = append(cfgs, kafka.TopicConfig{Topic: tp, NumPartitions: 1, ReplicationFactor: 1})
	}
	res, err := (&kafka.Client{Addr: addr}).CreateTopics(ctx, &kafka.CreateTopicsRequest{Addr: addr, Topics: cfgs})
	if err != nil {
		t.Fatalf("create test topics %v: %v", topics, err)
	}
	for tp, err := range res.Errors {
		if err != nil && !errors.Is(err, kafka.TopicAlreadyExists) {
			t.Fatalf("create test topic %s: %v", tp, err)
		}
	}
}

// uniqueTopic 每次运行生成独立 topic/group,避免历史 offset 与消息干扰断言
func uniqueTopic(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
}

// TestPusherBasic 测试基本的 Pusher 功能
func TestPusherBasic(t *testing.T) {
	requireBroker(t)
	topic := uniqueTopic("kq-push-basic")
	createTestTopics(t, topic)
	pusher := kq.NewPusher(kq.ProducerConfig{
		Brokers:                []string{testBrokers},
		Topic:                  topic,
		AllowAutoTopicCreation: true,
	})
	defer pusher.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 发送多条消息
	for i := 0; i < 10; i++ {
		msg := fmt.Sprintf(`{"id": %d, "timestamp": "%s"}`, i, time.Now().Format(time.RFC3339))
		if err := pusher.Push(ctx, msg); err != nil {
			t.Fatalf("Failed to push message %d: %v", i, err)
		}
	}

	t.Log("Successfully sent 10 messages")
}

// TestPusherWithKey 测试带 Key 的消息发送
func TestPusherWithKey(t *testing.T) {
	requireBroker(t)
	topic := uniqueTopic("kq-push-key")
	createTestTopics(t, topic)
	pusher := kq.NewPusher(kq.ProducerConfig{
		Brokers:                []string{testBrokers},
		Topic:                  topic,
		AllowAutoTopicCreation: true,
	})
	defer pusher.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for i := 0; i < 5; i++ {
		key := int64(time.Now().UnixNano())
		msg := fmt.Sprintf(`{"key_test": %d}`, i)
		if err := pusher.PushWithKey(ctx, key, msg); err != nil {
			t.Fatalf("Failed to push message with key: %v", err)
		}
	}

	t.Log("Successfully sent 5 messages with keys")
}

// TestPusherWithHeaders 测试带 Headers 的消息发送
func TestPusherWithHeaders(t *testing.T) {
	requireBroker(t)
	topic := uniqueTopic("kq-push-headers")
	createTestTopics(t, topic)
	pusher := kq.NewPusher(kq.ProducerConfig{
		Brokers:                []string{testBrokers},
		Topic:                  topic,
		AllowAutoTopicCreation: true,
	})
	defer pusher.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	headers := map[string]string{
		"trace-id": "test-trace-123",
		"source":   "kq-test",
	}

	if err := pusher.PushWithHeaders(ctx, "test-key", `{"headers_test": true}`, headers); err != nil {
		t.Fatalf("Failed to push message with headers: %v", err)
	}

	t.Log("Successfully sent message with headers")
}

// TestQueueBasic 测试基本的 Queue 消费功能
func TestQueueBasic(t *testing.T) {
	requireBroker(t)
	topic := uniqueTopic("kq-consume")
	createTestTopics(t, topic)
	pusher := kq.NewPusher(kq.ProducerConfig{
		Brokers:                []string{testBrokers},
		Topic:                  topic,
		AllowAutoTopicCreation: true,
	})
	defer pusher.Close()

	ctx := context.Background()
	for i := 0; i < 5; i++ {
		msg := fmt.Sprintf(`{"consume_test": %d, "time": "%s"}`, i, time.Now().Format(time.RFC3339Nano))
		if err := pusher.Push(ctx, msg); err != nil {
			t.Fatalf("Failed to push test message: %v", err)
		}
	}

	var receivedCount int64
	var mu sync.Mutex

	h := handler.HandlerFunc(func(ctx context.Context, msg message.Message) error {
		atomic.AddInt64(&receivedCount, 1)
		mu.Lock()
		mu.Unlock()
		t.Logf("Received message: %s", string(msg.Value()))
		return nil
	})

	queue, err := kq.NewQueue(kq.ConsumerConfig{
		Brokers: []string{testBrokers},
		Group:   uniqueTopic("kq-consume-group"),
		Topic:   topic,
		Offset:  kq.OffsetFirst, // 独立 topic + 全新 group,从头消费无竞态
	}, h)
	if err != nil {
		t.Fatalf("Failed to create queue: %v", err)
	}
	defer queue.Stop()

	go queue.Start()
	waitForCondition(t, "5 messages consumed", 30*time.Second, func() bool {
		return atomic.LoadInt64(&receivedCount) >= 5
	})

	count := atomic.LoadInt64(&receivedCount)
	t.Logf("Received %d messages", count)
}

// TestWithErrorHandler 测试错误处理回调(未启用 DLQ)
func TestWithErrorHandler(t *testing.T) {
	requireBroker(t)
	topic := uniqueTopic("kq-error")
	createTestTopics(t, topic)

	var errorCount int64
	h := handler.HandlerFunc(func(ctx context.Context, msg message.Message) error {
		return fmt.Errorf("simulated error for testing")
	})

	queue, err := kq.NewQueue(kq.ConsumerConfig{
		Brokers: []string{testBrokers},
		Group:   uniqueTopic("kq-error-group"),
		Topic:   topic,
		Offset:  kq.OffsetFirst,
	}, h, kq.WithErrorHandler(func(ctx context.Context, msg message.Message, err error) {
		atomic.AddInt64(&errorCount, 1)
		t.Logf("Error handled: %v, message: %s", err, string(msg.Value()))
	}))
	if err != nil {
		t.Fatalf("Failed to create queue: %v", err)
	}
	defer queue.Stop()

	go queue.Start()

	pusher := kq.NewPusher(kq.ProducerConfig{
		Brokers:                []string{testBrokers},
		Topic:                  topic,
		AllowAutoTopicCreation: true,
	})
	if err := pusher.Push(context.Background(), `{"error_test": true}`); err != nil {
		t.Fatalf("Failed to push message: %v", err)
	}
	pusher.Close()

	waitForCondition(t, "error handler called", 30*time.Second, func() bool {
		return atomic.LoadInt64(&errorCount) > 0
	})
}

// TestDeadLetterQueue DLQ 端到端:poison 消息重试耗尽后进 DLQ topic,
// 信封元数据与错误 headers 完整。对齐 franz-go examples/dlq 模式。
func TestDeadLetterQueue(t *testing.T) {
	requireBroker(t)
	topic := uniqueTopic("kq-dlq-src")
	dlqTopic := uniqueTopic("kq-dlq-sink")
	createTestTopics(t, topic, dlqTopic)

	h := handler.HandlerFunc(func(ctx context.Context, msg message.Message) error {
		return fmt.Errorf("poison message: %s", string(msg.Value()))
	})

	queue, err := kq.NewQueue(kq.ConsumerConfig{
		Brokers:      []string{testBrokers},
		Group:        uniqueTopic("kq-dlq-group"),
		Topic:        topic,
		Offset:       kq.OffsetFirst,
		DlqTopic:     dlqTopic,
		MaxRetries:   1,
		RetryBackoff: 100 * time.Millisecond,
	}, h)
	if err != nil {
		t.Fatalf("Failed to create queue: %v", err)
	}
	defer queue.Stop()

	go queue.Start()

	// 发送一条 poison 消息(带业务 key)
	srcKey := "poison-key-1"
	srcValue := `{"dlq_e2e": true}`
	pusher := kq.NewPusher(kq.ProducerConfig{
		Brokers:                []string{testBrokers},
		Topic:                  topic,
		AllowAutoTopicCreation: true,
	})
	if err := pusher.PushWithHeaders(context.Background(), srcKey, srcValue, map[string]string{"trace-id": "t-1"}); err != nil {
		t.Fatalf("Failed to push poison message: %v", err)
	}
	pusher.Close()

	// 用独立 Reader 从 DLQ topic 拉取,校验信封与 headers
	dlqReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     []string{testBrokers},
		GroupID:     uniqueTopic("kq-dlq-reader"),
		Topic:       dlqTopic,
		StartOffset: kafka.FirstOffset,
		MinBytes:    1,
		MaxBytes:    1 << 20,
	})
	defer dlqReader.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	rec, err := dlqReader.FetchMessage(ctx)
	if err != nil {
		t.Fatalf("no dlq message received within timeout: %v", err)
	}

	headers := map[string]string{}
	for _, hdr := range rec.Headers {
		headers[hdr.Key] = string(hdr.Value)
	}
	if headers[kq.HeaderDlq] != "true" {
		t.Errorf("header %s = %q, want true", kq.HeaderDlq, headers[kq.HeaderDlq])
	}
	if headers[kq.HeaderSrcTopic] != topic {
		t.Errorf("header %s = %q, want %q", kq.HeaderSrcTopic, headers[kq.HeaderSrcTopic], topic)
	}
	if headers[kq.HeaderError] == "" {
		t.Errorf("header %s should carry the consume error", kq.HeaderError)
	}
	if headers[kq.HeaderRetries] != "1" {
		t.Errorf("header %s = %q, want 1", kq.HeaderRetries, headers[kq.HeaderRetries])
	}
	if string(rec.Key) != srcKey {
		t.Errorf("dlq record key = %q, want original key %q", rec.Key, srcKey)
	}

	var env kq.DlqMessage
	if err := sonic.Unmarshal(rec.Value, &env); err != nil {
		t.Fatalf("unmarshal dlq envelope: %v", err)
	}
	if env.Topic != topic || string(env.Value) != srcValue {
		t.Errorf("envelope metadata mismatch: topic=%q value=%q", env.Topic, env.Value)
	}
	if env.Retries != 1 {
		t.Errorf("envelope retries = %d, want 1", env.Retries)
	}
	if env.Error == "" || env.DlqTime.IsZero() {
		t.Errorf("envelope error/dlq_time missing: error=%q dlqTime=%v", env.Error, env.DlqTime)
	}

	t.Logf("DLQ record ok: topic=%s offset=%d retries=%d error=%q", env.Topic, env.Offset, env.Retries, env.Error)
}

// TestPusherClose 测试 Pusher 关闭
func TestPusherClose(t *testing.T) {
	requireBroker(t)
	topic := uniqueTopic("kq-close")
	createTestTopics(t, topic)
	pusher := kq.NewPusher(kq.ProducerConfig{
		Brokers:                []string{testBrokers},
		Topic:                  topic,
		AllowAutoTopicCreation: true,
	})

	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if err := pusher.Push(ctx, fmt.Sprintf(`{"close_test": %d}`, i)); err != nil {
			t.Fatalf("Failed to push message: %v", err)
		}
	}

	if err := pusher.Close(); err != nil {
		t.Fatalf("Failed to close pusher: %v", err)
	}

	t.Log("Pusher closed successfully")
}
