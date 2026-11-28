package kq_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/dej4vu/cwgokit/queue/kq"
	"github.com/dej4vu/cwgokit/queue/kq/handler"
	"github.com/dej4vu/cwgokit/queue/kq/message"
)

// ExamplePusher 演示如何使用 Pusher 发送消息
func ExamplePusher() {
	// 创建生产者
	pusher := kq.NewPusher(kq.ProducerConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "test-topic",
	})
	defer pusher.Close()

	// 发送消息
	err := pusher.Push(context.Background(), `{"message": "hello world"}`)
	if err != nil {
		log.Fatal(err)
	}

	// 发送带 Key 的消息(相同 key 进入相同分区,保证分区内顺序)
	err = pusher.PushWithKey(context.Background(), 1234567890, `{"message": "hello with key"}`)
	if err != nil {
		log.Fatal(err)
	}

	// 发送带 Headers 的消息
	err = pusher.PushWithHeaders(context.Background(), "my-key", "my-value", map[string]string{
		"trace-id": "abc123",
		"source":   "example",
	})
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println("Messages sent successfully")
}

// ExampleQueue 演示如何使用 Queue 消费消息
func ExampleQueue() {
	// 创建消息处理器
	h := handler.HandlerFunc(func(ctx context.Context, msg message.Message) error {
		fmt.Printf("Received message: key=%s, value=%s\n", string(msg.Key()), string(msg.Value()))
		return nil
	})

	// 创建消费者队列
	queue, err := kq.NewQueue(kq.ConsumerConfig{
		Brokers: []string{"localhost:9092"},
		Group:   "test-group",
		Topic:   "test-topic",
		Offset:  kq.OffsetLast,
	}, h)
	if err != nil {
		log.Fatal(err)
	}

	// 启动消费
	go queue.Start()

	// 在实际应用中,这里应该等待信号来优雅关闭
	// queue.Stop()
}

// Example_deadLetterQueue 演示启用 DLQ:handler 失败先重试,
// 重试耗尽后转投 DLQ topic(信封保留原消息元数据,错误在 headers)。
func Example_deadLetterQueue() {
	h := handler.HandlerFunc(func(ctx context.Context, msg message.Message) error {
		return fmt.Errorf("processing error")
	})

	queue, err := kq.NewQueue(kq.ConsumerConfig{
		Brokers:      []string{"localhost:9092"},
		Group:        "test-group",
		Topic:        "test-topic",
		DlqTopic:     "test-topic.dlq", // 空字符串 = 不启用 DLQ
		MaxRetries:   3,                // 进程内重试 3 次
		RetryBackoff: 500 * time.Millisecond,
	}, h, kq.WithErrorHandler(func(ctx context.Context, msg message.Message, err error) {
		log.Printf("message dead-lettered or failed: %v, key: %s", err, string(msg.Key()))
	}))
	if err != nil {
		log.Fatal(err)
	}

	go queue.Start()
	// queue.Stop()
}

// Example_pusherBatch 演示同步 Push 的攒批参数。
// Push 始终同步返回 broker ack;ChunkSize/BatchLinger 只影响 Writer 内部的合批窗口。
// 需要吞吐时优先用 PushBatch 一次写多条,而不是调大 BatchLinger。
func Example_pusherBatch() {
	pusher := kq.NewPusher(kq.ProducerConfig{
		Brokers:     []string{"localhost:9092"},
		Topic:       "test-topic",
		ChunkSize:   100,                  // 最多 100 条合一批
		BatchLinger: 5 * time.Millisecond, // 并发调用时最多等 5ms 凑批(默认值)
	})
	defer pusher.Close()

	records := make([]kq.Record, 0, 100)
	for i := 0; i < 100; i++ {
		records = append(records, kq.Record{Key: []byte(fmt.Sprint(i)), Value: []byte(fmt.Sprintf(`{"id": %d}`, i))})
	}
	// 一次 WriteMessages 写出 100 条;部分失败时返回 kafka.WriteErrors(按下标给出每条的错误)。
	if err := pusher.PushBatch(context.Background(), records); err != nil {
		log.Printf("Failed to push batch: %v", err)
	}
}

// Example_asyncPush 演示异步攒批:Push 立即返回,后台按条数或间隔批量写出。
// 写失败只通过回调上报,调用方拿不到发送结果;Close 会刷出缓冲。
// 需要可靠投递的链路(如 outbox)不要用异步模式。
func Example_asyncPush() {
	pusher := kq.NewPusher(kq.ProducerConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "test-topic",
	},
		kq.WithAsyncPush(func(records []kq.Record, err error) {
			log.Printf("async push failed: count=%d err=%v", len(records), err)
		}),
		kq.WithChunkSize(100),                      // 满 100 条写出
		kq.WithFlushInterval(100*time.Millisecond), // 或每 100ms 写出
	)
	defer pusher.Close()

	_ = pusher.Push(context.Background(), `{"event": "click"}`)
}

// ExampleWithErrorHandler 演示自定义错误处理 + ErrorStore 旁路审计
func ExampleWithErrorHandler() {
	h := handler.HandlerFunc(func(ctx context.Context, msg message.Message) error {
		return fmt.Errorf("processing error")
	})

	queue, err := kq.NewQueue(kq.ConsumerConfig{
		Brokers: []string{"localhost:9092"},
		Group:   "test-group",
		Topic:   "test-topic",
	}, h, kq.WithErrorHandler(func(ctx context.Context, msg message.Message, err error) {
		log.Printf("Error processing message: %v, message key: %s", err, string(msg.Key()))
	}))
	if err != nil {
		log.Fatal(err)
	}

	go queue.Start()
	// queue.Stop()
}

// Example_saslAuth 演示 SASL 认证
func Example_saslAuth() {
	pusher := kq.NewPusher(kq.ProducerConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "secure-topic",
	})
	defer pusher.Close()

	h := handler.HandlerFunc(func(ctx context.Context, msg message.Message) error {
		return nil
	})

	queue, err := kq.NewQueue(kq.ConsumerConfig{
		Brokers:  []string{"localhost:9092"},
		Group:    "secure-group",
		Topic:    "secure-topic",
		Username: "user",
		Password: "password",
	}, h)
	if err != nil {
		log.Fatal(err)
	}

	go queue.Start()
	// queue.Stop()
}
