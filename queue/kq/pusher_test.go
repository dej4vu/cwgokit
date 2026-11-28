package kq

import (
	"fmt"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

// P0-3: 直接构造 kafka.Writer{} 时 RequiredAcks 零值是 RequireNone(协议层 fire-and-forget),
// broker 在 Produce 响应里返回的错误对调用方不可见。生产者必须显式要求 ack。
func TestNewPusher_RequiredAcksNotEmptyZeroValue(t *testing.T) {
	w := newKafkaWriter(ProducerConfig{Brokers: []string{"b:9092"}, Topic: "t"})

	if got := w.RequiredAcks; got != kafka.RequireAll {
		t.Errorf("RequiredAcks = %d, want RequireAll(%d)", got, kafka.RequireAll)
	}
	if w.Async {
		t.Error("Async = true, want false: sync Push must report write errors to the caller")
	}
}

func TestNewPusher_RequiredAcksConfigurable(t *testing.T) {
	cases := []struct {
		in   RequiredAcks
		want kafka.RequiredAcks
	}{
		{in: "", want: kafka.RequireAll},
		{in: AcksAll, want: kafka.RequireAll},
		{in: AcksOne, want: kafka.RequireOne},
		{in: AcksNone, want: kafka.RequireNone},
	}
	for _, tc := range cases {
		w := newKafkaWriter(ProducerConfig{Brokers: []string{"b:9092"}, Topic: "t", RequiredAcks: tc.in})
		if w.RequiredAcks != tc.want {
			t.Errorf("RequiredAcks(%q) = %d, want %d", tc.in, w.RequiredAcks, tc.want)
		}
	}
}

func TestNewPusher_RejectsUnknownRequiredAcks(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Error("NewPusher should panic on an unknown RequiredAcks value")
		}
	}()
	NewPusher(ProducerConfig{Brokers: []string{"b:9092"}, Topic: "t", RequiredAcks: "quorum"})
}

// P0-2: PushWithKey 承诺"相同 key 进入相同分区"。LeastBytes 完全不读 key,
// 默认 balancer 必须是 Hash。
func TestNewPusher_DefaultBalancerIsKeyAware(t *testing.T) {
	w := newKafkaWriter(ProducerConfig{Brokers: []string{"b:9092"}, Topic: "t"})

	if _, ok := w.Balancer.(*kafka.Hash); !ok {
		t.Errorf("default Balancer = %T, want *kafka.Hash", w.Balancer)
	}
}

func TestNewPusher_BalancerConfigurable(t *testing.T) {
	cases := []struct {
		in   Balancer
		want any
	}{
		{in: "", want: &kafka.Hash{}},
		{in: BalancerHash, want: &kafka.Hash{}},
		{in: BalancerLeastBytes, want: &kafka.LeastBytes{}},
		{in: BalancerRoundRobin, want: &kafka.RoundRobin{}},
	}
	for _, tc := range cases {
		w := newKafkaWriter(ProducerConfig{Brokers: []string{"b:9092"}, Topic: "t", Balancer: tc.in})
		if fmt.Sprintf("%T", w.Balancer) != fmt.Sprintf("%T", tc.want) {
			t.Errorf("Balancer(%q) = %T, want %T", tc.in, w.Balancer, tc.want)
		}
	}
}

func TestNewPusher_RejectsUnknownBalancer(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Error("NewPusher should panic on an unknown Balancer value")
		}
	}()
	NewPusher(ProducerConfig{Brokers: []string{"b:9092"}, Topic: "t", Balancer: "sticky"})
}

// WithBalancer 覆盖 ProducerConfig.Balancer:选项优先于配置。
func TestNewPusher_WithBalancerOverridesConfig(t *testing.T) {
	p := NewPusher(ProducerConfig{
		Brokers: []string{"b:9092"}, Topic: "t", Balancer: BalancerHash,
	}, WithBalancer(BalancerLeastBytes))
	defer p.Close()

	if _, ok := p.producer.(*kafka.Writer); !ok {
		t.Fatalf("producer = %T, want *kafka.Writer", p.producer)
	}
	if _, ok := p.producer.(*kafka.Writer).Balancer.(*kafka.LeastBytes); !ok {
		t.Errorf("Balancer = %T, want *kafka.LeastBytes from WithBalancer", p.producer.(*kafka.Writer).Balancer)
	}
}

// 对照组:不传 WithBalancer 时沿用配置里的值。
func TestNewPusher_WithoutBalancerOptionUsesConfig(t *testing.T) {
	p := NewPusher(ProducerConfig{
		Brokers: []string{"b:9092"}, Topic: "t", Balancer: BalancerRoundRobin,
	})
	defer p.Close()

	if _, ok := p.producer.(*kafka.Writer).Balancer.(*kafka.RoundRobin); !ok {
		t.Errorf("Balancer = %T, want *kafka.RoundRobin from ProducerConfig", p.producer.(*kafka.Writer).Balancer)
	}
}

// WithBalancer 的非法值同样快速失败,不能静默回落到默认。
func TestNewPusher_WithBalancerRejectsUnknown(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Error("NewPusher should panic on an unknown WithBalancer value")
		}
	}()
	NewPusher(ProducerConfig{Brokers: []string{"b:9092"}, Topic: "t"}, WithBalancer(Balancer("murmur")))
}

// P0-4: kafka-go 默认 BatchTimeout=1s,串行的同步 Push 每条都要等满 1s。
// 默认 linger 必须是毫秒级。
func TestNewPusher_DefaultBatchLingerIsShort(t *testing.T) {
	w := newKafkaWriter(ProducerConfig{Brokers: []string{"b:9092"}, Topic: "t"})

	if got := w.BatchTimeout; got != DefaultBatchLinger {
		t.Errorf("BatchTimeout = %v, want %v", got, DefaultBatchLinger)
	}
	if DefaultBatchLinger > 100*time.Millisecond {
		t.Errorf("DefaultBatchLinger = %v, must not exceed 100ms", DefaultBatchLinger)
	}
}

func TestNewPusher_FlushIntervalNoLongerSetsLinger(t *testing.T) {
	// FlushInterval 已 deprecated:仍解析,但不再作为同步 Pusher 的 linger。
	w := newKafkaWriter(ProducerConfig{Brokers: []string{"b:9092"}, Topic: "t", FlushInterval: 1})

	if got := w.BatchTimeout; got != DefaultBatchLinger {
		t.Errorf("BatchTimeout = %v, want %v: FlushInterval must be ignored", got, DefaultBatchLinger)
	}
}

func TestNewPusher_BatchLingerConfigurable(t *testing.T) {
	w := newKafkaWriter(ProducerConfig{Brokers: []string{"b:9092"}, Topic: "t", BatchLinger: 20 * time.Millisecond})

	if got := w.BatchTimeout; got != 20*time.Millisecond {
		t.Errorf("BatchTimeout = %v, want 20ms", got)
	}
}

func TestNewPusher_BatchLingerCapped(t *testing.T) {
	w := newKafkaWriter(ProducerConfig{Brokers: []string{"b:9092"}, Topic: "t", BatchLinger: 5 * time.Second})

	if got := w.BatchTimeout; got != maxBatchLinger {
		t.Errorf("BatchTimeout = %v, want cap %v", got, maxBatchLinger)
	}
}

// kafka-go 默认 MaxAttempts=10、WriteTimeout=10s,一次同步 Push 最坏可阻塞约 100s,
// 会拖垮请求路径上的同步调用(如注册)。必须显式收敛。
func TestNewPusher_AttemptsAndWriteTimeoutBoundedByDefault(t *testing.T) {
	w := newKafkaWriter(ProducerConfig{Brokers: []string{"b:9092"}, Topic: "t"})

	if got := w.MaxAttempts; got != DefaultMaxAttempts {
		t.Errorf("MaxAttempts = %d, want %d", got, DefaultMaxAttempts)
	}
	if got := w.WriteTimeout; got != DefaultWriteTimeout {
		t.Errorf("WriteTimeout = %v, want %v", got, DefaultWriteTimeout)
	}
	if got := time.Duration(w.MaxAttempts) * w.WriteTimeout; got > 15*time.Second {
		t.Errorf("worst-case push blocking = %d x %v = %v, want <= 15s", w.MaxAttempts, w.WriteTimeout, got)
	}
}

func TestNewPusher_AttemptsAndWriteTimeoutConfigurable(t *testing.T) {
	w := newKafkaWriter(ProducerConfig{
		Brokers: []string{"b:9092"}, Topic: "t",
		MaxAttempts: 5, WriteTimeout: 2 * time.Second,
	})

	if got := w.MaxAttempts; got != 5 {
		t.Errorf("MaxAttempts = %d, want 5", got)
	}
	if got := w.WriteTimeout; got != 2*time.Second {
		t.Errorf("WriteTimeout = %v, want 2s", got)
	}
}

// 负值/零值不能落回 kafka-go 的默认值(10 次 × 10s)。
func TestNewPusher_NonPositiveAttemptsFallBackToDefault(t *testing.T) {
	for _, attempts := range []int{0, -1} {
		w := newKafkaWriter(ProducerConfig{Brokers: []string{"b:9092"}, Topic: "t", MaxAttempts: attempts})
		want := DefaultMaxAttempts
		if attempts < 0 {
			want = 1
		}
		if got := w.MaxAttempts; got != want {
			t.Errorf("MaxAttempts(%d) = %d, want %d", attempts, got, want)
		}
	}
}

// DLQ 转投在消费循环里同步执行,同样需要收敛最坏阻塞时间。
func TestNewDlqKafkaWriter_AttemptsAndWriteTimeoutBounded(t *testing.T) {
	w := newDlqKafkaWriter(ConsumerConfig{Brokers: []string{"b:9092"}, DlqTopic: "t.dlq"})

	if got := w.MaxAttempts; got != DefaultMaxAttempts {
		t.Errorf("MaxAttempts = %d, want %d", got, DefaultMaxAttempts)
	}
	if got := w.WriteTimeout; got != DefaultWriteTimeout {
		t.Errorf("WriteTimeout = %v, want %v", got, DefaultWriteTimeout)
	}
}
func TestNewPusher_ChunkSizeStillMapsToBatchSize(t *testing.T) {
	w := newKafkaWriter(ProducerConfig{Brokers: []string{"b:9092"}, Topic: "t", ChunkSize: 7})

	if got := w.BatchSize; got != 7 {
		t.Errorf("BatchSize = %d, want 7", got)
	}
}
