package kq

import (
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

func TestEnsureConfig_Defaults(t *testing.T) {
	cfg := ConsumerConfig{}
	ensureConfig(&cfg)
	if cfg.MinBytes != 10240 {
		t.Errorf("MinBytes = %d, want 10240", cfg.MinBytes)
	}
	if cfg.MaxBytes != 10485760 {
		t.Errorf("MaxBytes = %d, want 10485760", cfg.MaxBytes)
	}
	if cfg.MaxWait != time.Second {
		t.Errorf("MaxWait = %v, want 1s", cfg.MaxWait)
	}
	if cfg.QueueCapacity != 100 {
		t.Errorf("QueueCapacity = %d, want 100", cfg.QueueCapacity)
	}
	if cfg.RetryBackoff != 500*time.Millisecond {
		t.Errorf("RetryBackoff = %v, want 500ms", cfg.RetryBackoff)
	}
}

func TestEnsureConfig_PreservesSetValues(t *testing.T) {
	cfg := ConsumerConfig{
		MinBytes: 100, MaxBytes: 200, MaxWait: 5 * time.Second, QueueCapacity: 50,
		RetryBackoff: time.Second,
	}
	ensureConfig(&cfg)
	if cfg.MinBytes != 100 || cfg.MaxBytes != 200 || cfg.MaxWait != 5*time.Second || cfg.QueueCapacity != 50 {
		t.Errorf("ensureConfig overwrote set values: %+v", cfg)
	}
	if cfg.RetryBackoff != time.Second {
		t.Errorf("RetryBackoff = %v, want 1s", cfg.RetryBackoff)
	}
}

func TestToReaderConfig_LastOffset(t *testing.T) {
	cfg := ConsumerConfig{
		Brokers:           []string{"b1:9092", "b2:9092"},
		Group:             "g1",
		Topic:             "t1",
		Offset:            OffsetLast,
		MinBytes:          10,
		MaxBytes:          20,
		MaxWait:           2 * time.Second,
		QueueCapacity:     100,
		SessionTimeout:    30 * time.Second,
		HeartbeatInterval: 3 * time.Second,
		RebalanceTimeout:  30 * time.Second,
	}
	got := toReaderConfig(cfg, nil)
	if got.GroupID != "g1" {
		t.Errorf("GroupID = %q, want g1", got.GroupID)
	}
	if got.Topic != "t1" {
		t.Errorf("Topic = %q, want t1", got.Topic)
	}
	if len(got.Brokers) != 2 || got.Brokers[0] != "b1:9092" {
		t.Errorf("Brokers = %v", got.Brokers)
	}
	if got.StartOffset != kafka.LastOffset {
		t.Errorf("StartOffset = %d, want %d", got.StartOffset, kafka.LastOffset)
	}
	if got.MinBytes != 10 || got.MaxBytes != 20 {
		t.Errorf("MinBytes/MaxBytes = %d/%d", got.MinBytes, got.MaxBytes)
	}
	if got.MaxWait != 2*time.Second {
		t.Errorf("MaxWait = %v, want 2s", got.MaxWait)
	}
	if got.QueueCapacity != 100 {
		t.Errorf("QueueCapacity = %d, want 100", got.QueueCapacity)
	}
	if got.SessionTimeout != 30*time.Second {
		t.Errorf("SessionTimeout = %v", got.SessionTimeout)
	}
	if got.Dialer != nil {
		t.Errorf("Dialer = %v, want nil when no SASL/TLS", got.Dialer)
	}
}

func TestToReaderConfig_FirstOffset(t *testing.T) {
	cfg := ConsumerConfig{Brokers: []string{"b:9092"}, Group: "g", Topic: "t", Offset: OffsetFirst}
	if got := toReaderConfig(cfg, nil); got.StartOffset != kafka.FirstOffset {
		t.Errorf("StartOffset = %d, want %d", got.StartOffset, kafka.FirstOffset)
	}
}

func TestToReaderConfig_GroupTopics(t *testing.T) {
	cfg := ConsumerConfig{
		Brokers: []string{"b:9092"},
		Group:   "g",
		Topic:   "ignored",
		Topics:  []string{"t1", "t2"},
	}
	got := toReaderConfig(cfg, nil)
	if got.Topic != "" {
		t.Errorf("Topic = %q, want empty", got.Topic)
	}
	if len(got.GroupTopics) != 2 || got.GroupTopics[0] != "t1" || got.GroupTopics[1] != "t2" {
		t.Errorf("GroupTopics = %v, want [t1 t2]", got.GroupTopics)
	}
}

func TestValidateConsumerConfig_Offset(t *testing.T) {
	for _, offset := range []string{"", OffsetFirst, OffsetLast} {
		if err := validateConsumerConfig(ConsumerConfig{Offset: offset}); err != nil {
			t.Errorf("Offset %q rejected: %v", offset, err)
		}
	}
	if err := validateConsumerConfig(ConsumerConfig{Offset: "earliest"}); err == nil {
		t.Error("invalid Offset should be rejected")
	}
}

func TestNewQueue_RejectsInvalidOffset(t *testing.T) {
	cfg := testConsumerCfg("")
	cfg.Offset = "earliest"
	q, err := NewQueue(cfg, failHandler{})
	if err == nil {
		q.Stop()
		t.Fatal("NewQueue accepted an invalid offset")
	}
}

func TestTopicLabel_PrefersName(t *testing.T) {
	cfg := ConsumerConfig{Name: "memory-worker", Topics: []string{"t1", "t2"}}
	if got := topicLabel(cfg); got != "memory-worker" {
		t.Errorf("topicLabel = %q, want the configured name", got)
	}
	cfg.Name = ""
	if got := topicLabel(cfg); got != "t1,t2" {
		t.Errorf("topicLabel = %q, want the topic list without a name", got)
	}
}
