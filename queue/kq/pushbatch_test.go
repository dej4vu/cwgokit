package kq

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/segmentio/kafka-go"
)

// recordingWriter 是可控的 kafkaWriter,记录每次 WriteMessages 的调用。
// 异步模式下写入发生在后台 goroutine,所以它并发安全,读取一律走 snapshot。
type recordingWriter struct {
	mu      sync.Mutex
	batches [][]kafka.Message
	err     error
}

func (w *recordingWriter) WriteMessages(_ context.Context, msgs ...kafka.Message) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.batches = append(w.batches, append([]kafka.Message(nil), msgs...))
	return w.err
}

func (w *recordingWriter) Close() error { return nil }

// snapshot 返回到目前为止的写入批次快照。
func (w *recordingWriter) snapshot() [][]kafka.Message {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([][]kafka.Message, len(w.batches))
	copy(out, w.batches)
	return out
}

func TestPushBatch_WritesAllInOneCall(t *testing.T) {
	rw := &recordingWriter{}
	p := &Pusher{topic: "t", producer: rw}

	err := p.PushBatch(context.Background(), []Record{
		{Key: []byte("a"), Value: []byte("1")},
		{Key: []byte("b"), Value: []byte("2")},
		{Key: []byte("c"), Value: []byte("3")},
	})
	if err != nil {
		t.Fatalf("PushBatch: %v", err)
	}
	batches := rw.snapshot()
	if len(batches) != 1 {
		t.Fatalf("WriteMessages calls = %d, want 1", len(batches))
	}
	if len(batches[0]) != 3 {
		t.Fatalf("batch size = %d, want 3", len(batches[0]))
	}
	if string(batches[0][1].Key) != "b" || string(batches[0][1].Value) != "2" {
		t.Errorf("message order not preserved: %+v", batches[0][1])
	}
}

func TestPushBatch_EmptyIsNoop(t *testing.T) {
	rw := &recordingWriter{}
	p := &Pusher{topic: "t", producer: rw}

	if err := p.PushBatch(context.Background(), nil); err != nil {
		t.Fatalf("PushBatch(nil): %v", err)
	}
	if len(rw.snapshot()) != 0 {
		t.Errorf("WriteMessages calls = %d, want 0 for an empty batch", len(rw.snapshot()))
	}
}

func TestPushBatch_PropagatesWriteErrors(t *testing.T) {
	wantErr := errors.New("partition write failed")
	p := &Pusher{topic: "t", producer: &recordingWriter{err: kafka.WriteErrors{nil, wantErr, nil}}}

	err := p.PushBatch(context.Background(), []Record{{Value: []byte("1")}, {Value: []byte("2")}, {Value: []byte("3")}})
	// kafka.WriteErrors 是切片,不能 errors.Is;调用方按类型断言后逐条判断。
	writeErrs, ok := err.(kafka.WriteErrors)
	if !ok {
		t.Fatalf("PushBatch error = %T %v, want kafka.WriteErrors", err, err)
	}
	if len(writeErrs) != 3 {
		t.Fatalf("WriteErrors length = %d, want 3 (one per record)", len(writeErrs))
	}
	if writeErrs[0] != nil || !errors.Is(writeErrs[1], wantErr) || writeErrs[2] != nil {
		t.Fatalf("WriteErrors = %v, want [nil, partition write failed, nil]", []error(writeErrs))
	}
}

func TestPushBatch_HeadersAreMapped(t *testing.T) {
	rw := &recordingWriter{}
	p := &Pusher{topic: "t", producer: rw}

	err := p.PushBatch(context.Background(), []Record{{
		Key: []byte("k"), Value: []byte("v"), Headers: map[string]string{"trace-id": "abc"},
	}})
	if err != nil {
		t.Fatalf("PushBatch: %v", err)
	}
	msg := rw.snapshot()[0][0]
	if len(msg.Headers) != 1 || msg.Headers[0].Key != "trace-id" || string(msg.Headers[0].Value) != "abc" {
		t.Errorf("Headers = %+v, want trace-id=abc", msg.Headers)
	}
}

// 空 key 不能被伪造成时间戳:那会让 Hash 分区退化成随机,消息也无法按 key 追溯。
// 应与 Push 一致,下发 nil key,由 Hash 回退到轮询。
func TestPushWithHeaders_EmptyKeyStaysNil(t *testing.T) {
	rw := &recordingWriter{}
	p := &Pusher{topic: "t", producer: rw}

	if err := p.PushWithHeaders(context.Background(), "", "v", nil); err != nil {
		t.Fatalf("PushWithHeaders: %v", err)
	}
	msgs := rw.snapshot()[0]
	if msgs[0].Key != nil {
		t.Errorf("Key = %q, want nil when the caller passes an empty key", msgs[0].Key)
	}
	if string(msgs[0].Value) != "v" {
		t.Errorf("Value = %q, want v", msgs[0].Value)
	}
}

// 对照组:非空 key 必须原样下发,不能被上面的修改误伤。
func TestPushWithHeaders_NonEmptyKeyIsPreserved(t *testing.T) {
	rw := &recordingWriter{}
	p := &Pusher{topic: "t", producer: rw}

	if err := p.PushWithHeaders(context.Background(), "user-42", "v", map[string]string{"h": "1"}); err != nil {
		t.Fatalf("PushWithHeaders: %v", err)
	}
	msg := rw.snapshot()[0][0]
	if string(msg.Key) != "user-42" {
		t.Errorf("Key = %q, want user-42", msg.Key)
	}
	if len(msg.Headers) != 1 || msg.Headers[0].Key != "h" || string(msg.Headers[0].Value) != "1" {
		t.Errorf("Headers = %+v, want h=1", msg.Headers)
	}
}
