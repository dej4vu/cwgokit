package kq

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

// fakeReader 是可控的 kafkaReader,用于不连 broker 测试消费循环。
type fakeReader struct {
	mu       sync.Mutex
	msgs     []kafka.Message
	fetchErr error // 非 nil 时 FetchMessage 持续返回该错误(直到 msgs 有新消息或被重置)
	// fetchTimes 记录每次 FetchMessage 返回的时刻,用于断言 fetch 失败后的退避间隔。
	fetchTimes []time.Time
	commits    [][]kafka.Message
	closed     chan struct{}
	closeErr   error
}

func newFakeReader(msgs ...*kafka.Message) *fakeReader {
	r := &fakeReader{closed: make(chan struct{})}
	for _, m := range msgs {
		r.msgs = append(r.msgs, *m)
	}
	return r
}

func (r *fakeReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	r.mu.Lock()
	r.fetchTimes = append(r.fetchTimes, time.Now())
	if r.fetchErr != nil {
		err := r.fetchErr
		r.mu.Unlock()
		return kafka.Message{}, err
	}
	if len(r.msgs) > 0 {
		msg := r.msgs[0]
		r.msgs = r.msgs[1:]
		r.mu.Unlock()
		return msg, nil
	}
	closed := r.closed
	r.mu.Unlock()

	// 没有消息了:阻塞到 Close 或 ctx 结束。
	select {
	case <-closed:
		return kafka.Message{}, io.EOF
	case <-ctx.Done():
		return kafka.Message{}, ctx.Err()
	}
}

func (r *fakeReader) CommitMessages(_ context.Context, msgs ...kafka.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.commits = append(r.commits, append([]kafka.Message(nil), msgs...))
	return nil
}

func (r *fakeReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	select {
	case <-r.closed:
	default:
		close(r.closed)
	}
	return r.closeErr
}

// committed 返回已提交的 offset 列表(按提交顺序)。
func (r *fakeReader) committed() []int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []int64
	for _, batch := range r.commits {
		for _, m := range batch {
			out = append(out, m.Offset)
		}
	}
	return out
}

// setFetchErr 让后续 FetchMessage 持续返回 err。
func (r *fakeReader) setFetchErr(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fetchErr = err
}

// clearFetchErr 恢复正常 fetch。
func (r *fakeReader) clearFetchErr() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fetchErr = nil
}

// fetchCount 返回到目前为止 FetchMessage 被调用的次数。
func (r *fakeReader) fetchCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.fetchTimes)
}

// fetchGaps 返回相邻两次 FetchMessage 之间的间隔。
func (r *fakeReader) fetchGaps() []time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	gaps := make([]time.Duration, 0, len(r.fetchTimes))
	for i := 1; i < len(r.fetchTimes); i++ {
		gaps = append(gaps, r.fetchTimes[i].Sub(r.fetchTimes[i-1]))
	}
	return gaps
}
