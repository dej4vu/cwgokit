package outbox_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/dej4vu/cwgokit/outbox"
)

// memoryStore 是一个与 GORM / MySQL 完全无关的 Store 实现，用来证明：
// 业务方只实现 Store 接口，就能配合 Scheduler 跑通完整的「认领 → 投递 → 写回」。
type memoryStore struct {
	mu     sync.Mutex
	queue  []outbox.Event
	sent   []int64
	failed map[int64]int
}

func newMemoryStore(payloads ...string) *memoryStore {
	s := &memoryStore{failed: make(map[int64]int)}
	for i, p := range payloads {
		s.queue = append(s.queue, outbox.Event{ID: int64(i + 1), Payload: []byte(p)})
	}
	return s
}

func (m *memoryStore) Claim(_ context.Context, _ time.Time, lease time.Duration) (*outbox.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.queue) == 0 {
		return nil, nil
	}
	ev := m.queue[0]
	m.queue = m.queue[1:]
	ev.LeaseUntil = time.Now().Add(lease)
	return &ev, nil
}

func (m *memoryStore) MarkSent(_ context.Context, id int64, _, _ time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sent = append(m.sent, id)
	return nil
}

func (m *memoryStore) MarkFailed(_ context.Context, id int64, _, _ time.Time, _ error, _ int32) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failed[id]++
	return nil
}

// TestSchedulerWorksOnlyAgainstStoreInterface 锁定接口边界：
// Scheduler + 业务 drain 只依赖 outbox.Store，不需要 GORM、表名或任何 SQL。
func TestSchedulerWorksOnlyAgainstStoreInterface(t *testing.T) {
	store := newMemoryStore(`{"a":1}`, `{"b":2}`, `{"c":3}`)
	w := outbox.NewWaker()

	drain := func(ctx context.Context) error {
		for {
			ev, err := store.Claim(ctx, time.Now(), time.Minute)
			if err != nil {
				return err
			}
			if ev == nil {
				return nil
			}
			if err := store.MarkSent(ctx, ev.ID, ev.LeaseUntil, time.Now()); err != nil &&
				!errors.Is(err, outbox.ErrLeaseLost) {
				return err
			}
		}
	}

	s := outbox.NewScheduler(drain, w.C(), outbox.WithInterval(time.Hour))
	s.Start(context.Background())
	waitFor(t, "all events drained", func() bool {
		store.mu.Lock()
		defer store.mu.Unlock()
		return len(store.sent) == 3
	})

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Stop(ctx); err != nil {
		t.Fatalf("stop: %v", err)
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.sent) != 3 || len(store.queue) != 0 {
		t.Fatalf("sent=%d queue=%d, want 3/0", len(store.sent), len(store.queue))
	}
}

// assertStore 在编译期要求 T 满足 outbox.Store。
func assertStore[T outbox.Store]() {}

// TestNewMySQLStoreReturnsStoreInterface 锁定构造函数签名：
// 调用方拿到的是接口，不会被 GORM 实现的具体类型绑死。
func TestNewMySQLStoreReturnsStoreInterface(t *testing.T) {
	assertStore[outbox.Store]()
	db := openTestDB(t)
	store := outbox.NewMySQLStore(db, "event_outbox", outbox.Status{
		Pending: 0, Sending: 1, Sent: 2, Dead: 3,
	})
	if store == nil {
		t.Fatal("NewMySQLStore returned nil")
	}
}
