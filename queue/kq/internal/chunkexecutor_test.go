package internal

import (
	"sync"
	"testing"
	"time"
)

type recorder struct {
	mu      sync.Mutex
	batches [][]int
}

func (r *recorder) execute(batch []int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.batches = append(r.batches, append([]int(nil), batch...))
}

func (r *recorder) snapshot() [][]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][]int, len(r.batches))
	copy(out, r.batches)
	return out
}

func TestChunkExecutor_FlushesOnSize(t *testing.T) {
	rec := &recorder{}
	executor := NewChunkExecutor(rec.execute, WithChunkSize(3), WithFlushInterval(time.Hour))
	defer executor.Wait()

	executor.Add(1)
	executor.Add(2)
	if got := len(rec.snapshot()); got != 0 {
		t.Fatalf("flushed %d batch(es) before reaching chunk size", got)
	}
	executor.Add(3)

	deadline := time.Now().Add(2 * time.Second)
	for len(rec.snapshot()) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	batches := rec.snapshot()
	if len(batches) != 1 || len(batches[0]) != 3 {
		t.Fatalf("batches = %v, want one batch of 3", batches)
	}
}

func TestChunkExecutor_FlushesOnInterval(t *testing.T) {
	rec := &recorder{}
	executor := NewChunkExecutor(rec.execute, WithChunkSize(100), WithFlushInterval(20*time.Millisecond))
	defer executor.Wait()

	executor.Add(1)
	executor.Add(2)

	deadline := time.Now().Add(2 * time.Second)
	for len(rec.snapshot()) == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	batches := rec.snapshot()
	if len(batches) != 1 || len(batches[0]) != 2 {
		t.Fatalf("batches = %v, want one batch of 2", batches)
	}
}

func TestChunkExecutor_FlushAndWaitLoseNoTasks(t *testing.T) {
	rec := &recorder{}
	executor := NewChunkExecutor(rec.execute, WithChunkSize(1000), WithFlushInterval(time.Hour))

	executor.Add(1)
	executor.Add(2)
	executor.Flush()
	executor.Add(3)
	executor.Wait()

	var total int
	for _, batch := range rec.snapshot() {
		for _, v := range batch {
			total += v
		}
	}
	if total != 6 {
		t.Errorf("sum of executed tasks = %d, want 6: Flush/Wait must not lose tasks", total)
	}
}

func TestChunkExecutor_PanicInExecuteDoesNotKillFlusher(t *testing.T) {
	var mu sync.Mutex
	calls := 0
	executor := NewChunkExecutor(func([]int) {
		mu.Lock()
		calls++
		mu.Unlock()
		if calls == 1 {
			panic("boom")
		}
	}, WithChunkSize(1), WithFlushInterval(time.Hour))

	executor.Add(1)
	executor.Add(2)
	executor.Wait()

	mu.Lock()
	defer mu.Unlock()
	if calls != 2 {
		t.Errorf("execute calls = %d, want 2: a panic must not stop the executor", calls)
	}
}
