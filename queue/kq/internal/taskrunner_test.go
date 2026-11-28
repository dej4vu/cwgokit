package internal

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func TestTaskRunner_Schedule_LimitsConcurrency(t *testing.T) {
	runner := NewTaskRunner(3)
	defer runner.Wait()

	var (
		mu       sync.Mutex
		active   int
		maxSeen  int
		released = make(chan struct{})
		started  = make(chan struct{}, 9)
	)
	for i := 0; i < 9; i++ {
		go runner.Schedule(func() {
			mu.Lock()
			active++
			if active > maxSeen {
				maxSeen = active
			}
			mu.Unlock()
			started <- struct{}{}
			<-released
			mu.Lock()
			active--
			mu.Unlock()
		})
	}

	// 只有 3 个名额,第 4 个任务必须等前面的释放
	for i := 0; i < 3; i++ {
		<-started
	}
	select {
	case <-started:
		t.Fatal("4th task started before a slot was released")
	case <-time.After(50 * time.Millisecond):
	}

	close(released)
	for i := 0; i < 6; i++ {
		<-started
	}
	runner.Wait()

	mu.Lock()
	defer mu.Unlock()
	if maxSeen != 3 {
		t.Errorf("max concurrency = %d, want 3", maxSeen)
	}
}

func TestTaskRunner_Schedule_SurvivesPanic(t *testing.T) {
	runner := NewTaskRunner(1)
	var done int
	runner.Schedule(func() {
		panic("boom")
	})
	runner.Schedule(func() {
		done++
	})
	runner.Wait()
	if done != 1 {
		t.Errorf("done = %d, want 1: a panicking task must release its slot", done)
	}
}

func TestTaskRunner_ScheduleAfterClose(t *testing.T) {
	runner := NewTaskRunner(1)
	runner.Close()
	if err := runner.Schedule(func() {}); !errors.Is(err, ErrRunnerClosed) {
		t.Errorf("Schedule after Close = %v, want ErrRunnerClosed", err)
	}
}

func TestTaskRunner_Close_WaitsRunningTasks(t *testing.T) {
	runner := NewTaskRunner(2)
	release := make(chan struct{})
	runner.Schedule(func() {
		<-release
	})
	closed := make(chan struct{})
	go func() {
		runner.Close()
		close(closed)
	}()
	select {
	case <-closed:
		t.Fatal("Close returned while a task was still running")
	case <-time.After(30 * time.Millisecond):
	}
	close(release)
	<-closed
}
