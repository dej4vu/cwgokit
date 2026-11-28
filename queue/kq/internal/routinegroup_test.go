package internal

import (
	"sync/atomic"
	"testing"
)

func TestRoutineGroup_Run_WaitsAll(t *testing.T) {
	var done atomic.Int32
	group := NewRoutineGroup()
	for i := 0; i < 10; i++ {
		group.Run(func() {
			done.Add(1)
		})
	}
	group.Wait()
	if got := done.Load(); got != 10 {
		t.Errorf("done = %d, want 10", got)
	}
}

func TestRoutineGroup_RunSafe_SurvivesPanic(t *testing.T) {
	var done atomic.Int32
	group := NewRoutineGroup()
	group.RunSafe(func() {
		panic("boom")
	})
	group.RunSafe(func() {
		done.Add(1)
	})
	group.Wait()
	if got := done.Load(); got != 1 {
		t.Errorf("done = %d, want 1: a panicking goroutine must not break Wait", got)
	}
}
