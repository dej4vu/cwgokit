package internal

import (
	"sync"
	"testing"
	"time"
)

// fakeService 的 Start 阻塞到 release 被关闭,模拟长驻服务。
type fakeService struct {
	name    string
	mu      *sync.Mutex
	events  *[]string
	started chan struct{}
	release chan struct{}
}

func (s *fakeService) Start() {
	s.record("start:" + s.name)
	close(s.started)
	<-s.release
}

func (s *fakeService) Stop() {
	s.record("stop:" + s.name)
}

func (s *fakeService) record(event string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	*s.events = append(*s.events, event)
}

func newFakeService(name string, mu *sync.Mutex, events *[]string) *fakeService {
	return &fakeService{name: name, mu: mu, events: events, started: make(chan struct{}), release: make(chan struct{})}
}

func waitStarted(t *testing.T, svc *fakeService) {
	t.Helper()
	select {
	case <-svc.started:
	case <-time.After(2 * time.Second):
		t.Fatalf("service %s did not start", svc.name)
	}
}

func TestServiceGroup_StartRunsAllAndStopIsReverse(t *testing.T) {
	var (
		mu     sync.Mutex
		events []string
	)
	first := newFakeService("first", &mu, &events)
	second := newFakeService("second", &mu, &events)
	group := NewServiceGroup()
	group.Add(first)
	group.Add(second)

	groupDone := make(chan struct{})
	go func() {
		group.Start()
		close(groupDone)
	}()
	waitStarted(t, first)
	waitStarted(t, second)

	// Stop 只调用各 service 的 Stop;Start 要等各 service 的 Start 自行返回
	// (与上游一致)。真实 service 的 Stop 会让 Start 返回,这里用 release 模拟。
	group.Stop()
	close(first.release)
	close(second.release)
	select {
	case <-groupDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return after services were released")
	}

	mu.Lock()
	defer mu.Unlock()
	// 启动顺序不保证(各 service 在独立 goroutine 中启动),只要求两个都启动;
	// 停止顺序必须严格逆序。
	if len(events) != 4 {
		t.Fatalf("events = %v, want 4 events", events)
	}
	started := map[string]bool{}
	for _, e := range events[:2] {
		started[e] = true
	}
	if !started["start:first"] || !started["start:second"] {
		t.Fatalf("events = %v, want both services started first", events)
	}
	if events[2] != "stop:second" || events[3] != "stop:first" {
		t.Fatalf("stop order = %v, want reverse of add order", events[2:])
	}
}

func TestServiceGroup_StopIsIdempotent(t *testing.T) {
	var (
		mu     sync.Mutex
		events []string
	)
	svc := newFakeService("svc", &mu, &events)
	group := NewServiceGroup()
	group.Add(svc)
	go group.Start()
	waitStarted(t, svc)

	group.Stop()
	group.Stop()

	mu.Lock()
	defer mu.Unlock()
	count := 0
	for _, e := range events {
		if e == "stop:svc" {
			count++
		}
	}
	if count != 1 {
		t.Errorf("Stop called %d times, want 1", count)
	}
}
