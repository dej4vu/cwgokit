package outbox_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dej4vu/cwgokit/outbox"
)

type relayFailure struct {
	id          int64
	cause       error
	maxAttempts int32
}

type scriptedRelayStore struct {
	mu sync.Mutex

	events     []outbox.Event
	claimCalls int
	sentCalls  int
	failures   []relayFailure

	onMarkSent   func(ctx context.Context, id int64, leaseUntil, now time.Time) error
	onMarkFailed func(ctx context.Context, id int64, leaseUntil, now time.Time, cause error, maxAttempts int32) error
}

func newScriptedRelayStore(events ...outbox.Event) *scriptedRelayStore {
	return &scriptedRelayStore{events: events}
}

func (s *scriptedRelayStore) Claim(
	_ context.Context, now time.Time, lease time.Duration,
) (*outbox.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.claimCalls++
	if len(s.events) == 0 {
		return nil, nil
	}
	event := s.events[0]
	s.events = s.events[1:]
	event.LeaseUntil = now.Add(lease)
	return &event, nil
}

func (s *scriptedRelayStore) MarkSent(
	ctx context.Context, id int64, leaseUntil, now time.Time,
) error {
	s.mu.Lock()
	s.sentCalls++
	callback := s.onMarkSent
	s.mu.Unlock()
	if callback != nil {
		return callback(ctx, id, leaseUntil, now)
	}
	return nil
}

func (s *scriptedRelayStore) MarkFailed(
	ctx context.Context, id int64, leaseUntil, now time.Time, cause error, maxAttempts int32,
) error {
	s.mu.Lock()
	s.failures = append(s.failures, relayFailure{id: id, cause: cause, maxAttempts: maxAttempts})
	callback := s.onMarkFailed
	s.mu.Unlock()
	if callback != nil {
		return callback(ctx, id, leaseUntil, now, cause, maxAttempts)
	}
	return nil
}

func (s *scriptedRelayStore) snapshot() (claims, sent int, failures []relayFailure) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.claimCalls, s.sentCalls, append([]relayFailure(nil), s.failures...)
}

func assertPanics(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	fn()
}

func TestRelayRejectsInvalidConfiguration(t *testing.T) {
	store := newScriptedRelayStore()
	publish := func(context.Context, *outbox.Event) error { return nil }

	assertPanics(t, func() {
		outbox.NewRelay(nil, publish)
	})
	assertPanics(t, func() {
		outbox.NewRelay(store, nil)
	})
	assertPanics(t, func() {
		outbox.NewRelay(
			store, publish,
			outbox.WithLease(time.Second),
			outbox.WithPublishTimeout(time.Second),
			outbox.WithWriteBackTimeout(time.Millisecond),
		)
	})
	assertPanics(t, func() {
		outbox.NewRelay(
			store, publish,
			outbox.WithLease(200*time.Millisecond),
			outbox.WithPublishTimeout(100*time.Millisecond),
			outbox.WithWriteBackTimeout(100*time.Millisecond),
		)
	})
}

func TestRelayPermanentErrorClassification(t *testing.T) {
	cause := errors.New("invalid payload")
	permanent := outbox.Permanent(cause)
	if permanent == nil {
		t.Fatal("Permanent(non-nil) returned nil")
	}
	if !outbox.IsPermanent(permanent) || !outbox.IsPermanent(fmt.Errorf("wrapped: %w", permanent)) {
		t.Fatal("Permanent marker was not found through error wrapping")
	}
	if outbox.Permanent(nil) != nil || outbox.IsPermanent(cause) {
		t.Fatal("nil or unmarked error classified as permanent")
	}
}

func TestRelayUsesSeparateWriteBackContextAfterPublishTimeout(t *testing.T) {
	logs := captureOutboxLogs(t)
	store := newScriptedRelayStore(outbox.Event{ID: 41, Attempts: 1})
	var writeContextAlive atomic.Bool
	store.onMarkFailed = func(
		ctx context.Context, _ int64, _, _ time.Time, _ error, _ int32,
	) error {
		_, hasDeadline := ctx.Deadline()
		writeContextAlive.Store(ctx.Err() == nil && hasDeadline)
		return nil
	}
	relay := outbox.NewRelay(
		store,
		func(ctx context.Context, _ *outbox.Event) error {
			<-ctx.Done()
			return ctx.Err()
		},
		outbox.WithPublishTimeout(10*time.Millisecond),
		outbox.WithWriteBackTimeout(200*time.Millisecond),
		outbox.WithLease(time.Second),
	)
	if err := relay.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !writeContextAlive.Load() {
		t.Fatal("MarkFailed did not receive an uncanceled write-back context with a deadline")
	}
	_, _, failures := store.snapshot()
	if len(failures) != 1 || failures[0].maxAttempts != 5 {
		t.Fatalf("failures = %+v, want one retryable failure", failures)
	}
	if len(logs.warningLogs()) == 0 {
		t.Fatal("publish failure was not logged")
	}
}

func TestRelayMarkSentSurvivesParentCancellationDuringPublish(t *testing.T) {
	store := newScriptedRelayStore(outbox.Event{ID: 42})
	parent, cancel := context.WithCancel(context.Background())
	var writeContextAlive atomic.Bool
	store.onMarkSent = func(ctx context.Context, _ int64, _, _ time.Time) error {
		writeContextAlive.Store(ctx.Err() == nil)
		return nil
	}
	relay := outbox.NewRelay(
		store,
		func(ctx context.Context, _ *outbox.Event) error {
			cancel()
			return nil
		},
		outbox.WithBatchSize(1),
	)
	if err := relay.RunOnce(parent); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !writeContextAlive.Load() {
		t.Fatal("MarkSent inherited the canceled parent context")
	}
	_, sent, _ := store.snapshot()
	if sent != 1 {
		t.Fatalf("MarkSent calls = %d, want 1", sent)
	}
}

func TestRelayReturnsMarkSentWriteBackErrorWithoutDeadSignal(t *testing.T) {
	logs := captureOutboxLogs(t)
	writeErr := errors.New("mark sent unavailable")
	store := newScriptedRelayStore(outbox.Event{ID: 43}, outbox.Event{ID: 44})
	store.onMarkSent = func(context.Context, int64, time.Time, time.Time) error {
		return writeErr
	}
	var published, writeBack, dead atomic.Int32
	relay := outbox.NewRelay(
		store,
		func(context.Context, *outbox.Event) error { return nil },
		outbox.WithHooks(outbox.RelayHooks{
			OnPublishSuccess: func(context.Context, *outbox.Event) { published.Add(1) },
			OnWriteBackError: func(context.Context, *outbox.Event, error) { writeBack.Add(1) },
			OnDead:           func(context.Context, *outbox.Event, error) { dead.Add(1) },
		}),
	)
	err := relay.RunOnce(context.Background())
	if !errors.Is(err, writeErr) {
		t.Fatalf("RunOnce error = %v, want %v", err, writeErr)
	}
	if published.Load() != 1 || writeBack.Load() != 1 || dead.Load() != 0 {
		t.Fatalf("hooks published=%d writeBack=%d dead=%d", published.Load(), writeBack.Load(), dead.Load())
	}
	claims, _, _ := store.snapshot()
	if claims != 1 {
		t.Fatalf("claim calls = %d, want stop after first write-back failure", claims)
	}
	if len(logs.errorLogs()) == 0 {
		t.Fatal("write-back error was not logged")
	}
}

func TestRelayPermanentFailureMovesDeadOnlyAfterMarkFailedSucceeds(t *testing.T) {
	logs := captureOutboxLogs(t)
	store := newScriptedRelayStore(outbox.Event{
		ID: 51, Attempts: 0, Extras: map[string]string{"topic": "order.paid"},
	})
	var writeContextAlive atomic.Bool
	store.onMarkFailed = func(
		ctx context.Context, _ int64, _, _ time.Time, _ error, _ int32,
	) error {
		writeContextAlive.Store(ctx.Err() == nil)
		return nil
	}
	var publishErrors, dead atomic.Int32
	relay := outbox.NewRelay(
		store,
		func(context.Context, *outbox.Event) error {
			return fmt.Errorf("wrapped: %w", outbox.Permanent(errors.New("invalid payload")))
		},
		outbox.WithHooks(outbox.RelayHooks{
			OnPublishError: func(context.Context, *outbox.Event, error) { publishErrors.Add(1) },
			OnDead:         func(context.Context, *outbox.Event, error) { dead.Add(1) },
		}),
	)
	if err := relay.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	_, _, failures := store.snapshot()
	if len(failures) != 1 || failures[0].maxAttempts != 1 {
		t.Fatalf("failures = %+v, want permanent MarkFailed(maxAttempts=1)", failures)
	}
	if !writeContextAlive.Load() || publishErrors.Load() != 1 || dead.Load() != 1 {
		t.Fatalf(
			"writeContextAlive=%v publishErrors=%d dead=%d",
			writeContextAlive.Load(), publishErrors.Load(), dead.Load(),
		)
	}
	found := false
	for _, line := range logs.errorLogs() {
		if strings.Contains(line, "event moved to dead") &&
			strings.Contains(line, "id=51") &&
			strings.Contains(line, "attempts=1") &&
			strings.Contains(line, "topic:order.paid") {
			found = true
		}
	}
	if !found {
		t.Fatalf("dead log missing expected fields: %v", logs.errorLogs())
	}
}

func TestRelayNormalFailureSignalsDeadAtConfiguredAttemptLimit(t *testing.T) {
	for _, tc := range []struct {
		name     string
		attempts int32
		wantDead int32
	}{
		{name: "retry", attempts: 0, wantDead: 0},
		{name: "dead", attempts: 1, wantDead: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newScriptedRelayStore(outbox.Event{ID: 61, Attempts: tc.attempts})
			var dead atomic.Int32
			relay := outbox.NewRelay(
				store,
				func(context.Context, *outbox.Event) error { return errors.New("temporary") },
				outbox.WithMaxAttempts(2),
				outbox.WithHooks(outbox.RelayHooks{
					OnDead: func(context.Context, *outbox.Event, error) { dead.Add(1) },
				}),
			)
			if err := relay.RunOnce(context.Background()); err != nil {
				t.Fatalf("RunOnce: %v", err)
			}
			_, _, failures := store.snapshot()
			if len(failures) != 1 || failures[0].maxAttempts != 2 {
				t.Fatalf("failures = %+v, want MarkFailed(maxAttempts=2)", failures)
			}
			if dead.Load() != tc.wantDead {
				t.Fatalf("OnDead calls = %d, want %d", dead.Load(), tc.wantDead)
			}
		})
	}
}

func TestRelayLeaseLostDoesNotReportWriteBackFailureOrDead(t *testing.T) {
	captureOutboxLogs(t)
	for _, markFailure := range []bool{false, true} {
		name := "mark sent"
		if markFailure {
			name = "mark failed"
		}
		t.Run(name, func(t *testing.T) {
			store := newScriptedRelayStore(outbox.Event{ID: 71})
			if markFailure {
				store.onMarkFailed = func(
					context.Context, int64, time.Time, time.Time, error, int32,
				) error {
					return outbox.ErrLeaseLost
				}
			} else {
				store.onMarkSent = func(context.Context, int64, time.Time, time.Time) error {
					return outbox.ErrLeaseLost
				}
			}
			var leaseLost, writeBack, dead atomic.Int32
			relay := outbox.NewRelay(
				store,
				func(context.Context, *outbox.Event) error {
					if markFailure {
						return errors.New("temporary")
					}
					return nil
				},
				outbox.WithHooks(outbox.RelayHooks{
					OnLeaseLost:      func(context.Context, *outbox.Event) { leaseLost.Add(1) },
					OnWriteBackError: func(context.Context, *outbox.Event, error) { writeBack.Add(1) },
					OnDead:           func(context.Context, *outbox.Event, error) { dead.Add(1) },
				}),
			)
			if err := relay.RunOnce(context.Background()); err != nil {
				t.Fatalf("RunOnce: %v", err)
			}
			if leaseLost.Load() != 1 || writeBack.Load() != 0 || dead.Load() != 0 {
				t.Fatalf("leaseLost=%d writeBack=%d dead=%d", leaseLost.Load(), writeBack.Load(), dead.Load())
			}
		})
	}
}

func TestRelayReturnsMarkFailedWriteBackErrorWithoutDeadSignal(t *testing.T) {
	captureOutboxLogs(t)
	writeErr := errors.New("mark failed unavailable")
	store := newScriptedRelayStore(outbox.Event{ID: 72, Attempts: 4})
	store.onMarkFailed = func(
		context.Context, int64, time.Time, time.Time, error, int32,
	) error {
		return writeErr
	}
	var writeBack, dead atomic.Int32
	relay := outbox.NewRelay(
		store,
		func(context.Context, *outbox.Event) error { return errors.New("temporary") },
		outbox.WithHooks(outbox.RelayHooks{
			OnWriteBackError: func(context.Context, *outbox.Event, error) { writeBack.Add(1) },
			OnDead:           func(context.Context, *outbox.Event, error) { dead.Add(1) },
		}),
	)
	err := relay.RunOnce(context.Background())
	if !errors.Is(err, writeErr) {
		t.Fatalf("RunOnce error = %v, want %v", err, writeErr)
	}
	if writeBack.Load() != 1 || dead.Load() != 0 {
		t.Fatalf("writeBack=%d dead=%d", writeBack.Load(), dead.Load())
	}
}

func TestRelayFullBatchImmediatelyContinuesScheduler(t *testing.T) {
	store := newScriptedRelayStore(
		outbox.Event{ID: 81},
		outbox.Event{ID: 82},
		outbox.Event{ID: 83},
	)
	relay := outbox.NewRelay(
		store,
		func(context.Context, *outbox.Event) error { return nil },
		outbox.WithBatchSize(2),
		outbox.WithPollInterval(time.Hour),
	)
	relay.Start(context.Background())
	waitFor(t, "third event after full batch", func() bool {
		_, sent, _ := store.snapshot()
		return sent == 3
	})
	stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
	defer stopCancel()
	if err := relay.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestRelayFullBatchDoesNotOverrideStopCancellation(t *testing.T) {
	captureOutboxLogs(t)
	store := newScriptedRelayStore(
		outbox.Event{ID: 91},
		outbox.Event{ID: 92},
	)
	started := make(chan struct{})
	var startOnce sync.Once
	relay := outbox.NewRelay(
		store,
		func(ctx context.Context, _ *outbox.Event) error {
			startOnce.Do(func() { close(started) })
			<-ctx.Done()
			return ctx.Err()
		},
		outbox.WithBatchSize(1),
		outbox.WithPollInterval(time.Hour),
	)
	relay.Start(context.Background())
	<-started

	stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
	defer stopCancel()
	if err := relay.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	claims, _, failures := store.snapshot()
	if claims != 1 || len(failures) != 1 {
		t.Fatalf("claims=%d failures=%d, want canceled full batch to stop after one event", claims, len(failures))
	}
}
