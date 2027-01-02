package outbox

import (
	"testing"
	"time"
)

func TestDefaultBackoff(t *testing.T) {
	cases := []struct {
		attempts int32
		want     time.Duration
	}{
		{attempts: -1, want: time.Second},
		{attempts: 0, want: time.Second},
		{attempts: 1, want: time.Second},
		{attempts: 2, want: 2 * time.Second},
		{attempts: 3, want: 4 * time.Second},
		{attempts: 6, want: 32 * time.Second},
		{attempts: 7, want: 60 * time.Second},
		{attempts: 30, want: 60 * time.Second},
	}
	for _, c := range cases {
		if got := defaultBackoff(c.attempts); got != c.want {
			t.Errorf("defaultBackoff(%d) = %v, want %v", c.attempts, got, c.want)
		}
	}
}

func TestExponentialBackoffWithJitter(t *testing.T) {
	backoff := ExponentialBackoffWithJitter(10*time.Second, time.Minute)
	cases := []struct {
		attempts int32
		full     time.Duration
	}{
		{attempts: -1, full: 10 * time.Second},
		{attempts: 1, full: 10 * time.Second},
		{attempts: 2, full: 20 * time.Second},
		{attempts: 3, full: 40 * time.Second},
		{attempts: 4, full: time.Minute},
		{attempts: 30, full: time.Minute},
	}
	for _, c := range cases {
		for range 20 {
			got := backoff(c.attempts)
			if got < c.full/2 || got > c.full {
				t.Fatalf(
					"backoff(%d) = %s, want within [%s, %s]",
					c.attempts, got, c.full/2, c.full,
				)
			}
		}
	}
}

func TestExponentialBackoffWithJitterRejectsInvalidBounds(t *testing.T) {
	for _, tc := range []struct {
		name      string
		base, max time.Duration
	}{
		{name: "zero base", base: 0, max: time.Second},
		{name: "negative base", base: -time.Second, max: time.Second},
		{name: "max below base", base: time.Second, max: time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("expected panic")
				}
			}()
			ExponentialBackoffWithJitter(tc.base, tc.max)
		})
	}
}

func TestTruncateRunes(t *testing.T) {
	if got := truncateRunes("abcdef", 3); got != "abc" {
		t.Errorf("truncateRunes ascii = %q", got)
	}
	if got := truncateRunes("汉字汉字", 3); got != "汉字汉" {
		t.Errorf("truncateRunes must cut by rune, got %q", got)
	}
	if got := truncateRunes("abc", 10); got != "abc" {
		t.Errorf("short input must be unchanged, got %q", got)
	}
	if got := truncateRunes("abc", 0); got != "" {
		t.Errorf("non-positive limit must return empty, got %q", got)
	}
}

func TestRowLockClause(t *testing.T) {
	if got := rowLockClause(" FOR UPDATE SKIP LOCKED"); got != " FOR UPDATE" {
		t.Errorf("mysql row lock = %q", got)
	}
	if got := rowLockClause(""); got != "" {
		t.Errorf("sqlite row lock = %q", got)
	}
}

func TestDefaultColumns(t *testing.T) {
	cols := DefaultColumns()
	if cols != (Columns{ID: "id", Status: "status", Attempts: "attempts", NextRetryAt: "next_retry_at", UpdatedAt: "updated_at"}) {
		t.Errorf("DefaultColumns = %+v", cols)
	}
}
