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
