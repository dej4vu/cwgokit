package outbox_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dej4vu/cwgokit/outbox"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// 测试用状态值故意不从 0 开始，验证库不依赖具体枚举值。
var testStatus = outbox.Status{Pending: 3, Sending: 4, Sent: 5, Dead: 6}

const outboxDDL = `
CREATE TABLE event_outbox (
	id            INTEGER PRIMARY KEY AUTOINCREMENT,
	topic         TEXT    NOT NULL,
	payload       BLOB    NOT NULL,
	status        INTEGER NOT NULL DEFAULT 3,
	attempts      INTEGER NOT NULL DEFAULT 0,
	next_retry_at DATETIME NULL,
	last_error    TEXT    NOT NULL DEFAULT '',
	sent_at       DATETIME NULL,
	created_at    DATETIME NOT NULL,
	updated_at    DATETIME NOT NULL
)`

func openTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(sqlite.Open("file:"+t.Name()+"?mode=memory&cache=shared"), &gorm.Config{
		Logger: logger.Discard,
	})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if err := db.Exec(outboxDDL).Error; err != nil {
		t.Fatalf("create table: %v", err)
	}
	return db
}

type outboxRow struct {
	ID          int64
	Topic       string
	Payload     []byte
	Status      int8
	Attempts    int32
	NextRetryAt *time.Time
	LastError   string
	SentAt      *time.Time
}

func insertEvent(t *testing.T, db *gorm.DB, payload string, status int8, nextRetryAt *time.Time) int64 {
	t.Helper()
	return insertEventAt(t, db, "next_retry_at", payload, status, nextRetryAt)
}

func insertEventAt(t *testing.T, db *gorm.DB, retryCol string, payload string, status int8, nextRetryAt *time.Time) int64 {
	t.Helper()
	now := time.Now().Truncate(time.Second)
	row := map[string]any{
		"topic":      "t",
		"payload":    []byte(payload),
		"status":     status,
		"attempts":   0,
		"created_at": now,
		"updated_at": now,
	}
	row[retryCol] = nextRetryAt
	if err := db.Table("event_outbox").Create(row).Error; err != nil {
		t.Fatalf("insert event: %v", err)
	}
	var id int64
	if err := db.Raw("SELECT id FROM event_outbox ORDER BY id DESC LIMIT 1").Scan(&id).Error; err != nil {
		t.Fatalf("last id: %v", err)
	}
	return id
}

func loadRow(t *testing.T, db *gorm.DB, id int64) outboxRow {
	t.Helper()
	var row outboxRow
	if err := db.Table("event_outbox").Where("id = ?", id).First(&row).Error; err != nil {
		t.Fatalf("load row %d: %v", id, err)
	}
	return row
}

func TestClaimReturnsNilWhenNothingDue(t *testing.T) {
	db := openTestDB(t)
	store := outbox.NewMySQLStore(db, "event_outbox", testStatus)

	future := time.Now().Add(time.Hour).Truncate(time.Second)
	insertEvent(t, db, "future", testStatus.Pending, &future)
	insertEvent(t, db, "sent", testStatus.Sent, nil)
	insertEvent(t, db, "dead", testStatus.Dead, nil)

	event, err := store.Claim(context.Background(), time.Now(), 30*time.Second)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if event != nil {
		t.Fatalf("expected nil event, got %+v", event)
	}
}

func TestClaimPendingAndMarkSent(t *testing.T) {
	db := openTestDB(t)
	store := outbox.NewMySQLStore(db, "event_outbox", testStatus)
	id := insertEvent(t, db, `{"a":1}`, testStatus.Pending, nil)

	now := time.Now().Truncate(time.Second)
	event, err := store.Claim(context.Background(), now, 30*time.Second)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if event == nil {
		t.Fatal("expected an event")
	}
	if event.ID != id || string(event.Payload) != `{"a":1}` {
		t.Fatalf("unexpected event: %+v", event)
	}
	if !event.LeaseUntil.Equal(now.Add(30 * time.Second)) {
		t.Fatalf("lease until = %v, want %v", event.LeaseUntil, now.Add(30*time.Second))
	}

	// 认领后状态为发送中，不会被再次认领。
	again, err := store.Claim(context.Background(), now.Add(time.Second), 30*time.Second)
	if err != nil {
		t.Fatalf("second claim: %v", err)
	}
	if again != nil {
		t.Fatalf("sending event must not be re-claimed before lease expiry: %+v", again)
	}
	row := loadRow(t, db, id)
	if row.Status != testStatus.Sending {
		t.Fatalf("status after claim = %d, want %d", row.Status, testStatus.Sending)
	}
	if row.NextRetryAt == nil || !row.NextRetryAt.Equal(event.LeaseUntil) {
		t.Fatalf("next_retry_at after claim = %v, want %v", row.NextRetryAt, event.LeaseUntil)
	}

	if err := store.MarkSent(context.Background(), id, event.LeaseUntil, now.Add(time.Second)); err != nil {
		t.Fatalf("mark sent: %v", err)
	}
	row = loadRow(t, db, id)
	if row.Status != testStatus.Sent || row.Attempts != 1 {
		t.Fatalf("after MarkSent: status=%d attempts=%d", row.Status, row.Attempts)
	}
	if row.NextRetryAt != nil || row.SentAt == nil {
		t.Fatalf("after MarkSent: next_retry_at=%v sent_at=%v", row.NextRetryAt, row.SentAt)
	}
}

func TestClaimOrdersByNextRetryAtThenID(t *testing.T) {
	db := openTestDB(t)
	store := outbox.NewMySQLStore(db, "event_outbox", testStatus)
	base := time.Now().Truncate(time.Second)
	later := base.Add(time.Minute)
	older := base.Add(-time.Minute)
	first := insertEvent(t, db, "older", testStatus.Pending, &older)
	second := insertEvent(t, db, "later", testStatus.Pending, &later)
	third := insertEvent(t, db, "same", testStatus.Pending, &older)

	event, err := store.Claim(context.Background(), base, 30*time.Second)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if event == nil || event.ID != first {
		t.Fatalf("expected oldest %d first, got %+v", first, event)
	}
	event, err = store.Claim(context.Background(), base, 30*time.Second)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	// next_retry_at 相同时按 id 升序；later 尚未到期。
	if event == nil || event.ID != third {
		t.Fatalf("expected id order %d, got %+v", third, event)
	}
	event, err = store.Claim(context.Background(), base, 30*time.Second)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if event != nil {
		t.Fatalf("future event %d must not be claimed: %+v", second, event)
	}
}

func TestClaimReclaimsExpiredLease(t *testing.T) {
	db := openTestDB(t)
	store := outbox.NewMySQLStore(db, "event_outbox", testStatus)
	id := insertEvent(t, db, "stuck", testStatus.Pending, nil)

	t0 := time.Now().Add(-2 * time.Minute).Truncate(time.Second)
	first, err := store.Claim(context.Background(), t0, time.Minute)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}

	// 租约过期后被重新认领，拿到新租约。
	t1 := t0.Add(90 * time.Second)
	second, err := store.Claim(context.Background(), t1, time.Minute)
	if err != nil {
		t.Fatalf("reclaim: %v", err)
	}
	if second == nil || second.ID != id {
		t.Fatalf("expected reclaim of %d, got %+v", id, second)
	}
	if !second.LeaseUntil.After(first.LeaseUntil) {
		t.Fatalf("new lease %v must be after old %v", second.LeaseUntil, first.LeaseUntil)
	}

	// 旧租约的写回必须被拒绝。
	err = store.MarkSent(context.Background(), id, first.LeaseUntil, t1)
	if !errors.Is(err, outbox.ErrLeaseLost) {
		t.Fatalf("MarkSent with stale lease = %v, want ErrLeaseLost", err)
	}
	err = store.MarkFailed(context.Background(), id, first.LeaseUntil, t1, errors.New("x"), 5)
	if !errors.Is(err, outbox.ErrLeaseLost) {
		t.Fatalf("MarkFailed with stale lease = %v, want ErrLeaseLost", err)
	}
	row := loadRow(t, db, id)
	if row.Status != testStatus.Sending || row.Attempts != 0 {
		t.Fatalf("stale writes must not land: status=%d attempts=%d", row.Status, row.Attempts)
	}
}

func TestMarkFailedBacksOffThenDead(t *testing.T) {
	db := openTestDB(t)
	store := outbox.NewMySQLStore(db, "event_outbox", testStatus)
	id := insertEvent(t, db, "flaky", testStatus.Pending, nil)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)
	cause := errors.New("kafka: broker unavailable")

	// 第 1 次失败：回到待发，next_retry_at = now + 1s。
	event, err := store.Claim(ctx, now, time.Minute)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if err := store.MarkFailed(ctx, id, event.LeaseUntil, now, cause, 3); err != nil {
		t.Fatalf("mark failed #1: %v", err)
	}
	row := loadRow(t, db, id)
	if row.Status != testStatus.Pending || row.Attempts != 1 {
		t.Fatalf("#1: status=%d attempts=%d", row.Status, row.Attempts)
	}
	if row.NextRetryAt == nil || !row.NextRetryAt.Equal(now.Add(time.Second)) {
		t.Fatalf("#1: next_retry_at=%v, want %v", row.NextRetryAt, now.Add(time.Second))
	}
	if row.LastError != cause.Error() {
		t.Fatalf("#1: last_error=%q", row.LastError)
	}

	// 退避期内不会被认领。
	if e, err := store.Claim(ctx, now.Add(500*time.Millisecond), time.Minute); err != nil || e != nil {
		t.Fatalf("must not claim during backoff: event=%+v err=%v", e, err)
	}

	// 第 2 次失败：next_retry_at = now2 + 2s。
	now2 := now.Add(time.Second)
	event, err = store.Claim(ctx, now2, time.Minute)
	if err != nil {
		t.Fatalf("claim #2: %v", err)
	}
	if err := store.MarkFailed(ctx, id, event.LeaseUntil, now2, cause, 3); err != nil {
		t.Fatalf("mark failed #2: %v", err)
	}
	row = loadRow(t, db, id)
	if row.Status != testStatus.Pending || row.Attempts != 2 {
		t.Fatalf("#2: status=%d attempts=%d", row.Status, row.Attempts)
	}
	if row.NextRetryAt == nil || !row.NextRetryAt.Equal(now2.Add(2*time.Second)) {
		t.Fatalf("#2: next_retry_at=%v, want %v", row.NextRetryAt, now2.Add(2*time.Second))
	}

	// 第 3 次失败达到 maxAttempts：进入死信，next_retry_at 清空。
	now3 := now2.Add(2 * time.Second)
	event, err = store.Claim(ctx, now3, time.Minute)
	if err != nil {
		t.Fatalf("claim #3: %v", err)
	}
	if err := store.MarkFailed(ctx, id, event.LeaseUntil, now3, cause, 3); err != nil {
		t.Fatalf("mark failed #3: %v", err)
	}
	row = loadRow(t, db, id)
	if row.Status != testStatus.Dead || row.Attempts != 3 || row.NextRetryAt != nil {
		t.Fatalf("#3: status=%d attempts=%d next=%v", row.Status, row.Attempts, row.NextRetryAt)
	}
}

func TestMarkFailedTruncatesErrorByRune(t *testing.T) {
	db := openTestDB(t)
	store := outbox.NewMySQLStore(db, "event_outbox", testStatus, outbox.WithErrorLimit(5))
	id := insertEvent(t, db, "long", testStatus.Pending, nil)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)
	event, err := store.Claim(ctx, now, time.Minute)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	// 10 个汉字 = 30 字节，按 rune 截断应保留 5 个而不是在多字节中间切断。
	if err := store.MarkFailed(ctx, id, event.LeaseUntil, now, errors.New(strings.Repeat("错", 10)), 1); err != nil {
		t.Fatalf("mark failed: %v", err)
	}
	row := loadRow(t, db, id)
	if row.LastError != strings.Repeat("错", 5) {
		t.Fatalf("last_error=%q", row.LastError)
	}
}

func TestMarkFailedUnknownID(t *testing.T) {
	db := openTestDB(t)
	store := outbox.NewMySQLStore(db, "event_outbox", testStatus)
	err := store.MarkFailed(context.Background(), 9999, time.Now(), time.Now(), errors.New("x"), 3)
	if !errors.Is(err, outbox.ErrLeaseLost) {
		t.Fatalf("MarkFailed on missing row = %v, want ErrLeaseLost", err)
	}
}

func TestMarkSentUnknownID(t *testing.T) {
	db := openTestDB(t)
	store := outbox.NewMySQLStore(db, "event_outbox", testStatus)
	err := store.MarkSent(context.Background(), 9999, time.Now(), time.Now())
	if !errors.Is(err, outbox.ErrLeaseLost) {
		t.Fatalf("MarkSent on missing row = %v, want ErrLeaseLost", err)
	}
}

func TestWithColumns(t *testing.T) {
	db := openTestDB(t)
	if err := db.Exec(`ALTER TABLE event_outbox RENAME COLUMN next_retry_at TO retry_at`).Error; err != nil {
		t.Fatalf("rename: %v", err)
	}
	store := outbox.NewMySQLStore(db, "event_outbox", testStatus, outbox.WithColumns(outbox.Columns{
		NextRetryAt: "retry_at",
	}))
	id := insertEventAt(t, db, "retry_at", "renamed", testStatus.Pending, nil)

	now := time.Now().Truncate(time.Second)
	event, err := store.Claim(context.Background(), now, time.Minute)
	if err != nil {
		t.Fatalf("claim with renamed column: %v", err)
	}
	if event == nil || event.ID != id {
		t.Fatalf("expected event %d, got %+v", id, event)
	}
	if err := store.MarkSent(context.Background(), id, event.LeaseUntil, now); err != nil {
		t.Fatalf("mark sent with renamed column: %v", err)
	}
}

func TestWithBackoff(t *testing.T) {
	db := openTestDB(t)
	var seen []int32
	store := outbox.NewMySQLStore(db, "event_outbox", testStatus, outbox.WithBackoff(func(attempts int32) time.Duration {
		seen = append(seen, attempts)
		return 7 * time.Minute
	}))
	id := insertEvent(t, db, "custom", testStatus.Pending, nil)

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)
	event, err := store.Claim(ctx, now, time.Minute)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if err := store.MarkFailed(ctx, id, event.LeaseUntil, now, errors.New("x"), 5); err != nil {
		t.Fatalf("mark failed: %v", err)
	}
	row := loadRow(t, db, id)
	if row.NextRetryAt == nil || !row.NextRetryAt.Equal(now.Add(7*time.Minute)) {
		t.Fatalf("custom backoff not applied: %v", row.NextRetryAt)
	}
	if len(seen) != 1 || seen[0] != 1 {
		t.Fatalf("backoff called with %v, want [1]", seen)
	}
}

func TestNewMySQLStoreAcceptsValidIdentifiers(t *testing.T) {
	db := openTestDB(t)
	// 刻意不触库：只验证构造期校验通过。
	for _, table := range []string{"event_outbox", "_t", "T1", "a_b_c9"} {
		store := outbox.NewMySQLStore(db, table, testStatus, outbox.WithColumns(outbox.Columns{
			ID:          "id",
			Status:      "state",
			Attempts:    "tries",
			NextRetryAt: "retry_at",
			UpdatedAt:   "updated_at",
		}))
		if store == nil {
			t.Fatalf("table %q: store is nil", table)
		}
	}
}

func TestNewMySQLStoreRejectsInvalidIdentifiers(t *testing.T) {
	db := openTestDB(t)
	badTables := []string{
		"",
		"event outbox",
		"event_outbox; DROP TABLE users",
		"event_outbox--",
		"`event_outbox`",
		"1event_outbox",
		"schema.event_outbox",
		"event_outbox\x00",
	}
	for _, table := range badTables {
		func() {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatalf("table %q: expected panic", table)
				}
				if !strings.Contains(fmt.Sprint(r), "invalid table name") {
					t.Fatalf("table %q: unexpected panic %v", table, r)
				}
			}()
			outbox.NewMySQLStore(db, table, testStatus)
		}()
	}
}

func TestNewMySQLStoreRejectsInvalidColumns(t *testing.T) {
	db := openTestDB(t)
	cases := []struct {
		name string
		cols outbox.Columns
	}{
		{"ID with space", outbox.Columns{ID: "i d"}},
		{"Status with semicolon", outbox.Columns{Status: "status;--"}},
		{"Attempts backticked", outbox.Columns{Attempts: "`attempts`"}},
		{"NextRetryAt leading digit", outbox.Columns{NextRetryAt: "1retry"}},
		{"UpdatedAt schema qualified", outbox.Columns{UpdatedAt: "t.updated_at"}},
	}
	for _, c := range cases {
		func() {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatalf("%s: expected panic", c.name)
				}
				if !strings.Contains(fmt.Sprint(r), "invalid column") {
					t.Fatalf("%s: unexpected panic %v", c.name, r)
				}
			}()
			outbox.NewMySQLStore(db, "event_outbox", testStatus, outbox.WithColumns(c.cols))
		}()
	}
}

func TestNewMySQLStoreEmptyColumnsKeepDefaults(t *testing.T) {
	db := openTestDB(t)
	// WithColumns 传零值：所有空字段应保持默认列名，构造成功且可用。
	store := outbox.NewMySQLStore(db, "event_outbox", testStatus, outbox.WithColumns(outbox.Columns{}))
	id := insertEvent(t, db, "defaults", testStatus.Pending, nil)
	now := time.Now().Truncate(time.Second)
	event, err := store.Claim(context.Background(), now, time.Minute)
	if err != nil {
		t.Fatalf("claim with default columns: %v", err)
	}
	if event == nil || event.ID != id {
		t.Fatalf("expected event %d, got %+v", id, event)
	}
}

func TestClaimReturnsExtraColumns(t *testing.T) {
	db := openTestDB(t)
	if err := db.Exec(`ALTER TABLE event_outbox ADD COLUMN aggregate_id TEXT NOT NULL DEFAULT ''`).Error; err != nil {
		t.Fatalf("add column: %v", err)
	}
	store := outbox.NewMySQLStore(db, "event_outbox", testStatus,
		outbox.WithExtraColumns("topic", "aggregate_id"))

	now := time.Now().Truncate(time.Second)
	if err := db.Exec(`INSERT INTO event_outbox
		(topic, aggregate_id, payload, status, attempts, created_at, updated_at)
		VALUES (?, ?, ?, ?, 0, ?, ?)`,
		"order.paid", "ord-42", []byte(`{"a":1}`), testStatus.Pending, now, now).Error; err != nil {
		t.Fatalf("insert: %v", err)
	}

	event, err := store.Claim(context.Background(), now, time.Minute)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if event == nil {
		t.Fatal("expected an event")
	}
	if event.Extras["topic"] != "order.paid" || event.Extras["aggregate_id"] != "ord-42" {
		t.Fatalf("extras = %v", event.Extras)
	}
	if len(event.Extras) != 2 {
		t.Fatalf("expected exactly 2 extras, got %v", event.Extras)
	}
}

func TestClaimWithoutExtraColumnsLeavesExtrasNil(t *testing.T) {
	db := openTestDB(t)
	store := outbox.NewMySQLStore(db, "event_outbox", testStatus)
	insertEvent(t, db, "plain", testStatus.Pending, nil)

	event, err := store.Claim(context.Background(), time.Now(), time.Minute)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if event == nil {
		t.Fatal("expected an event")
	}
	if event.Extras != nil {
		t.Fatalf("Extras must be nil when no extra columns declared, got %v", event.Extras)
	}
}

func TestClaimExtraColumnNullReadsAsEmptyString(t *testing.T) {
	db := openTestDB(t)
	if err := db.Exec(`ALTER TABLE event_outbox ADD COLUMN nullable_col TEXT NULL`).Error; err != nil {
		t.Fatalf("add column: %v", err)
	}
	store := outbox.NewMySQLStore(db, "event_outbox", testStatus, outbox.WithExtraColumns("nullable_col"))
	id := insertEvent(t, db, "null-extra", testStatus.Pending, nil)
	if err := db.Exec(`UPDATE event_outbox SET nullable_col = NULL WHERE id = ?`, id).Error; err != nil {
		t.Fatalf("set null: %v", err)
	}

	event, err := store.Claim(context.Background(), time.Now(), time.Minute)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if event == nil {
		t.Fatal("expected an event")
	}
	val, ok := event.Extras["nullable_col"]
	if !ok {
		t.Fatal("declared extra column missing from Extras")
	}
	if val != "" {
		t.Fatalf("NULL must read as empty string, got %q", val)
	}
}

func TestNewMySQLStoreRejectsInvalidExtraColumn(t *testing.T) {
	db := openTestDB(t)
	for _, col := range []string{"to pic", "topic;--", "`topic`", "1topic", ""} {
		if col == "" {
			// 空字符串被 WithExtraColumns 静默忽略，不应 panic。
			store := outbox.NewMySQLStore(db, "event_outbox", testStatus, outbox.WithExtraColumns(col))
			if store == nil {
				t.Fatal("empty extra column must be ignored, not rejected")
			}
			continue
		}
		func() {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatalf("extra column %q: expected panic", col)
				}
				if !strings.Contains(fmt.Sprint(r), "invalid extra column") {
					t.Fatalf("extra column %q: unexpected panic %v", col, r)
				}
			}()
			outbox.NewMySQLStore(db, "event_outbox", testStatus, outbox.WithExtraColumns(col))
		}()
	}
}

func TestNewMySQLStoreRejectsNilDB(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic for nil db")
		}
	}()
	outbox.NewMySQLStore(nil, "event_outbox", testStatus)
}

func TestNewMySQLStoreRejectsSingleClaimReclaimInterval(t *testing.T) {
	db := openTestDB(t)
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic for reclaim interval 1")
		}
	}()
	outbox.NewMySQLStore(db, "event_outbox", testStatus, outbox.WithReclaimEvery(1))
}

func TestClaimRejectsLeaseShorterThanOneSecond(t *testing.T) {
	db := openTestDB(t)
	store := outbox.NewMySQLStore(db, "event_outbox", testStatus)
	_, err := store.Claim(context.Background(), time.Now(), 999*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "at least 1s") {
		t.Fatalf("Claim lease error = %v, want explicit minimum lease error", err)
	}
}

func TestClaimRotatesExpiredSendingWithDuePending(t *testing.T) {
	db := openTestDB(t)
	now := time.Now().Truncate(time.Second)
	expiredAt := now.Add(-time.Minute)
	expiredID := insertEvent(t, db, "expired", testStatus.Sending, &expiredAt)
	pending1 := insertEvent(t, db, "pending-1", testStatus.Pending, nil)
	pending2 := insertEvent(t, db, "pending-2", testStatus.Pending, nil)
	store := outbox.NewMySQLStore(
		db, "event_outbox", testStatus,
		outbox.WithReclaimEvery(2),
	)

	first, err := store.Claim(context.Background(), now, time.Minute)
	if err != nil {
		t.Fatalf("first claim: %v", err)
	}
	if first == nil || first.ID != pending1 {
		t.Fatalf("first claim = %+v, want pending %d", first, pending1)
	}
	second, err := store.Claim(context.Background(), now, time.Minute)
	if err != nil {
		t.Fatalf("second claim: %v", err)
	}
	if second == nil || second.ID != expiredID {
		t.Fatalf("second claim = %+v, want expired sending %d", second, expiredID)
	}
	third, err := store.Claim(context.Background(), now, time.Minute)
	if err != nil {
		t.Fatalf("third claim: %v", err)
	}
	if third == nil || third.ID != pending2 {
		t.Fatalf("third claim = %+v, want remaining pending %d", third, pending2)
	}
}
