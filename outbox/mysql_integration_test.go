//go:build integration

package outbox_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dej4vu/cwgokit/outbox"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// 集成测试：需要 MySQL 8，DSN 通过 CWGOKIT_MYSQL_DSN 指定，未设置时跳过。
//
//	CWGOKIT_MYSQL_DSN='root:root@tcp(127.0.0.1:13306)/cwgokit_test?parseTime=true&loc=Local' \
//	  go test -tags=integration ./outbox/

const mysqlOutboxDDL = `
CREATE TABLE IF NOT EXISTS event_outbox_it (
	id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
	topic         VARCHAR(128)    NOT NULL,
	aggregate_id  VARCHAR(64)     NOT NULL DEFAULT '',
	payload       LONGBLOB        NOT NULL,
	status        TINYINT         NOT NULL DEFAULT 0,
	attempts      INT             NOT NULL DEFAULT 0,
	next_retry_at DATETIME        NULL DEFAULT NULL,
	last_error    VARCHAR(1024)   NOT NULL DEFAULT '',
	sent_at       DATETIME        NULL DEFAULT NULL,
	created_at    DATETIME        NOT NULL,
	updated_at    DATETIME        NOT NULL,
	PRIMARY KEY (id),
	KEY idx_status_next_retry (status, next_retry_at, id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4`

func openMySQL(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := os.Getenv("CWGOKIT_MYSQL_DSN")
	if dsn == "" {
		t.Skip("CWGOKIT_MYSQL_DSN not set, skip MySQL integration test")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatalf("open mysql: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("sql db: %v", err)
	}
	// 并发 claim 需要至少两个独立连接；SKIP LOCKED 的行为依赖连接各自的会话。
	sqlDB.SetMaxOpenConns(8)
	sqlDB.SetMaxIdleConns(8)
	// 测试表只属于集成测试，先删再建，避免旧版 DDL 残留（CREATE IF NOT EXISTS 不会补列）。
	if err := db.Exec("DROP TABLE IF EXISTS event_outbox_it").Error; err != nil {
		t.Fatalf("drop table: %v", err)
	}
	if err := db.Exec(mysqlOutboxDDL).Error; err != nil {
		t.Fatalf("create table: %v", err)
	}
	return db
}

func insertMySQLEvent(t *testing.T, db *gorm.DB, payload string, status int8, nextRetryAt *time.Time) int64 {
	t.Helper()
	now := time.Now().Truncate(time.Second)
	row := map[string]any{
		"topic":         "t",
		"payload":       []byte(payload),
		"status":        status,
		"attempts":      0,
		"next_retry_at": nextRetryAt,
		"created_at":    now,
		"updated_at":    now,
	}
	if err := db.Table("event_outbox_it").Create(row).Error; err != nil {
		t.Fatalf("insert event: %v", err)
	}
	var id int64
	if err := db.Raw("SELECT id FROM event_outbox_it ORDER BY id DESC LIMIT 1").Scan(&id).Error; err != nil {
		t.Fatalf("last id: %v", err)
	}
	return id
}

// TestMySQLClaimReturnsExtraColumns 验证附加列随 Event 带回（topic / 分区键）。
func TestMySQLClaimReturnsExtraColumns(t *testing.T) {
	db := openMySQL(t)
	store := outbox.NewMySQLStore(db, "event_outbox_it", outbox.Status{Pending: 0, Sending: 1, Sent: 2, Dead: 3},
		outbox.WithExtraColumns("topic", "aggregate_id"))

	now := time.Now().Truncate(time.Second)
	if err := db.Exec(`INSERT INTO event_outbox_it
		(topic, aggregate_id, payload, status, attempts, created_at, updated_at)
		VALUES (?, ?, ?, 0, 0, ?, ?)`,
		"order.paid", "ord-42", []byte(`{"a":1}`), now, now).Error; err != nil {
		t.Fatalf("insert: %v", err)
	}

	event, err := store.Claim(context.Background(), now, time.Minute)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if event == nil {
		t.Fatal("expected an event")
	}
	if event.Extras["topic"] != "order.paid" {
		t.Errorf("Extras[topic] = %q", event.Extras["topic"])
	}
	if event.Extras["aggregate_id"] != "ord-42" {
		t.Errorf("Extras[aggregate_id] = %q", event.Extras["aggregate_id"])
	}
	if event.Attempts != 0 || string(event.Payload) != `{"a":1}` {
		t.Errorf("fixed columns broken: attempts=%d payload=%q", event.Attempts, event.Payload)
	}
}

// TestMySQLClaimSkipLockedIsExclusive 验证：一个连接持有行锁时，另一个连接的
// SKIP LOCKED 立即返回而不是阻塞，且不会拿到同一行。
func TestMySQLClaimSkipLockedIsExclusive(t *testing.T) {
	db := openMySQL(t)
	store := outbox.NewMySQLStore(db, "event_outbox_it", outbox.Status{Pending: 0, Sending: 1, Sent: 2, Dead: 3})
	id := insertMySQLEvent(t, db, "locked", 0, nil)

	// 连接 A：手工开启事务并锁住该行，模拟另一个实例正在认领但尚未提交。
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("sql db: %v", err)
	}
	connA, err := sqlDB.Conn(context.Background())
	if err != nil {
		t.Fatalf("conn A: %v", err)
	}
	defer connA.Close()
	txA, err := connA.BeginTx(context.Background(), &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("begin tx A: %v", err)
	}
	var lockedID int64
	if err := txA.QueryRowContext(context.Background(),
		"SELECT id FROM event_outbox_it WHERE id = ? FOR UPDATE", id).Scan(&lockedID); err != nil {
		t.Fatalf("lock row: %v", err)
	}

	// 连接 B：SKIP LOCKED 必须立即返回空，不能被 A 阻塞。
	done := make(chan error, 1)
	var event *outbox.Event
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		e, err := store.Claim(ctx, time.Now(), time.Minute)
		event = e
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("claim under foreign lock: %v", err)
		}
		if event != nil {
			t.Fatalf("SKIP LOCKED must skip the row held by another connection, got %+v", event)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("claim blocked on a locked row; SKIP LOCKED is not effective")
	}

	// A 提交后，B 可以正常认领。
	if err := txA.Commit(); err != nil {
		t.Fatalf("commit tx A: %v", err)
	}
	event, err = store.Claim(context.Background(), time.Now(), time.Minute)
	if err != nil {
		t.Fatalf("claim after commit: %v", err)
	}
	if event == nil || event.ID != id {
		t.Fatalf("expected to claim %d after lock release, got %+v", id, event)
	}
}

// TestMySQLConcurrentClaimOnlyOneWins 两连接并发认领同一行，恰好一个成功。
func TestMySQLConcurrentClaimOnlyOneWins(t *testing.T) {
	db := openMySQL(t)
	store := outbox.NewMySQLStore(db, "event_outbox_it", outbox.Status{Pending: 0, Sending: 1, Sent: 2, Dead: 3})
	id := insertMySQLEvent(t, db, "race", 0, nil)

	const workers = 8
	start := make(chan struct{})
	results := make(chan *outbox.Event, workers)
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			e, err := store.Claim(context.Background(), time.Now(), time.Minute)
			if err != nil {
				errs <- err
				return
			}
			results <- e
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	close(errs)

	for err := range errs {
		t.Fatalf("concurrent claim: %v", err)
	}
	var winners int
	for e := range results {
		if e != nil {
			winners++
			if e.ID != id {
				t.Fatalf("claimed unexpected row %+v", e)
			}
		}
	}
	if winners != 1 {
		t.Fatalf("expected exactly one claim winner, got %d", winners)
	}
}

// TestMySQLLeaseExpiryAndStaleWrite 租约过期可被重新认领，旧租约的写回被拒绝。
func TestMySQLLeaseExpiryAndStaleWrite(t *testing.T) {
	db := openMySQL(t)
	store := outbox.NewMySQLStore(db, "event_outbox_it", outbox.Status{Pending: 0, Sending: 1, Sent: 2, Dead: 3})
	id := insertMySQLEvent(t, db, "stale", 0, nil)

	now := time.Now().Truncate(time.Second)
	first, err := store.Claim(context.Background(), now, 2*time.Second)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if first == nil {
		t.Fatal("expected first claim")
	}

	// 租约内再次认领：应被跳过。
	if e, err := store.Claim(context.Background(), now.Add(time.Second), 2*time.Second); err != nil || e != nil {
		t.Fatalf("must not reclaim inside lease: event=%+v err=%v", e, err)
	}

	// 等真实时间越过租约后重新认领。
	time.Sleep(2500 * time.Millisecond)
	second, err := store.Claim(context.Background(), time.Now(), time.Minute)
	if err != nil {
		t.Fatalf("reclaim after lease expiry: %v", err)
	}
	if second == nil || second.ID != id {
		t.Fatalf("expected reclaim of %d after expiry, got %+v", id, second)
	}

	// 旧租约的 MarkSent / MarkFailed 都必须被拒绝。
	if err := store.MarkSent(context.Background(), id, first.LeaseUntil, time.Now()); !errors.Is(err, outbox.ErrLeaseLost) {
		t.Fatalf("MarkSent with stale lease = %v, want ErrLeaseLost", err)
	}
	if err := store.MarkFailed(context.Background(), id, first.LeaseUntil, time.Now(), errors.New("x"), 5); !errors.Is(err, outbox.ErrLeaseLost) {
		t.Fatalf("MarkFailed with stale lease = %v, want ErrLeaseLost", err)
	}
	// 新租约持有者仍可正常写回。
	if err := store.MarkSent(context.Background(), id, second.LeaseUntil, time.Now()); err != nil {
		t.Fatalf("MarkSent with current lease: %v", err)
	}
}

// TestMySQLClaimDoesNotTakeGapLock 验证 READ COMMITTED 下认领不会在待发区间加间隙锁，
// 业务事务里的新事件插入不会被阻塞。
func TestMySQLClaimDoesNotTakeGapLock(t *testing.T) {
	db := openMySQL(t)
	_ = insertMySQLEvent(t, db, "seed", 0, nil)

	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("sql db: %v", err)
	}
	// 连接 A：模拟一个正在进行认领的事务，持有行锁但不提交。
	connA, err := sqlDB.Conn(context.Background())
	if err != nil {
		t.Fatalf("conn A: %v", err)
	}
	defer connA.Close()
	txA, err := connA.BeginTx(context.Background(), &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("begin tx A: %v", err)
	}
	defer txA.Rollback() //nolint:errcheck
	var id int64
	if err := txA.QueryRowContext(context.Background(),
		"SELECT id FROM event_outbox_it WHERE status = 0 ORDER BY next_retry_at, id LIMIT 1 FOR UPDATE SKIP LOCKED",
	).Scan(&id); err != nil {
		t.Fatalf("lock row: %v", err)
	}

	// 连接 B：向同一区间插入新事件，不应被 A 的范围锁阻塞。
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		now := time.Now().Truncate(time.Second)
		done <- db.WithContext(ctx).Exec(
			"INSERT INTO event_outbox_it (topic, payload, status, attempts, created_at, updated_at) VALUES (?, ?, 0, 0, ?, ?)",
			"t", []byte("new"), now, now,
		).Error
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("insert blocked by claim transaction (gap lock?): %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("insert blocked; claim transaction is taking gap locks under READ COMMITTED")
	}
}

// TestMySQLClaimUsesStatusIndex 用 EXPLAIN 确认认领查询走 (status, next_retry_at, id) 索引且无 filesort。
func TestMySQLClaimUsesStatusIndex(t *testing.T) {
	db := openMySQL(t)
	rows, err := db.Raw(`EXPLAIN SELECT id FROM event_outbox_it
		WHERE status = 0 AND (next_retry_at IS NULL OR next_retry_at <= ?)
		ORDER BY next_retry_at ASC, id ASC LIMIT 1 FOR UPDATE SKIP LOCKED`,
		time.Now()).Rows()
	if err != nil {
		t.Fatalf("explain: %v", err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("columns: %v", err)
	}
	idx := map[string]int{}
	for i, c := range cols {
		idx[c] = i
	}
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("scan: %v", err)
		}
		key := vals[idx["key"]].String
		extra := vals[idx["Extra"]].String
		t.Logf("key=%q extra=%q", key, extra)
		if key != "idx_status_next_retry" {
			t.Errorf("expected idx_status_next_retry, got key=%q", key)
		}
		if strings.Contains(extra, "Using filesort") {
			t.Errorf("claim query must not filesort, extra=%q", extra)
		}
	}
}

func TestMySQLConcurrentClaimRotatesExpiredSendingWithPending(t *testing.T) {
	db := openMySQL(t)
	now := time.Now().Truncate(time.Second)
	expiredAt := now.Add(-time.Hour)
	for i := range 20 {
		insertMySQLEvent(t, db, fmt.Sprintf("expired-%d", i), 1, &expiredAt)
	}
	for i := range 100 {
		insertMySQLEvent(t, db, fmt.Sprintf("pending-%d", i), 0, nil)
	}
	store := outbox.NewMySQLStore(
		db,
		"event_outbox_it",
		outbox.Status{Pending: 0, Sending: 1, Sent: 2, Dead: 3},
		outbox.WithReclaimEvery(2),
	)

	const (
		workers    = 4
		claimLimit = 64
	)
	type claimResult struct {
		event *outbox.Event
		err   error
	}
	results := make(chan claimResult, claimLimit)
	var next atomic.Int32
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if next.Add(1) > claimLimit {
					return
				}
				event, err := store.Claim(context.Background(), now, time.Minute)
				results <- claimResult{event: event, err: err}
				if err != nil || event == nil {
					return
				}
			}
		}()
	}
	wg.Wait()
	close(results)

	var expiredClaims, pendingClaims int
	ids := make(map[int64]struct{}, claimLimit)
	for result := range results {
		if result.err != nil {
			t.Fatalf("claim: %v", result.err)
		}
		if result.event == nil {
			continue
		}
		if _, duplicate := ids[result.event.ID]; duplicate {
			t.Fatalf("event %d claimed more than once", result.event.ID)
		}
		ids[result.event.ID] = struct{}{}
		switch {
		case strings.HasPrefix(string(result.event.Payload), "expired-"):
			expiredClaims++
		case strings.HasPrefix(string(result.event.Payload), "pending-"):
			pendingClaims++
		}
	}
	if expiredClaims == 0 {
		t.Fatal("expired sending events starved under continuous pending load")
	}
	if pendingClaims == 0 {
		t.Fatal("pending events starved while reclaim rotation was active")
	}
}
