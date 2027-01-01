package outbox

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"time"

	"gorm.io/gorm"
)

// ErrLeaseLost 表示认领租约已失效（被其他实例接管或已被标记完成），本次不得再改写该行。
var ErrLeaseLost = errors.New("outbox lease lost")

// errorLimit 是 last_error 的默认截断长度（按 rune 计）。
const errorLimit = 1024

// identifierPattern 约束表名与列名。它们来自构造参数并直接拼进 SQL，
// 只允许字母、数字、下划线且不以数字开头；不做转义，不合法直接拒绝。
var identifierPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// Columns 是 Store 使用的列名。业务表列名与默认值不同时用 WithColumns 覆盖。
// ID / Status / Attempts / NextRetryAt / UpdatedAt 参与查询与写回；
// Payload / LastError / SentAt 固定使用同名列，不可映射。
//
// 列名会直接拼进 SQL，因此只允许匹配 ^[A-Za-z_][A-Za-z0-9_]*$ 的标识符，
// 不合法时 NewStore 直接 panic。保留字（如 order、key）不在拒绝范围内，
// 但业务表应避免使用，Store 不会为它们加反引号。
type Columns struct {
	ID          string
	Status      string
	Attempts    string
	NextRetryAt string
	UpdatedAt   string
}

// DefaultColumns 是默认列名。
func DefaultColumns() Columns {
	return Columns{
		ID:          "id",
		Status:      "status",
		Attempts:    "attempts",
		NextRetryAt: "next_retry_at",
		UpdatedAt:   "updated_at",
	}
}

// Status 是业务侧的状态枚举值，由业务定义，库不预设具体数值。
// Pending / Sending / Sent / Dead 分别对应待发、发送中、已发送、死信。
type Status struct {
	Pending int8
	Sending int8
	Sent    int8
	Dead    int8
}

// BackoffFunc 根据已尝试次数返回下一次重试的等待时长。
type BackoffFunc func(attempts int32) time.Duration

// Event 是一次认领得到的事件。Payload 原样返回，库不反序列化业务结构。
//
// Extras 是通过 WithExtraColumns 声明的附加列，key 为列名、value 为列的字符串值
// （NULL 读作空串）。未声明附加列时 Extras 为 nil。
type Event struct {
	ID         int64
	Payload    []byte
	Attempts   int32
	LeaseUntil time.Time
	Extras     map[string]string
}

// Store 基于一张业务自建的 outbox 表完成事件认领与租约写回。
//
// 多实例并发认领由 FOR UPDATE SKIP LOCKED 互斥；实例崩溃后租约过期的
// 发送中行会被重新认领。库只提供单条认领与写回，投递循环由业务实现。
type Store struct {
	db         *gorm.DB
	table      string
	cols       Columns
	status     Status
	backoff    BackoffFunc
	errorLimit int
	lockClause string
	extras     []string
}

// StoreOption 配置 Store。
type StoreOption func(*Store)

// WithColumns 覆盖列名。空字符串字段保持默认值。
// 非法列名在 NewStore 中 panic，见 Columns 的说明。
func WithColumns(cols Columns) StoreOption {
	return func(s *Store) {
		if cols.ID != "" {
			s.cols.ID = cols.ID
		}
		if cols.Status != "" {
			s.cols.Status = cols.Status
		}
		if cols.Attempts != "" {
			s.cols.Attempts = cols.Attempts
		}
		if cols.NextRetryAt != "" {
			s.cols.NextRetryAt = cols.NextRetryAt
		}
		if cols.UpdatedAt != "" {
			s.cols.UpdatedAt = cols.UpdatedAt
		}
	}
}

// WithBackoff 替换重试退避。传入 nil 时保持默认的指数退避。
func WithBackoff(fn BackoffFunc) StoreOption {
	return func(s *Store) {
		if fn != nil {
			s.backoff = fn
		}
	}
}

// WithErrorLimit 设置 last_error 的最大长度（按 rune 计），非正值保持默认 1024。
func WithErrorLimit(n int) StoreOption {
	return func(s *Store) {
		if n > 0 {
			s.errorLimit = n
		}
	}
}

// WithExtraColumns 声明需要随 Event 原样带出的附加列，例如 topic、aggregate_id。
//
// Claim 会在固定列之后读取这些列，按列名放入 Event.Extras。列名受与表名相同的
// 标识符白名单约束，非法时 NewStore 直接 panic；重复声明同一列时后者覆盖前者。
//
// 这是把 topic / 分区键交给业务的推荐方式：它们本来就存在表里，不要靠解析
// payload 推断。
func WithExtraColumns(cols ...string) StoreOption {
	return func(s *Store) {
		for _, col := range cols {
			if col != "" {
				s.extras = append(s.extras, col)
			}
		}
	}
}

// NewStore 创建事件存储。
//
// table 是业务 outbox 表名（不含 schema 前缀，由 DSN 决定）；
// status 由业务传入。表结构与索引要求见 outbox/README.md。
func NewStore(db *gorm.DB, table string, status Status, opts ...StoreOption) *Store {
	s := &Store{
		db:         db,
		table:      table,
		cols:       DefaultColumns(),
		status:     status,
		backoff:    defaultBackoff,
		errorLimit: errorLimit,
		lockClause: " FOR UPDATE SKIP LOCKED",
	}
	// SQLite 不支持行锁子句；它的写事务本身是库级串行，状态机语义仍然成立，
	// 仅用于单元测试。生产环境请使用 MySQL 8。
	if db != nil && db.Dialector != nil && db.Name() == "sqlite" {
		s.lockClause = ""
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	s.validateIdentifiers()
	return s
}

// validateIdentifiers 校验表名与列名。选项全部应用完后再校验，
// 这样 WithColumns 传入的非法列名同样会在构造期暴露。
func (s *Store) validateIdentifiers() {
	if !identifierPattern.MatchString(s.table) {
		panic(fmt.Errorf("outbox: invalid table name %q", s.table))
	}
	for _, c := range []struct{ name, col string }{
		{"ID", s.cols.ID},
		{"Status", s.cols.Status},
		{"Attempts", s.cols.Attempts},
		{"NextRetryAt", s.cols.NextRetryAt},
		{"UpdatedAt", s.cols.UpdatedAt},
	} {
		if !identifierPattern.MatchString(c.col) {
			panic(fmt.Errorf("outbox: invalid column %s %q", c.name, c.col))
		}
	}
	for _, col := range s.extras {
		if !identifierPattern.MatchString(col) {
			panic(fmt.Errorf("outbox: invalid extra column %q", col))
		}
	}
}

// defaultBackoff 是默认指数退避：第 1 次失败后等 1s，之后 2s、4s…上限 60s。
func defaultBackoff(attempts int32) time.Duration {
	if attempts <= 1 {
		return time.Second
	}
	delay := time.Second << min(attempts-1, 6)
	if delay > time.Minute {
		return time.Minute
	}
	return delay
}

// Claim 认领一条到期事件：事务内锁行并置为发送中，next_retry_at 写入本次租约到期时间。
//
// 认领顺序为 next_retry_at ASC, id ASC；先找待发行，找不到再找租约已过期的发送中行。
// 没有到期事件时返回 (nil, nil)。leaseUntil 会截断到秒，与 DATETIME 列精度一致。
// 返回的 Event.LeaseUntil 必须原样传回 MarkSent / MarkFailed。
func (s *Store) Claim(ctx context.Context, now time.Time, lease time.Duration) (*Event, error) {
	// DATETIME 默认无小数精度；MySQL 比较时会把带小数的参数四舍五入到列精度，
	// 这里主动截断到秒，避免把尚未到期的行提前认领，也保证租约值可被精确回写。
	now = now.Truncate(time.Second)
	leaseUntil := now.Add(lease).Truncate(time.Second)
	var claimed *Event
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// 先找待发行，找不到再找租约已过期的发送中行。拆成两条查询而不是 OR：
		// OR + ORDER BY 在 MySQL 上会 filesort，拆开后走 (status, next_retry_at, id) 索引。
		event, err := s.selectDue(tx, s.status.Pending, now, true)
		if err != nil {
			return err
		}
		if event == nil {
			event, err = s.selectDue(tx, s.status.Sending, now, false)
			if err != nil {
				return err
			}
		}
		if event == nil {
			return nil
		}
		if err := tx.Exec(fmt.Sprintf(
			"UPDATE %s SET %s = ?, %s = ?, %s = ? WHERE %s = ?",
			s.table, s.cols.Status, s.cols.NextRetryAt, s.cols.UpdatedAt, s.cols.ID,
		), s.status.Sending, leaseUntil, now, event.ID).Error; err != nil {
			return fmt.Errorf("outbox: claim event: %w", err)
		}
		event.LeaseUntil = leaseUntil
		claimed = event
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	return claimed, nil
}

// selectDue 在事务内锁定并读取一条指定状态的到期事件；没有则返回 (nil, nil)。
//
// pending 为 true 时 next_retry_at 允许为 NULL（新写入、尚未投递过的行）。
// 附加列用 extra_N 做别名，避免与固定列重名或撞上保留字。
func (s *Store) selectDue(tx *gorm.DB, status int8, now time.Time, pending bool) (*Event, error) {
	query := fmt.Sprintf("SELECT %s, payload, %s, %s", s.cols.ID, s.cols.Attempts, s.cols.NextRetryAt)
	for i, col := range s.extras {
		query += fmt.Sprintf(", %s AS extra_%d", col, i)
	}
	query += fmt.Sprintf(" FROM %s WHERE %s = ?", s.table, s.cols.Status)
	args := []any{status}
	if pending {
		query += fmt.Sprintf(" AND (%s IS NULL OR %s <= ?)", s.cols.NextRetryAt, s.cols.NextRetryAt)
	} else {
		query += fmt.Sprintf(" AND %s <= ?", s.cols.NextRetryAt)
	}
	args = append(args, now)
	query += fmt.Sprintf(" ORDER BY %s ASC, %s ASC LIMIT 1%s", s.cols.NextRetryAt, s.cols.ID, s.lockClause)

	rows, err := tx.Raw(query, args...).Rows()
	if err != nil {
		return nil, fmt.Errorf("outbox: select event: %w", err)
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("outbox: select event: %w", err)
		}
		return nil, nil
	}

	var (
		event   Event
		lease   sql.NullTime
		targets = make([]any, 0, 4+len(s.extras))
	)
	targets = append(targets, &event.ID, &event.Payload, &event.Attempts, &lease)
	extraVals := make([]sql.NullString, len(s.extras))
	for i := range s.extras {
		targets = append(targets, &extraVals[i])
	}
	if err := rows.Scan(targets...); err != nil {
		return nil, fmt.Errorf("outbox: scan event: %w", err)
	}
	if lease.Valid {
		event.LeaseUntil = lease.Time
	}
	if len(s.extras) > 0 {
		event.Extras = make(map[string]string, len(s.extras))
		for i, col := range s.extras {
			event.Extras[col] = extraVals[i].String
		}
	}
	return &event, nil
}

// MarkSent 将当前租约认领的事件标记为已发送。租约已失效时返回 ErrLeaseLost，
// 不覆盖其他实例的状态。
func (s *Store) MarkSent(ctx context.Context, id int64, leaseUntil, now time.Time) error {
	now = now.Truncate(time.Second)
	result := s.db.WithContext(ctx).Exec(fmt.Sprintf(
		"UPDATE %s SET %s = ?, %s = %s + 1, sent_at = ?, last_error = '', %s = NULL, %s = ? "+
			"WHERE %s = ? AND %s = ? AND %s = ?",
		s.table, s.cols.Status, s.cols.Attempts, s.cols.Attempts, s.cols.NextRetryAt, s.cols.UpdatedAt,
		s.cols.ID, s.cols.Status, s.cols.NextRetryAt,
	), s.status.Sent, now, now, id, s.status.Sending, leaseUntil)
	if result.Error != nil {
		return fmt.Errorf("outbox: mark sent: %w", result.Error)
	}
	if result.RowsAffected == 0 {
		return ErrLeaseLost
	}
	return nil
}

// MarkFailed 记录一次投递失败；达到 maxAttempts 后进入死信，否则回到待发并按退避重试。
// 仅当前租约持有者能改写；租约已失效、或事件行不存在时都返回 ErrLeaseLost
// （两者对调用方的处理方式相同：放弃本条，不再写回）。
// maxAttempts 非正值按 1 处理。last_error 截断到 errorLimit 个字符（按 rune）。
func (s *Store) MarkFailed(
	ctx context.Context, id int64, leaseUntil, now time.Time, cause error, maxAttempts int32,
) error {
	if maxAttempts <= 0 {
		maxAttempts = 1
	}
	// 与 Claim 保持同一精度：DATETIME 无小数位，写入前截断避免 MySQL 四舍五入带来的偏移。
	now = now.Truncate(time.Second)
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var row struct {
			Status      int8
			Attempts    int32
			NextRetryAt *time.Time
		}
		err := tx.Raw(fmt.Sprintf(
			"SELECT %s AS status, %s AS attempts, %s AS next_retry_at FROM %s WHERE %s = ?%s",
			s.cols.Status, s.cols.Attempts, s.cols.NextRetryAt, s.table, s.cols.ID,
			rowLockClause(s.lockClause),
		), id).Scan(&row).Error
		if err != nil {
			return fmt.Errorf("outbox: lock event for failure: %w", err)
		}
		// 行不存在时 Scan 不报错、字段保持零值；零值 NextRetryAt 为 nil，同样判为租约失效。
		if row.NextRetryAt == nil || row.Status != s.status.Sending || !row.NextRetryAt.Equal(leaseUntil) {
			return ErrLeaseLost
		}

		attempts := row.Attempts + 1
		status := s.status.Pending
		var nextRetryAt *time.Time
		if attempts >= maxAttempts {
			status = s.status.Dead
		} else {
			next := now.Add(s.backoff(attempts))
			nextRetryAt = &next
		}
		result := tx.Exec(fmt.Sprintf(
			"UPDATE %s SET %s = ?, %s = ?, %s = ?, last_error = ?, %s = ? WHERE %s = ?",
			s.table, s.cols.Attempts, s.cols.Status, s.cols.NextRetryAt, s.cols.UpdatedAt, s.cols.ID,
		), attempts, status, nextRetryAt, truncateRunes(errorText(cause), s.errorLimit), now, id)
		if result.Error != nil {
			return fmt.Errorf("outbox: mark failed: %w", result.Error)
		}
		return nil
	})
}

// rowLockClause 把认领用的 SKIP LOCKED 子句换成本行专用的 FOR UPDATE：
// MarkFailed 已按主键定位到具体行，不需要 SKIP LOCKED。
func rowLockClause(lockClause string) string {
	if lockClause == "" {
		return ""
	}
	return " FOR UPDATE"
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func truncateRunes(value string, limit int) string {
	if limit <= 0 {
		return ""
	}
	runes := []rune(value)
	if len(runes) <= limit {
		return value
	}
	return string(runes[:limit])
}
