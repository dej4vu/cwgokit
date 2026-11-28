// Package cachex 提供基于 GORM + Redis 的缓存仓库抽象。
package cachex

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
	"gorm.io/gorm"
)

// QueryCond 是条件查询参数。
type QueryCond struct {
	Where  string
	Args   []any
	Order  []string // 每个元素为 "字段 [ASC|DESC]"，字段名只允许字母、数字和下划线
	Limit  int
	Offset int
}

// BaseRepository 是基础缓存仓库接口。
type BaseRepository[T any, ID comparable] interface {
	FindByID(ctx context.Context, id ID) (*T, error)
	FindByIDs(ctx context.Context, ids []ID) ([]*T, error)

	FindOneByCondition(ctx context.Context, cond QueryCond) (*T, error)
	FindByCondition(ctx context.Context, cond QueryCond) ([]*T, error)

	Create(ctx context.Context, entity *T) error
	Update(ctx context.Context, id ID, entity *T) error
	UpdateFields(ctx context.Context, id ID, fields map[string]any) error
	Delete(ctx context.Context, id ID) error

	InvalidateCache(ctx context.Context, id ID) error
	InvalidateBatch(ctx context.Context, ids []ID) error
}

// RefRepository 是带关联查询的缓存仓库接口。
type RefRepository[T any, ID comparable, RefID comparable] interface {
	BaseRepository[T, ID]

	FindListByRefID(ctx context.Context, refID RefID) ([]*T, error)
	FindListByRefIDs(ctx context.Context, refIDs []RefID) (map[RefID][]*T, error)
	InvalidateRefCache(ctx context.Context, refID RefID) error
	InvalidateRefBatch(ctx context.Context, refIDs []RefID) error
}

// CacheConfig 是缓存仓库配置。
type CacheConfig struct {
	Namespace    string        // 实体命名空间，同时用于隔离实体与查询缓存 key
	DefaultTTL   time.Duration // 默认过期时间
	BatchSize    int           // 批量大小
	RefKeyPrefix string        // 关联缓存前缀
	RefTTL       time.Duration // 关联缓存过期时间
	OrderField   string        // 排序字段，用于一对多有序关联
}

// BatchLoader 负责单条与批量实体缓存加载。
type BatchLoader[T any, ID comparable] struct {
	db          *gorm.DB
	redis       *redis.Client
	keyFunc     func(ID) string // 缓存 key 生成函数
	ttl         time.Duration
	batchSize   int
	flightGroup *singleflight.Group
}

// RefCacheManager 管理一对多关联缓存。
type RefCacheManager[T any, ID comparable, RefID comparable] struct {
	db           *gorm.DB
	redis        *redis.Client
	refPrefix    string
	childKeyFunc func(ID) string // 子记录缓存 key 生成函数
	ttl          time.Duration
	getRefID     func(*T) RefID
	getChildID   func(*T) ID
	refField     string
	orderField   string
	batchSize    int
}

// BaseCachedRepository 是 BaseRepository 的 GORM + Redis 实现。
type BaseCachedRepository[T any, ID comparable] struct {
	loader  *BatchLoader[T, ID]
	db      *gorm.DB
	redis   *redis.Client
	keyFunc func(ID) string
	getID   func(*T) ID
	flight  *singleflight.Group
	config  CacheConfig
}

// RefCachedRepository 是 RefRepository 的 GORM + Redis 实现。
type RefCachedRepository[T any, ID comparable, RefID comparable] struct {
	*BaseCachedRepository[T, ID]
	refMgr *RefCacheManager[T, ID, RefID]
}

// NewBaseCachedRepository 创建基础缓存仓库。
func NewBaseCachedRepository[T any, ID comparable](
	db *gorm.DB,
	redis *redis.Client,
	keyFunc func(ID) string,
	getID func(*T) ID,
	config CacheConfig,
) *BaseCachedRepository[T, ID] {
	if config.BatchSize <= 0 {
		config.BatchSize = 1000
	}
	if config.DefaultTTL <= 0 {
		config.DefaultTTL = 10 * time.Minute
	}
	keyFunc = withNamespace(config.Namespace, keyFunc)

	loader := &BatchLoader[T, ID]{
		db:          db,
		redis:       redis,
		keyFunc:     keyFunc,
		ttl:         config.DefaultTTL,
		batchSize:   config.BatchSize,
		flightGroup: &singleflight.Group{},
	}

	return &BaseCachedRepository[T, ID]{
		loader:  loader,
		db:      db,
		redis:   redis,
		keyFunc: keyFunc,
		getID:   getID,
		flight:  &singleflight.Group{},
		config:  config,
	}
}

// withNamespace 把实体命名空间纳入实体缓存 key，避免不同实体使用相同 keyFunc 时互相覆盖。
func withNamespace[ID comparable](namespace string, keyFunc func(ID) string) func(ID) string {
	if namespace == "" {
		return keyFunc
	}
	return func(id ID) string {
		return namespace + ":" + keyFunc(id)
	}
}

// NewRefCachedRepository 创建带关联查询的缓存仓库。
func NewRefCachedRepository[T any, ID comparable, RefID comparable](
	db *gorm.DB,
	redis *redis.Client,
	refField string, // 数据库中的关联字段名
	keyFunc func(ID) string,
	getID func(*T) ID,
	getRefID func(*T) RefID,
	config CacheConfig,
) *RefCachedRepository[T, ID, RefID] {
	baseRepo := NewBaseCachedRepository(db, redis, keyFunc, getID, config)

	if config.RefKeyPrefix == "" {
		config.RefKeyPrefix = "ref"
	}
	if config.RefTTL <= 0 {
		config.RefTTL = config.DefaultTTL
	}
	if config.OrderField == "" {
		config.OrderField = "id"
	}
	if config.BatchSize <= 0 {
		config.BatchSize = 1000
	}

	refMgr := &RefCacheManager[T, ID, RefID]{
		db:           db,
		redis:        redis,
		refPrefix:    config.RefKeyPrefix,
		childKeyFunc: baseRepo.keyFunc,
		ttl:          config.RefTTL,
		getRefID:     getRefID,
		getChildID:   getID,
		refField:     refField,
		orderField:   config.OrderField,
		batchSize:    config.BatchSize,
	}

	return &RefCachedRepository[T, ID, RefID]{
		BaseCachedRepository: baseRepo,
		refMgr:               refMgr,
	}
}
