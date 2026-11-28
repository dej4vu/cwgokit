package cachex

import (
	"context"
	"crypto/md5"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/bytedance/gg/goption"
	"github.com/cloudwego/kitex/pkg/klog"
	"github.com/redis/go-redis/v9"
	"github.com/sourcegraph/conc"
	"golang.org/x/sync/singleflight"

	"gorm.io/gorm"
)

// Query 条件结构
type QueryCond struct {
	Where  string
	Args   []any
	Order  string
	Limit  int
	Offset int
}

// 1. 基础缓存仓库接口
type BaseRepository[T any, ID comparable] interface {
	// 基本查询
	FindByID(ctx context.Context, id ID) (*T, error)
	FindByIDs(ctx context.Context, ids []ID) ([]*T, error)

	// 条件查询
	FindOneByCondition(ctx context.Context, cond QueryCond) (*T, error)
	FindByCondition(ctx context.Context, cond QueryCond) ([]*T, error)

	// 操作
	Create(ctx context.Context, entity *T) error
	Update(ctx context.Context, id ID, entity *T) error
	Delete(ctx context.Context, id ID) error

	// 缓存操作
	InvalidateCache(ctx context.Context, id ID) error
	InvalidateBatch(ctx context.Context, ids []ID) error
}

// 2. 带关联查询的缓存仓库接口
type RefRepository[T any, ID comparable, RefID comparable] interface {
	BaseRepository[T, ID]

	// 关联查询
	FindListByRefID(ctx context.Context, refID RefID) ([]*T, error)
	FindListByRefIDs(ctx context.Context, refIDs []RefID) (map[RefID][]*T, error)
	InvalidateRefCache(ctx context.Context, refID RefID) error
	InvalidateRefBatch(ctx context.Context, refIDs []RefID) error
}

// 3. 缓存配置
type CacheConfig struct {
	Namespace    string        // 实体命名空间，用于隔离不同实体的查询缓存
	DefaultTTL   time.Duration // 默认过期时间
	BatchSize    int           // 批量大小
	RefKeyPrefix string        // 关联缓存前缀
	RefTTL       time.Duration // 关联缓存过期时间
	OrderField   string        // 排序字段，用于一对多有序关联
}

// 4. 批量加载器
type BatchLoader[T any, ID comparable] struct {
	db          *gorm.DB
	redis       *redis.Client
	keyFunc     func(ID) string // 缓存 key 生成函数
	ttl         time.Duration
	batchSize   int
	flightGroup *singleflight.Group
}

// 5. 关联缓存管理器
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
	batchSize    int // 分批查询的批量大小，默认500
}

// 6. 基础缓存仓库实现
type BaseCachedRepository[T any, ID comparable] struct {
	loader  *BatchLoader[T, ID]
	db      *gorm.DB
	redis   *redis.Client
	keyFunc func(ID) string
	getID   func(*T) ID
	flight  *singleflight.Group
	config  CacheConfig
}

// 7. 带关联的缓存仓库实现
type RefCachedRepository[T any, ID comparable, RefID comparable] struct {
	*BaseCachedRepository[T, ID]
	refMgr *RefCacheManager[T, ID, RefID]
}

// 8. 创建基础缓存仓库
func NewBaseCachedRepository[T any, ID comparable](
	db *gorm.DB,
	redis *redis.Client,
	keyFunc func(ID) string,
	getID func(*T) ID,
	config CacheConfig,
) *BaseCachedRepository[T, ID] {
	// 设置默认配置
	if config.BatchSize <= 0 {
		config.BatchSize = 1000
	}
	if config.DefaultTTL <= 0 {
		config.DefaultTTL = 10 * time.Minute
	}

	// 创建批量加载器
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

// 9. 创建带关联的缓存仓库
func NewRefCachedRepository[T any, ID comparable, RefID comparable](
	db *gorm.DB,
	redis *redis.Client,
	refField string, // 数据库中的关联字段名
	keyFunc func(ID) string,
	getID func(*T) ID,
	getRefID func(*T) RefID,
	config CacheConfig,
) *RefCachedRepository[T, ID, RefID] {
	// 创建基础仓库
	baseRepo := NewBaseCachedRepository(db, redis, keyFunc, getID, config)

	// 设置关联缓存配置
	if config.RefKeyPrefix == "" {
		config.RefKeyPrefix = "ref"
	}
	if config.RefTTL <= 0 {
		config.RefTTL = config.DefaultTTL
	}
	if config.OrderField == "" {
		config.OrderField = "id" // 默认id排序
	}
	if config.BatchSize <= 0 {
		config.BatchSize = 1000
	}

	// 创建关联缓存管理器
	refMgr := &RefCacheManager[T, ID, RefID]{
		db:           db,
		redis:        redis,
		refPrefix:    config.RefKeyPrefix,
		childKeyFunc: keyFunc,
		ttl:          config.RefTTL,
		getRefID:     getRefID,
		getChildID:   getID,
		refField:     refField,
		orderField:   config.OrderField,
		batchSize:    config.BatchSize, // 默认批量大小，避免IN查询性能问题
	}

	return &RefCachedRepository[T, ID, RefID]{
		BaseCachedRepository: baseRepo,
		refMgr:               refMgr,
	}
}

// 10. 基础仓库的方法实现
func (r *BaseCachedRepository[T, ID]) FindByID(ctx context.Context, id ID) (*T, error) {
	key := r.keyFunc(id)

	val, err, _ := r.flight.Do(fmt.Sprintf("id:%v", id), func() (any, error) {
		// 使用 WithoutCancel 避免首个并发请求的 ctx 超时/取消连带误杀其他共享等待者
		return r.loader.getByID(context.WithoutCancel(ctx), id, key)
	})

	if err != nil {
		return nil, err
	}
	return val.(*T), nil
}

// notFoundSentinel 是缓存穿透的哨兵值，表示数据库中不存在该记录
const notFoundSentinel = "__not_found__"

func (b *BatchLoader[T, ID]) getByID(ctx context.Context, id ID, key string) (*T, error) {
	// 2. 检查Redis缓存
	data, err := b.redis.Get(ctx, key).Bytes()
	if err == nil {
		// 命中哨兵：数据库不存在该记录，直接返回，无需查 DB
		if string(data) == notFoundSentinel {
			klog.Debugf("[Cache] hit sentinel (not found): %s", key)
			return nil, gorm.ErrRecordNotFound
		}
		klog.Debugf("[Cache] hit: %s", key)
		var item T
		if err := json.Unmarshal(data, &item); err == nil {
			return &item, nil
		}
	}

	// 3. 缓存未命中，查询数据库
	var item T
	if err := b.db.WithContext(ctx).
		Where("id = ?", id).
		First(&item).Error; err != nil {
		// 记录不存在：缓存哨兵值防穿透，TTL 取一半避免长期占用
		if errors.Is(err, gorm.ErrRecordNotFound) {
			if setErr := b.redis.Set(ctx, key, notFoundSentinel, b.ttl/2).Err(); setErr != nil {
				klog.Errorf("[Cache] set sentinel failed: %v", setErr)
			} else {
				klog.Debugf("[Cache] set sentinel (not found): %s", key)
			}
		}
		return nil, err
	}

	// 4. 设置缓存
	if err := b.setCache(ctx, key, &item); err != nil {
		klog.Errorf("[Cache] set failed: %v", err)
	}

	return &item, nil
}

func (b *BatchLoader[T, ID]) setCache(ctx context.Context, key string, item *T) error {
	data, err := json.Marshal(item)
	if err != nil {
		return err
	}
	klog.Debugf("[Cache] set: %s", key)
	return b.redis.Set(ctx, key, data, b.ttl).Err()
}

func (r *BaseCachedRepository[T, ID]) FindByIDs(ctx context.Context, ids []ID) ([]*T, error) {
	if len(ids) == 0 {
		return []*T{}, nil
	}

	// 去重
	uniqueIDs := r.deduplicate(ids)

	// 使用批量加载器
	resultMap, err := r.loader.loadBatch(ctx, uniqueIDs, r.fetchFromDB)
	if err != nil {
		return nil, err
	}

	// 按原始顺序返回
	results := make([]*T, 0, len(ids))
	for _, id := range ids {
		if item, ok := resultMap[id]; ok && item != nil {
			results = append(results, item)
		}
	}

	return results, nil
}

func (r *BaseCachedRepository[T, ID]) FindByCondition(ctx context.Context, cond QueryCond) ([]*T, error) {

	// 限制最大limit（防止大查询）
	if cond.Limit > 1000 {
		return nil, fmt.Errorf("limit %d exceeds maximum allowed value 1000", cond.Limit)
	}

	cacheKey := r.buildQueryKey(cond)

	val, err, _ := r.flight.Do(cacheKey, func() (any, error) {
		// 使用 WithoutCancel 避免首个并发请求的 ctx 超时/取消连带误杀其他共享等待者
		innerCtx := context.WithoutCancel(ctx)

		// 1️⃣ 查缓存（[]ID）
		data, err := r.redis.Get(innerCtx, cacheKey).Bytes()
		if err == nil {
			var ids []ID
			if json.Unmarshal(data, &ids) == nil {
				klog.Debugf("[Cache] hit query: %s", cacheKey)
				return r.FindByIDs(innerCtx, ids)
			}
		}

		// 2️⃣ 查数据库（只查ID）
		var ids []ID
		query := r.db.WithContext(innerCtx).Model(new(T)).Select("id")

		if cond.Where != "" {
			query = query.Where(cond.Where, cond.Args...)
		}
		if cond.Order != "" {
			query = query.Order(cond.Order)
		}
		if cond.Limit > 0 {
			query = query.Limit(cond.Limit)
		}
		if cond.Offset > 0 {
			query = query.Offset(cond.Offset)
		}

		if err := query.Pluck("id", &ids).Error; err != nil {
			return nil, err
		}

		// 3️⃣ 防穿透（缓存空）
		data, _ = json.Marshal(ids)
		_ = r.redis.Set(innerCtx, cacheKey, data, r.config.DefaultTTL).Err()

		klog.Debugf("[Cache] miss query -> db: %s, ids=%v", cacheKey, ids)

		// 4️⃣ 查详情（走已有缓存体系）
		return r.FindByIDs(innerCtx, ids)
	})

	if err != nil {
		return nil, err
	}

	return val.([]*T), nil
}

func (r *BaseCachedRepository[T, ID]) FindOneByCondition(ctx context.Context, cond QueryCond) (*T, error) {

	cond.Limit = 1

	list, err := r.FindByCondition(ctx, cond)
	if err != nil {
		return nil, err
	}

	if len(list) == 0 {
		return nil, gorm.ErrRecordNotFound
	}

	return list[0], nil
}

func (r *BaseCachedRepository[T, ID]) buildQueryKey(cond QueryCond) string {
	raw := fmt.Sprintf("where:%s|args:%v|order:%s|limit:%d|offset:%d",
		cond.Where, cond.Args, cond.Order, cond.Limit, cond.Offset,
	)
	klog.Debugf("[Cache] buildQueryKey: %s", raw)

	hash := fmt.Sprintf("%x", md5.Sum([]byte(raw)))
	if r.config.Namespace != "" {
		return r.config.Namespace + ":query:" + hash
	}

	return "query:" + hash
}

func (r *BaseCachedRepository[T, ID]) deduplicate(ids []ID) []ID {
	seen := make(map[ID]bool)
	result := make([]ID, 0, len(ids))

	for _, id := range ids {
		if !seen[id] {
			seen[id] = true
			result = append(result, id)
		}
	}
	return result
}

func (r *BaseCachedRepository[T, ID]) fetchFromDB(ctx context.Context, ids []ID) (map[ID]*T, error) {
	result := make(map[ID]*T)
	batchSize := r.config.BatchSize

	if len(ids) > batchSize {
		totalBatches := (len(ids) + batchSize - 1) / batchSize
		klog.Debugf("[Cache] fetchFromDB: splitting %d IDs into %d batches (batchSize=%d)",
			len(ids), totalBatches, batchSize)
	}

	for i := 0; i < len(ids); i += batchSize {
		end := min(i+batchSize, len(ids))
		batchIDs := ids[i:end]

		var items []*T
		if err := r.db.WithContext(ctx).
			Where("id IN ?", batchIDs).
			Find(&items).Error; err != nil {
			return nil, err
		}

		for i := range items {
			item := items[i]
			id := r.getID(item)
			result[id] = item
		}
	}

	return result, nil
}

func (b *BatchLoader[T, ID]) loadBatch(ctx context.Context, ids []ID, fetchFunc func(ctx context.Context, ids []ID) (map[ID]*T, error)) (map[ID]*T, error) {
	if len(ids) == 0 {
		return make(map[ID]*T), nil
	}

	// 使用 singleflight
	key := b.buildBatchKey(ids)
	val, err, _ := b.flightGroup.Do(key, func() (any, error) {
		// 使用 WithoutCancel 避免首个并发请求的 ctx 超时/取消连带误杀其他共享等待者
		return b.loadSingleBatch(context.WithoutCancel(ctx), ids, fetchFunc)
	})

	if err != nil {
		return nil, err
	}

	return val.(map[ID]*T), nil
}

func (b *BatchLoader[T, ID]) loadSingleBatch(ctx context.Context, ids []ID, fetchFunc func(ctx context.Context, ids []ID) (map[ID]*T, error)) (map[ID]*T, error) {
	// 1. 构建缓存键
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = b.keyFunc(id)
	}

	// 2. 分批执行 MGET，避免单次操作过大
	allValues := make([]any, len(keys))
	batchSize := b.batchSize

	if len(keys) > batchSize {
		totalBatches := (len(keys) + batchSize - 1) / batchSize
		klog.Debugf("[Cache] loadSingleBatch: splitting %d keys into %d batches (batchSize=%d)",
			len(keys), totalBatches, batchSize)
	}

	for i := 0; i < len(keys); i += batchSize {
		end := min(i+batchSize, len(keys))
		batchKeys := keys[i:end]

		values, err := b.redis.MGet(ctx, batchKeys...).Result()
		if err != nil {
			return nil, fmt.Errorf("redis MGet failed: %w", err)
		}

		// 将结果放入对应位置
		for j, val := range values {
			allValues[i+j] = val
		}
	}

	// 3. 处理 Redis 结果
	result := make(map[ID]*T)
	redisMissingIDs := make([]ID, 0, len(ids))

	for i, val := range allValues {
		id := ids[i]

		if val == nil {
			redisMissingIDs = append(redisMissingIDs, id)
			continue
		}

		var item T
		if str, ok := val.(string); ok {
			if err := json.Unmarshal([]byte(str), &item); err == nil {
				result[id] = &item
			} else {
				redisMissingIDs = append(redisMissingIDs, id)
			}
		} else {
			redisMissingIDs = append(redisMissingIDs, id)
		}
	}

	// 4. 如果全部命中
	if len(redisMissingIDs) == 0 {
		// 打印日志时只显示前100个元素
		displayKeys := keys
		if len(keys) > 100 {
			displayKeys = keys[:100]
		}
		klog.Debugf("[Cache] hit batch: %v (total=%d)", displayKeys, len(keys))
		return result, nil
	}

	// 5. 分批从数据库查询
	var allDbResult map[ID]*T
	if len(redisMissingIDs) > batchSize {
		totalBatches := (len(redisMissingIDs) + batchSize - 1) / batchSize
		klog.Debugf("[Cache] loadSingleBatch: splitting %d missing IDs into %d DB batches (batchSize=%d)",
			len(redisMissingIDs), totalBatches, batchSize)
	}

	allDbResult = make(map[ID]*T)
	for i := 0; i < len(redisMissingIDs); i += batchSize {
		end := min(i+batchSize, len(redisMissingIDs))
		batchIDs := redisMissingIDs[i:end]

		dbResult, err := fetchFunc(ctx, batchIDs)
		if err != nil {
			return nil, err
		}

		for id, item := range dbResult {
			allDbResult[id] = item
		}
	}

	// 6. 合并结果
	for id, item := range allDbResult {
		result[id] = item
	}

	// 7. 批量设置 Redis 缓存
	if err := b.batchSetCache(ctx, allDbResult); err != nil {
		// 忽略错误，已有数据继续返回
		klog.Errorf("[Cache] set batch failed: %v", err)
	}

	return result, nil
}

func (b *BatchLoader[T, ID]) batchSetCache(ctx context.Context, items map[ID]*T) error {
	if len(items) == 0 {
		return nil
	}

	pipe := b.redis.Pipeline()

	for id, item := range items {
		key := b.keyFunc(id)
		data, err := json.Marshal(item)
		if err != nil {
			continue
		}
		pipe.Set(ctx, key, data, b.ttl)
		klog.Debugf("[Cache] set batch: %s", key)
	}

	_, err := pipe.Exec(ctx)
	return err
}

func (b *BatchLoader[T, ID]) buildBatchKey(ids []ID) string {
	// 排序以确保相同ID列表生成相同的key
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = b.keyFunc(id)
	}
	sort.Strings(keys)
	return "batch:" + strings.Join(keys, ",")
}

// 11. CRUD操作实现
func (r *BaseCachedRepository[T, ID]) Create(ctx context.Context, entity *T) error {
	tx := r.db.WithContext(ctx).Begin()

	// 创建记录
	if err := tx.Create(entity).Error; err != nil {
		tx.Rollback()
		return err
	}

	return tx.Commit().Error
}

func (r *BaseCachedRepository[T, ID]) Update(ctx context.Context, id ID, entity *T) error {
	tx := r.db.WithContext(ctx).Begin()

	// 更新记录
	if err := tx.Where("id = ?", id).Updates(entity).Error; err != nil {
		tx.Rollback()
		return err
	}

	// 先提交事务，再失效缓存（Cache-Aside 标准顺序）
	if err := tx.Commit().Error; err != nil {
		return err
	}

	// 提交成功后删缓存；失败只记日志，不影响写入结果（最终一致）
	if err := r.InvalidateCache(ctx, id); err != nil {
		klog.Errorf("[Cache] invalidate failed after update, id=%v: %v", id, err)
	}
	return nil
}

func (r *BaseCachedRepository[T, ID]) Delete(ctx context.Context, id ID) error {
	// 先查询记录
	var entity T
	if err := r.db.WithContext(ctx).
		Where("id = ?", id).
		First(&entity).Error; err != nil {
		return err
	}

	tx := r.db.WithContext(ctx).Begin()

	// 删除记录
	if err := tx.Where("id = ?", id).Delete(&entity).Error; err != nil {
		tx.Rollback()
		return err
	}

	// 先提交事务，再失效缓存（Cache-Aside 标准顺序）
	if err := tx.Commit().Error; err != nil {
		return err
	}

	// 提交成功后删缓存；失败只记日志，不影响写入结果（最终一致）
	if err := r.InvalidateCache(ctx, id); err != nil {
		klog.Errorf("[Cache] invalidate failed after delete, id=%v: %v", id, err)
	}
	return nil
}

func (r *BaseCachedRepository[T, ID]) InvalidateCache(ctx context.Context, id ID) error {
	key := r.keyFunc(id)
	klog.Debugf("[Cache] delete: %s", key)
	return r.redis.Del(ctx, key).Err()
}

func (r *BaseCachedRepository[T, ID]) InvalidateBatch(ctx context.Context, ids []ID) error {
	if len(ids) == 0 {
		return nil
	}

	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = r.keyFunc(id)
	}

	// 删除Redis缓存
	if err := r.redis.Del(ctx, keys...).Err(); err != nil {
		return err
	}
	// 打印日志时只显示前100个元素
	displayKeys := keys
	if len(keys) > 100 {
		displayKeys = keys[:100]
	}
	klog.Debugf("[Cache] delete batch: %v (total=%d)", displayKeys, len(keys))

	return nil
}

// 12. 带关联的仓库方法实现
func (r *RefCachedRepository[T, ID, RefID]) FindListByRefID(ctx context.Context, refID RefID) ([]*T, error) {
	return r.refMgr.FindListByRefID(ctx, refID)
}

func (r *RefCachedRepository[T, ID, RefID]) FindListByRefIDs(ctx context.Context, refIDs []RefID) (map[RefID][]*T, error) {
	return r.refMgr.FindListByRefIDs(ctx, refIDs)
}

func (r *RefCachedRepository[T, ID, RefID]) InvalidateRefCache(ctx context.Context, refID RefID) error {
	return r.refMgr.InvalidateRefCache(ctx, refID)
}

func (r *RefCachedRepository[T, ID, RefID]) InvalidateRefBatch(ctx context.Context, refIDs []RefID) error {
	return r.refMgr.InvalidateRefBatch(ctx, refIDs)
}

// 重写Create方法，添加关联缓存失效逻辑
func (r *RefCachedRepository[T, ID, RefID]) Create(ctx context.Context, entity *T) error {
	tx := r.db.WithContext(ctx).Begin()

	// 创建记录
	if err := tx.Create(entity).Error; err != nil {
		tx.Rollback()
		return err
	}

	// 先提交事务，再失效缓存（Cache-Aside 标准顺序）
	if err := tx.Commit().Error; err != nil {
		return err
	}

	// 提交成功后失效关联缓存；失败只记日志，不影响写入结果（最终一致）
	if refID := r.refMgr.getRefID(entity); refID != goption.Nil[RefID]().Value() {
		if err := r.InvalidateRefCache(ctx, refID); err != nil {
			klog.Errorf("[Cache] invalidate ref failed after create, refID=%v: %v", refID, err)
		}
	}
	return nil
}

// 重写Update方法，添加关联缓存失效逻辑
func (r *RefCachedRepository[T, ID, RefID]) Update(ctx context.Context, id ID, entity *T) error {
	tx := r.db.WithContext(ctx).Begin()

	// 更新记录
	if err := tx.Where("id = ?", id).Updates(entity).Error; err != nil {
		tx.Rollback()
		return err
	}

	// 先提交事务，再失效缓存（Cache-Aside 标准顺序）
	if err := tx.Commit().Error; err != nil {
		return err
	}

	// 提交成功后删实体缓存；失败只记日志，不影响写入结果（最终一致）
	if err := r.InvalidateCache(ctx, id); err != nil {
		klog.Errorf("[Cache] invalidate failed after update, id=%v: %v", id, err)
	}

	// 提交成功后失效关联缓存；失败只记日志，不影响写入结果（最终一致）
	if refID := r.refMgr.getRefID(entity); refID != goption.Nil[RefID]().Value() {
		if err := r.InvalidateRefCache(ctx, refID); err != nil {
			klog.Errorf("[Cache] invalidate ref failed after update, refID=%v: %v", refID, err)
		}
	}
	return nil
}

// 重写Delete方法，添加关联缓存失效逻辑
func (r *RefCachedRepository[T, ID, RefID]) Delete(ctx context.Context, id ID) error {
	// 先查询记录，获取关联ID
	var entity T
	if err := r.db.WithContext(ctx).
		Where("id = ?", id).
		First(&entity).Error; err != nil {
		return err
	}

	tx := r.db.WithContext(ctx).Begin()

	// 删除记录
	if err := tx.Where("id = ?", id).Delete(&entity).Error; err != nil {
		tx.Rollback()
		return err
	}

	// 先提交事务，再失效缓存（Cache-Aside 标准顺序）
	if err := tx.Commit().Error; err != nil {
		return err
	}

	// 提交成功后删实体缓存；失败只记日志，不影响写入结果（最终一致）
	if err := r.InvalidateCache(ctx, id); err != nil {
		klog.Errorf("[Cache] invalidate failed after delete, id=%v: %v", id, err)
	}

	// 提交成功后失效关联缓存；失败只记日志，不影响写入结果（最终一致）
	if refID := r.refMgr.getRefID(&entity); refID != goption.Nil[RefID]().Value() {
		if err := r.InvalidateRefCache(ctx, refID); err != nil {
			klog.Errorf("[Cache] invalidate ref failed after delete, refID=%v: %v", refID, err)
		}
	}
	return nil
}

// 13. 关联缓存管理器实现
func (r *RefCacheManager[T, ID, RefID]) FindListByRefID(ctx context.Context, refID RefID) ([]*T, error) {
	// 构建缓存键
	cacheKey := r.buildRefCacheKey(refID)

	// 尝试从缓存获取
	data, err := r.redis.Get(ctx, cacheKey).Bytes()
	if err == nil {
		var childIDs []ID
		if err := json.Unmarshal(data, &childIDs); err == nil {
			// 获取子记录详情
			children, err := r.getChildrenByIDs(ctx, childIDs)
			if err == nil {
				// 打印日志时只显示前100个元素
				displayIDs := childIDs
				if len(childIDs) > 100 {
					displayIDs = childIDs[:100]
				}
				klog.Debugf("Cache hit ref: key %s, list: %v (total=%d)", cacheKey, displayIDs, len(childIDs))
				return children, nil
			}
		}
	}

	// 缓存未命中，从数据库查询
	children, err := r.fetchChildrenByRefID(ctx, refID)
	if err != nil {
		return nil, err
	}

	// 缓存结果
	if err := r.cacheChildrenByRefID(ctx, refID, children); err != nil {
		klog.Errorf("Cache set ref list failed: %v", err)
	}

	return children, nil
}

func (r *RefCacheManager[T, ID, RefID]) FindListByRefIDs(ctx context.Context, refIDs []RefID) (map[RefID][]*T, error) {
	if len(refIDs) == 0 {
		return make(map[RefID][]*T), nil
	}

	result := make(map[RefID][]*T)
	missingRefIDs := make([]RefID, 0)

	// 构建缓存键
	cacheKeys := make([]string, len(refIDs))
	for i, refID := range refIDs {
		cacheKeys[i] = r.buildRefCacheKey(refID)
	}

	// 批量获取缓存
	values, err := r.redis.MGet(ctx, cacheKeys...).Result()
	if err != nil {
		return nil, err
	}

	// 处理缓存结果
	for i, val := range values {
		refID := refIDs[i]

		if val == nil {
			missingRefIDs = append(missingRefIDs, refID)
			continue
		}

		var childIDs []ID
		if str, ok := val.(string); ok {
			if err := json.Unmarshal([]byte(str), &childIDs); err == nil {
				children, err := r.getChildrenByIDs(ctx, childIDs)
				if err == nil {
					result[refID] = children
				} else {
					missingRefIDs = append(missingRefIDs, refID)
				}
			} else {
				missingRefIDs = append(missingRefIDs, refID)
			}
		} else {
			missingRefIDs = append(missingRefIDs, refID)
		}
	}

	// 处理未命中的refID
	if len(missingRefIDs) > 0 {
		// 从数据库批量查询
		refMap, err := r.fetchChildrenByRefIDs(ctx, missingRefIDs)
		if err != nil {
			return nil, err
		}

		// 合并结果并缓存
		wg := conc.NewWaitGroup()

		for refID, children := range refMap {
			result[refID] = children
			refID, children := refID, children
			// 异步缓存结果
			wg.Go(func() { r.cacheChildrenByRefID(ctx, refID, children) })
		}
		wg.WaitAndRecover()
	}

	return result, nil
}

func (r *RefCacheManager[T, ID, RefID]) fetchChildrenByRefID(ctx context.Context, refID RefID) ([]*T, error) {
	var result []*T
	batchSize := r.batchSize

	offset := 0
	totalLoaded := 0

	for {
		var children []T
		query := r.db.WithContext(ctx).
			Where(r.refField+" = ?", refID)

		// 如果指定了排序字段，则按该字段排序
		if r.orderField != "" {
			query = query.Order(r.orderField)
		}

		// 分批读取
		query = query.Limit(batchSize).Offset(offset)

		if err := query.Find(&children).Error; err != nil {
			return nil, err
		}

		// 如果没有数据了，退出循环
		if len(children) == 0 {
			break
		}

		// 转换为指针并添加到结果
		for i := range children {
			result = append(result, &children[i])
		}

		totalLoaded += len(children)
		offset += batchSize

		// 如果本次读取数量小于batchSize，说明已读完
		if len(children) < batchSize {
			break
		}
	}

	// 当分批读取时打印debug日志
	if totalLoaded > batchSize {
		klog.Debugf("[Cache] fetchChildrenByRefID: loaded %d children for refID %v in batches (batchSize=%d)",
			totalLoaded, refID, batchSize)
	}

	return result, nil
}

func (r *RefCacheManager[T, ID, RefID]) fetchChildrenByRefIDs(ctx context.Context, refIDs []RefID) (map[RefID][]*T, error) {
	if len(refIDs) == 0 {
		return make(map[RefID][]*T), nil
	}

	result := make(map[RefID][]*T)

	// 分批查询，避免IN查询性能问题
	batchSize := r.batchSize

	// 当需要分批时打印debug日志
	if len(refIDs) > batchSize {
		totalBatches := (len(refIDs) + batchSize - 1) / batchSize
		klog.Debugf("[Cache] fetchChildrenByRefIDs: splitting %d refIDs into %d batches (batchSize=%d)",
			len(refIDs), totalBatches, batchSize)
	}

	for i := 0; i < len(refIDs); i += batchSize {
		end := min(i+batchSize, len(refIDs))
		batchRefIDs := refIDs[i:end]

		var children []T
		query := r.db.WithContext(ctx).
			Where(r.refField+" IN ?", batchRefIDs)

		// 如果指定了排序字段，则按该字段和refID排序
		if r.orderField != "" {
			query = query.Order(r.refField + ", " + r.orderField)
		}

		if err := query.Find(&children).Error; err != nil {
			return nil, err
		}

		// 按refID分组，合并到结果中
		for j := range children {
			child := &children[j]
			refID := r.getRefID(child)
			result[refID] = append(result[refID], child)
		}
	}

	return result, nil
}

func (r *RefCacheManager[T, ID, RefID]) getChildrenByIDs(ctx context.Context, childIDs []ID) ([]*T, error) {
	if len(childIDs) == 0 {
		return []*T{}, nil
	}

	batchSize := r.batchSize

	// 分批构建 keys
	keys := make([]string, len(childIDs))
	for i, id := range childIDs {
		keys[i] = r.childKeyFunc(id)
	}

	// 分批执行 MGET，避免单次操作过大
	allValues := make([]any, len(keys))
	if len(keys) > batchSize {
		totalBatches := (len(keys) + batchSize - 1) / batchSize
		klog.Debugf("[Cache] getChildrenByIDs: splitting %d keys into %d batches (batchSize=%d)",
			len(keys), totalBatches, batchSize)
	}

	for i := 0; i < len(keys); i += batchSize {
		end := min(i+batchSize, len(keys))
		batchKeys := keys[i:end]

		values, err := r.redis.MGet(ctx, batchKeys...).Result()
		if err != nil {
			return nil, err
		}

		// 将结果放入对应位置
		for j, val := range values {
			allValues[i+j] = val
		}
	}

	// 按照childIDs顺序构建结果，记录缺失的位置
	result := make([]*T, 0, len(childIDs))
	missingMap := make(map[int]ID)

	for i, val := range allValues {
		if val == nil {
			missingMap[i] = childIDs[i]
			continue
		}

		var child T
		if str, ok := val.(string); ok {
			if err := json.Unmarshal([]byte(str), &child); err == nil {
				result = append(result, &child)
			} else {
				missingMap[i] = childIDs[i]
			}
		} else {
			missingMap[i] = childIDs[i]
		}
	}

	// 如果有缺失，分批从数据库查询
	if len(missingMap) > 0 {
		missingIDs := make([]ID, 0, len(missingMap))
		for _, id := range missingMap {
			missingIDs = append(missingIDs, id)
		}

		// 分批查询数据库
		var allDbChildren []T
		if len(missingIDs) > batchSize {
			totalBatches := (len(missingIDs) + batchSize - 1) / batchSize
			klog.Debugf("[Cache] getChildrenByIDs: splitting %d missing IDs into %d DB batches (batchSize=%d)",
				len(missingIDs), totalBatches, batchSize)
		}

		for i := 0; i < len(missingIDs); i += batchSize {
			end := min(i+batchSize, len(missingIDs))
			batchIDs := missingIDs[i:end]

			var dbChildren []T
			if err := r.db.WithContext(ctx).
				Where("id IN ?", batchIDs).
				Find(&dbChildren).Error; err != nil {
				return nil, err
			}

			allDbChildren = append(allDbChildren, dbChildren...)
		}

		// 构建ID到记录的映射
		childMap := make(map[ID]*T)
		for i := range allDbChildren {
			child := &allDbChildren[i]
			childMap[r.getChildID(child)] = child
		}

		// 按原始顺序重建结果
		finalResult := make([]*T, len(childIDs))
		resultIdx := 0

		for i, childID := range childIDs {
			if _, ok := missingMap[i]; ok {
				// 这个是缺失的
				if child, found := childMap[childID]; found {
					finalResult[i] = child
				}
			} else {
				// 这个是已缓存的
				if resultIdx < len(result) {
					finalResult[i] = result[resultIdx]
					resultIdx++
				}
			}
		}

		// 过滤掉nil值
		filtered := make([]*T, 0, len(finalResult))
		for _, child := range finalResult {
			if child != nil {
				filtered = append(filtered, child)
			}
		}

		result = filtered

		// 分批缓存新查询的记录
		if len(allDbChildren) > 0 {
			pipe := r.redis.Pipeline()
			for i := range allDbChildren {
				child := &allDbChildren[i]
				key := r.childKeyFunc(r.getChildID(child))
				data, _ := json.Marshal(child)
				pipe.Set(ctx, key, data, r.ttl)
			}
			pipe.Exec(ctx)
		}
	}

	return result, nil
}

func (r *RefCacheManager[T, ID, RefID]) cacheChildrenByRefID(ctx context.Context, refID RefID, children []*T) error {
	if len(children) == 0 {
		// 缓存空列表
		data, _ := json.Marshal([]ID{})
		cacheKey := r.buildRefCacheKey(refID)
		// 日志记录缓存空列表操作
		klog.Debugf("Cache set ref empty list: %s", cacheKey)
		return r.redis.Set(ctx, cacheKey, data, r.ttl).Err()
	}

	// 提取子ID
	childIDs := make([]ID, len(children))
	for i, child := range children {
		childIDs[i] = r.getChildID(child)
	}

	// 缓存
	data, err := json.Marshal(childIDs)
	if err != nil {
		return err
	}

	cacheKey := r.buildRefCacheKey(refID)
	klog.Debugf("Cache set ref list: %s", cacheKey)
	return r.redis.Set(ctx, cacheKey, data, r.ttl).Err()
}

func (r *RefCacheManager[T, ID, RefID]) buildRefCacheKey(refID RefID) string {
	return fmt.Sprintf("%s:%v:children", r.refPrefix, refID)
}

func (r *RefCacheManager[T, ID, RefID]) InvalidateRefCache(ctx context.Context, refID RefID) error {
	cacheKey := r.buildRefCacheKey(refID)

	// 先获取 childIDs，再删除 Child Cache，避免内存泄漏
	val, err := r.redis.Get(ctx, cacheKey).Result()
	if err == nil {
		var childIDs []ID
		if err := json.Unmarshal([]byte(val), &childIDs); err == nil && len(childIDs) > 0 {
			keys := make([]string, len(childIDs))
			for i, id := range childIDs {
				keys[i] = r.childKeyFunc(id)
			}
			// 批量删除 Child Cache
			if err := r.redis.Del(ctx, keys...).Err(); err != nil {
				klog.Errorf("Failed to delete child cache: %v", err)
			}
			klog.Debugf("Cache delete child list: %v", keys)
		}
	}

	// 删除 Ref Cache
	klog.Debugf("Cache delete ref list: %s", cacheKey)
	return r.redis.Del(ctx, cacheKey).Err()
}

func (r *RefCacheManager[T, ID, RefID]) InvalidateRefBatch(ctx context.Context, refIDs []RefID) error {
	if len(refIDs) == 0 {
		return nil
	}

	for _, refID := range refIDs {
		if err := r.InvalidateRefCache(ctx, refID); err != nil {
			// 记录错误但继续处理其他 refID
			klog.Errorf("Failed to invalidate ref cache for refID %v: %v", refID, err)
		}
	}
	return nil
}
