package cachex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/redis/go-redis/v9"
	"gorm.io/gorm"

	"github.com/dej4vu/cwgokit/logx"
)

// notFoundSentinel 是缓存穿透的哨兵值，表示数据库中不存在该记录。
const notFoundSentinel = "__not_found__"

// mgetValues 分批执行 MGET，返回与 keys 一一对应的结果。
func mgetValues(ctx context.Context, rdb *redis.Client, keys []string, batchSize int) ([]any, error) {
	values := make([]any, len(keys))
	if len(keys) == 0 {
		return values, nil
	}
	if batchSize <= 0 {
		batchSize = len(keys)
	}
	for i := 0; i < len(keys); i += batchSize {
		end := min(i+batchSize, len(keys))
		batch, err := rdb.MGet(ctx, keys[i:end]...).Result()
		if err != nil {
			return nil, fmt.Errorf("redis MGet failed: %w", err)
		}
		copy(values[i:end], batch)
	}
	return values, nil
}

// decodeCachedValue 把 MGET 返回的字符串反序列化为 T。
func decodeCachedValue[T any](value any) (T, bool) {
	var item T
	str, ok := value.(string)
	if !ok {
		return item, false
	}
	if err := json.Unmarshal([]byte(str), &item); err != nil {
		return item, false
	}
	return item, true
}

func (b *BatchLoader[T, ID]) getByID(ctx context.Context, id ID, key string) (*T, error) {
	// 1. 检查 Redis 缓存
	data, err := b.redis.Get(ctx, key).Bytes()
	if err == nil {
		// 命中哨兵：数据库不存在该记录，直接返回，无需查 DB
		if string(data) == notFoundSentinel {
			logx.Debugf("[Cache] hit sentinel (not found): %s", key)
			return nil, gorm.ErrRecordNotFound
		}
		logx.Debugf("[Cache] hit: %s", key)
		var item T
		if err := json.Unmarshal(data, &item); err == nil {
			return &item, nil
		}
	}

	// 2. 缓存未命中，查询数据库
	var item T
	if err := b.db.WithContext(ctx).
		Where("id = ?", id).
		First(&item).Error; err != nil {
		// 记录不存在：缓存哨兵值防穿透，TTL 取一半避免长期占用
		if errors.Is(err, gorm.ErrRecordNotFound) {
			if setErr := b.redis.Set(ctx, key, notFoundSentinel, b.ttl/2).Err(); setErr != nil {
				logx.Errorf("[Cache] set sentinel failed: %v", setErr)
			} else {
				logx.Debugf("[Cache] set sentinel (not found): %s", key)
			}
		}
		return nil, err
	}

	// 3. 设置缓存
	if err := b.setCache(ctx, key, &item); err != nil {
		logx.Errorf("[Cache] set failed: %v", err)
	}

	return &item, nil
}

func (b *BatchLoader[T, ID]) setCache(ctx context.Context, key string, item *T) error {
	data, err := json.Marshal(item)
	if err != nil {
		return err
	}
	logx.Debugf("[Cache] set: %s", key)
	return b.redis.Set(ctx, key, data, b.ttl).Err()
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
	batchSize := b.batchSize
	if len(keys) > batchSize {
		totalBatches := (len(keys) + batchSize - 1) / batchSize
		logx.Debugf("[Cache] loadSingleBatch: splitting %d keys into %d batches (batchSize=%d)",
			len(keys), totalBatches, batchSize)
	}
	allValues, err := mgetValues(ctx, b.redis, keys, batchSize)
	if err != nil {
		return nil, err
	}

	// 3. 处理 Redis 结果
	result := make(map[ID]*T)
	redisMissingIDs := make([]ID, 0, len(ids))
	for i, val := range allValues {
		id := ids[i]
		item, ok := decodeCachedValue[T](val)
		if !ok {
			redisMissingIDs = append(redisMissingIDs, id)
			continue
		}
		result[id] = &item
	}

	// 4. 如果全部命中
	if len(redisMissingIDs) == 0 {
		displayKeys := keys
		if len(keys) > 100 {
			displayKeys = keys[:100]
		}
		logx.Debugf("[Cache] hit batch: %v (total=%d)", displayKeys, len(keys))
		return result, nil
	}

	// 5. 分批从数据库查询
	if len(redisMissingIDs) > batchSize {
		totalBatches := (len(redisMissingIDs) + batchSize - 1) / batchSize
		logx.Debugf("[Cache] loadSingleBatch: splitting %d missing IDs into %d DB batches (batchSize=%d)",
			len(redisMissingIDs), totalBatches, batchSize)
	}
	allDbResult := make(map[ID]*T)
	for i := 0; i < len(redisMissingIDs); i += batchSize {
		end := min(i+batchSize, len(redisMissingIDs))
		dbResult, err := fetchFunc(ctx, redisMissingIDs[i:end])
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
		logx.Errorf("[Cache] set batch failed: %v", err)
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
		logx.Debugf("[Cache] set batch: %s", key)
	}

	_, err := pipe.Exec(ctx)
	return err
}

func (b *BatchLoader[T, ID]) buildBatchKey(ids []ID) string {
	// 排序以确保相同 ID 列表生成相同的 key
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = b.keyFunc(id)
	}
	sort.Strings(keys)
	return "batch:" + strings.Join(keys, ",")
}
