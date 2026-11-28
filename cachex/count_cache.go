package cachex

import (
	"context"
	"crypto/md5"
	"fmt"
	"time"

	"github.com/cloudwego/kitex/pkg/klog"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
)

// CountCache 计数缓存工具类
// 专用于缓存数据库计数查询结果（如 CountByCondition）
// 提供 singleflight 防击穿 + TTL 可配置
type CountCache struct {
	redis      *redis.Client
	flight     *singleflight.Group
	defaultTTL time.Duration
	keyPrefix  string // 缓存 Key 前缀（默认 "count"）
}

// NewCountCache 创建计数缓存实例
// ttl: 缓存过期时间（建议 3-10 分钟）
func NewCountCache(redis *redis.Client, ttl time.Duration) *CountCache {
	if ttl <= 0 {
		ttl = 3 * time.Minute // 默认 3 分钟
	}

	return &CountCache{
		redis:      redis,
		flight:     &singleflight.Group{},
		defaultTTL: ttl,
		keyPrefix:  "count", // 默认前缀
	}
}

// GetOrCompute 获取或计算计数结果（手动传入 cacheKey）
// 使用 singleflight 防止缓存击穿
//
// 参数：
//   - ctx: 上下文
//   - key: 缓存 Key（需要调用方生成，确保唯一性）
//   - computeFunc: 计算函数（缓存未命中时执行）
//
// 返回：
//   - count: 计数结果
//   - err: 错误信息
//
// 使用示例：
//
//	cacheKey := fmt.Sprintf("note_count:%v", params)
//	count, err := countCache.GetOrCompute(ctx, cacheKey, func(ctx context.Context) (int64, error) {
//	    return dao.g.Where(...).Count(ctx, "id")
//	})
func (c *CountCache) GetOrCompute(
	ctx context.Context,
	key string,
	computeFunc func(ctx context.Context) (int64, error),
) (int64, error) {
	// 使用 singleflight 防击穿（相同 key 只执行一次计算）
	val, err, _ := c.flight.Do(key, func() (any, error) {
		// 使用 WithoutCancel 避免首个并发请求的 ctx 超时/取消连带误杀其他共享等待者
		innerCtx := context.WithoutCancel(ctx)

		// 1. 查缓存
		cachedCount, cacheErr := c.redis.Get(innerCtx, key).Int64()
		if cacheErr == nil {
			klog.Debugf("[CountCache] hit: %s, count=%d", key, cachedCount)
			return cachedCount, nil
		}

		// 2. 缓存未命中，执行计算
		count, computeErr := computeFunc(innerCtx)
		if computeErr != nil {
			return 0, fmt.Errorf("compute failed: %w", computeErr)
		}

		// 3. 缓存结果（即使 count=0 也缓存，防穿透）
		if setErr := c.redis.Set(innerCtx, key, count, c.defaultTTL).Err(); setErr != nil {
			klog.Errorf("[CountCache] set failed: %v", setErr)
			// 缓存失败不影响返回结果
		} else {
			klog.Debugf("[CountCache] miss -> compute: %s, count=%d", key, count)
		}

		return count, nil
	})

	if err != nil {
		return 0, err
	}

	return val.(int64), nil
}

// GetOrComputeByCond 根据查询条件自动生成 Key 并缓存
// 使用 QueryCond 结构 + MD5 哈希自动生成缓存 Key
//
// 参数：
//   - ctx: 上下文
//   - cond: 查询条件（自动生成缓存 Key）
//   - computeFunc: 计算函数（缓存未命中时执行）
//
// 返回：
//   - count: 计数结果
//   - err: 错误信息
//
// 使用示例：
//
//	cond := QueryCond{
//	    Where: "status = ? AND color_mode = ?",
//	    Args:  []any{1, "dark"},
//	}
//	count, err := countCache.GetOrComputeByCond(ctx, cond, func(ctx context.Context) (int64, error) {
//	    return dao.g.Where(cond.Where, cond.Args...).Count(ctx, "id")
//	})
func (c *CountCache) GetOrComputeByCond(
	ctx context.Context,
	cond QueryCond,
	computeFunc func(ctx context.Context) (int64, error),
) (int64, error) {
	// 自动生成缓存 Key（MD5 哈希）
	key := c.buildCountKey(cond)

	// 复用 GetOrCompute
	return c.GetOrCompute(ctx, key, computeFunc)
}

// Key 返回条件对应的计数缓存 Key。
// DAO 在写入后需要失效同一条件时使用，避免重复实现 key 规则。
func (c *CountCache) Key(cond QueryCond) string {
	return c.buildCountKey(cond)
}

// buildCountKey 生成计数缓存 Key（MD5 哈希）
// 格式：{keyPrefix}:{md5_hash}
func (c *CountCache) buildCountKey(cond QueryCond) string {
	// 构建原始字符串（包含所有查询条件）
	raw := fmt.Sprintf("where:%s|args:%v",
		cond.Where, cond.Args,
	)

	// MD5 哈希（确保 Key 长度固定）
	hash := fmt.Sprintf("%x", md5.Sum([]byte(raw)))

	// 返回带前缀的 Key
	return fmt.Sprintf("%s:%s", c.keyPrefix, hash)
}

// Invalidate 清除指定 Key 的缓存
func (c *CountCache) Invalidate(ctx context.Context, key string) error {
	klog.Debugf("[CountCache] delete: %s", key)
	return c.redis.Del(ctx, key).Err()
}

// InvalidateBatch 批量清除缓存
func (c *CountCache) InvalidateBatch(ctx context.Context, keys []string) error {
	if len(keys) == 0 {
		return nil
	}

	klog.Debugf("[CountCache] delete batch: %v (total=%d)", keys, len(keys))
	return c.redis.Del(ctx, keys...).Err()
}

// SetTTL 设置缓存过期时间（运行时调整）
func (c *CountCache) SetTTL(ttl time.Duration) {
	if ttl > 0 {
		c.defaultTTL = ttl
	}
}

// SetKeyPrefix 设置缓存 Key 前缀（运行时调整）
func (c *CountCache) SetKeyPrefix(prefix string) {
	if prefix != "" {
		c.keyPrefix = prefix
	}
}
