package cachex

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
)

func TestCountCache_GetOrCompute(t *testing.T) {
	// 创建 miniredis 模拟 Redis
	mr, err := miniredis.Run()
	assert.NoError(t, err)
	defer mr.Close()

	// 创建 Redis 客户端
	redisClient := redis.NewClient(&redis.Options{
		Addr: mr.Addr(),
	})

	// 创建 CountCache（TTL 3 分钟）
	countCache := NewCountCache(redisClient, 3*time.Minute)

	ctx := context.Background()

	// 测试1：缓存未命中时调用 computeFunc
	t.Run("cache_miss", func(t *testing.T) {
		key := "test_count:1"
		expectedCount := int64(100)

		// 第一次调用，缓存未命中
		count, err := countCache.GetOrCompute(ctx, key, func(ctx context.Context) (int64, error) {
			return expectedCount, nil
		})

		assert.NoError(t, err)
		assert.Equal(t, expectedCount, count)

		// 验证缓存已设置
		cached, err := redisClient.Get(ctx, key).Int64()
		assert.NoError(t, err)
		assert.Equal(t, expectedCount, cached)
	})

	// 测试2：缓存命中时不调用 computeFunc
	t.Run("cache_hit", func(t *testing.T) {
		key := "test_count:2"
		expectedCount := int64(200)

		// 预先设置缓存
		redisClient.Set(ctx, key, expectedCount, 3*time.Minute)

		// 第二次调用，缓存命中
		computeCalled := false
		count, err := countCache.GetOrCompute(ctx, key, func(ctx context.Context) (int64, error) {
			computeCalled = true
			return 999, nil // 不应该被调用
		})

		assert.NoError(t, err)
		assert.Equal(t, expectedCount, count)
		assert.False(t, computeCalled, "computeFunc should not be called when cache hit")
	})

	// 测试3：computeFunc 返回错误
	t.Run("compute_error", func(t *testing.T) {
		key := "test_count:3"

		count, err := countCache.GetOrCompute(ctx, key, func(ctx context.Context) (int64, error) {
			return 0, errors.New("database error")
		})

		assert.Error(t, err)
		assert.Equal(t, int64(0), count)
		assert.Contains(t, err.Error(), "compute failed")
	})

	// 测试4：缓存 0 值（防穿透）
	t.Run("cache_zero", func(t *testing.T) {
		key := "test_count:4"

		// 第一次调用，返回 0
		count, err := countCache.GetOrCompute(ctx, key, func(ctx context.Context) (int64, error) {
			return 0, nil
		})

		assert.NoError(t, err)
		assert.Equal(t, int64(0), count)

		// 验证缓存已设置（即使值为 0）
		cached, err := redisClient.Get(ctx, key).Int64()
		assert.NoError(t, err)
		assert.Equal(t, int64(0), cached)

		// 第二次调用，缓存命中（不调用 computeFunc）
		computeCalled := false
		count, err = countCache.GetOrCompute(ctx, key, func(ctx context.Context) (int64, error) {
			computeCalled = true
			return 999, nil
		})

		assert.NoError(t, err)
		assert.Equal(t, int64(0), count)
		assert.False(t, computeCalled, "computeFunc should not be called when cache hit (zero value)")
	})

	// 测试5：singleflight 防击穿（并发调用相同 key）
	t.Run("singleflight", func(t *testing.T) {
		key := "test_count:5"
		callCount := 0

		// 并发调用 10 次
		done := make(chan int64, 10)
		for i := 0; i < 10; i++ {
			go func() {
				count, err := countCache.GetOrCompute(ctx, key, func(ctx context.Context) (int64, error) {
					callCount++
					time.Sleep(100 * time.Millisecond) // 模拟慢查询
					return int64(300), nil
				})
				assert.NoError(t, err)
				done <- count
			}()
		}

		// 收集结果
		for i := 0; i < 10; i++ {
			count := <-done
			assert.Equal(t, int64(300), count)
		}

		// 验证 computeFunc 只调用一次（singleflight 效果）
		assert.Equal(t, 1, callCount, "computeFunc should be called only once due to singleflight")
	})

	// 测试6：首个请求 Context 取消不会导致 singleflight 执行体中断
	t.Run("singleflight_context_cancel_isolation", func(t *testing.T) {
		key := "test_count:6"
		ctxCanceled, cancel := context.WithCancel(ctx)

		started := make(chan struct{})
		var count2 int64
		var err2 error
		done1 := make(chan struct{})
		done2 := make(chan struct{})

		// 请求1使用即将取消的 Context 发起调用
		go func() {
			_, _ = countCache.GetOrCompute(ctxCanceled, key, func(innerCtx context.Context) (int64, error) {
				close(started)
				time.Sleep(80 * time.Millisecond)
				// 验证 innerCtx 并未被 cancel 打断
				if innerCtx.Err() != nil {
					return 0, innerCtx.Err()
				}
				return int64(666), nil
			})
			close(done1)
		}()

		<-started
		cancel() // 触发请求1 Context 取消

		// 请求2使用正常的 context 并发加入
		go func() {
			count2, err2 = countCache.GetOrCompute(ctx, key, func(innerCtx context.Context) (int64, error) {
				return int64(999), nil
			})
			close(done2)
		}()

		<-done1
		<-done2

		assert.NoError(t, err2)
		assert.Equal(t, int64(666), count2)
	})
}

func TestCountCache_Invalidate(t *testing.T) {
	mr, err := miniredis.Run()
	assert.NoError(t, err)
	defer mr.Close()

	redisClient := redis.NewClient(&redis.Options{
		Addr: mr.Addr(),
	})

	countCache := NewCountCache(redisClient, 3*time.Minute)
	ctx := context.Background()

	// 设置缓存
	key := "test_count:invalidate"
	redisClient.Set(ctx, key, 100, 3*time.Minute)

	// 验证缓存存在
	cached, err := redisClient.Get(ctx, key).Int64()
	assert.NoError(t, err)
	assert.Equal(t, int64(100), cached)

	// 清除缓存
	err = countCache.Invalidate(ctx, key)
	assert.NoError(t, err)

	// 验证缓存已清除
	cached, err = redisClient.Get(ctx, key).Int64()
	assert.Error(t, err) // Redis Nil 错误
	assert.Equal(t, int64(0), cached)
}

func TestCountCache_InvalidateBatch(t *testing.T) {
	mr, err := miniredis.Run()
	assert.NoError(t, err)
	defer mr.Close()

	redisClient := redis.NewClient(&redis.Options{
		Addr: mr.Addr(),
	})

	countCache := NewCountCache(redisClient, 3*time.Minute)
	ctx := context.Background()

	// 设置多个缓存
	keys := []string{"test_count:1", "test_count:2", "test_count:3"}
	for i, key := range keys {
		redisClient.Set(ctx, key, int64(i*100), 3*time.Minute)
	}

	// 批量清除缓存
	err = countCache.InvalidateBatch(ctx, keys)
	assert.NoError(t, err)

	// 验证所有缓存已清除
	for _, key := range keys {
		cached, err := redisClient.Get(ctx, key).Int64()
		assert.Error(t, err) // Redis Nil 错误
		assert.Equal(t, int64(0), cached)
	}
}

func TestNewCountCache_DefaultTTL(t *testing.T) {
	mr, err := miniredis.Run()
	assert.NoError(t, err)
	defer mr.Close()

	redisClient := redis.NewClient(&redis.Options{
		Addr: mr.Addr(),
	})

	// 测试1：传入负值 TTL，使用默认值
	countCache := NewCountCache(redisClient, -1*time.Minute)
	assert.Equal(t, 3*time.Minute, countCache.defaultTTL)

	// 测试2：传入 0 TTL，使用默认值
	countCache = NewCountCache(redisClient, 0)
	assert.Equal(t, 3*time.Minute, countCache.defaultTTL)

	// 测试3：传入有效 TTL
	countCache = NewCountCache(redisClient, 5*time.Minute)
	assert.Equal(t, 5*time.Minute, countCache.defaultTTL)
}

func TestCountCache_SetKeyPrefix(t *testing.T) {
	mr, err := miniredis.Run()
	assert.NoError(t, err)
	defer mr.Close()

	redisClient := redis.NewClient(&redis.Options{
		Addr: mr.Addr(),
	})

	countCache := NewCountCache(redisClient, 3*time.Minute)

	// 默认前缀是 "count"
	assert.Equal(t, "count", countCache.keyPrefix)

	// 设置新前缀
	countCache.SetKeyPrefix("note_count")
	assert.Equal(t, "note_count", countCache.keyPrefix)

	// 传入空字符串不生效
	countCache.SetKeyPrefix("")
	assert.Equal(t, "note_count", countCache.keyPrefix)
}

func TestCountCache_GetOrComputeByCond(t *testing.T) {
	mr, err := miniredis.Run()
	assert.NoError(t, err)
	defer mr.Close()

	redisClient := redis.NewClient(&redis.Options{
		Addr: mr.Addr(),
	})

	countCache := NewCountCache(redisClient, 3*time.Minute)
	ctx := context.Background()

	// 测试1：使用 QueryCond 自动生成 Key
	t.Run("auto_key_generation", func(t *testing.T) {
		cond := QueryCond{
			Where: "status = ? AND color_mode = ?",
			Args:  []any{1, "dark"},
		}

		expectedCount := int64(100)
		count, err := countCache.GetOrComputeByCond(ctx, cond, func(ctx context.Context) (int64, error) {
			return expectedCount, nil
		})

		assert.NoError(t, err)
		assert.Equal(t, expectedCount, count)

		// 验证缓存已设置（Key 是自动生成的）
		// 手动计算预期的 Key
		expectedKey := countCache.buildCountKey(cond)
		cached, err := redisClient.Get(ctx, expectedKey).Int64()
		assert.NoError(t, err)
		assert.Equal(t, expectedCount, cached)
	})

	// 测试2：相同 QueryCond 应命中缓存
	t.Run("same_cond_cache_hit", func(t *testing.T) {
		cond := QueryCond{
			Where: "status = ?",
			Args:  []any{1},
		}

		// 第一次调用，缓存未命中
		callCount := 0
		count1, err := countCache.GetOrComputeByCond(ctx, cond, func(ctx context.Context) (int64, error) {
			callCount++
			return int64(200), nil
		})
		assert.NoError(t, err)
		assert.Equal(t, int64(200), count1)
		assert.Equal(t, 1, callCount)

		// 第二次调用，缓存命中
		count2, err := countCache.GetOrComputeByCond(ctx, cond, func(ctx context.Context) (int64, error) {
			callCount++
			return int64(999), nil // 不应该被调用
		})
		assert.NoError(t, err)
		assert.Equal(t, int64(200), count2) // 返回缓存值
		assert.Equal(t, 1, callCount)       // computeFunc 只调用一次
	})

	// 测试3：不同 QueryCond 应有不同 Key
	t.Run("different_cond_different_key", func(t *testing.T) {
		cond1 := QueryCond{
			Where: "status = ?",
			Args:  []any{1},
		}

		cond2 := QueryCond{
			Where: "status = ?",
			Args:  []any{2},
		}

		key1 := countCache.buildCountKey(cond1)
		key2 := countCache.buildCountKey(cond2)

		// 不同的条件应生成不同的 Key
		assert.NotEqual(t, key1, key2)
	})

	// 测试4：MD5 Key 长度固定
	t.Run("md5_key_length", func(t *testing.T) {
		cond := QueryCond{
			Where: "status = ? AND color_mode = ? AND category = ?",
			Args:  []any{1, "dark", "tech"},
		}

		key := countCache.buildCountKey(cond)

		// MD5 哈希长度固定（32 字符） + 前缀
		// 格式：count:{32-char-hash}
		assert.Equal(t, 38, len(key)) // "count:" (6) + MD5 (32)
	})
}
