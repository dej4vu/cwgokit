package ratelimit

import (
	"context"
	"sync"

	"github.com/cloudwego/kitex/pkg/klog"
	"github.com/go-redis/redis_rate/v10"
	"github.com/redis/go-redis/v9"
)

var once sync.Once
var Limiter *redis_rate.Limiter

func InitLimiter(redisClient *redis.Client) {
	once.Do(func() {
		Limiter = redis_rate.NewLimiter(redisClient)
	})
}

// 允许每分钟通过次数
func AllowPerMinute(ctx context.Context, key string, rate int) bool {
	return allowWithRate(ctx, key, rate, redis_rate.PerMinute)
}

// 允许每秒钟通过次数
func AllowPerSecond(ctx context.Context, key string, rate int) bool {
	return allowWithRate(ctx, key, rate, redis_rate.PerSecond)
}

// 允许每小时通过次数
func AllowPerHour(ctx context.Context, key string, rate int) bool {
	return allowWithRate(ctx, key, rate, redis_rate.PerHour)
}

// 通用限流函数
func allowWithRate(ctx context.Context, key string, rate int, rateFunc func(int) redis_rate.Limit) bool {
	// 参数校验
	if rate <= 0 {
		klog.CtxWarnf(ctx, "Allow rate must be positive: %s %d", key, rate)
		return false
	}

	limit := rateFunc(rate)
	result, err := Limiter.Allow(ctx, key, limit)

	if err != nil {
		klog.CtxErrorf(ctx, "Allow error %s %d %v", key, rate, err)
		return false
	}

	// result.Allowed 是 int，表示允许通过的请求数量
	if result.Allowed <= 0 {
		klog.CtxDebugf(ctx, "Allow limited %s, remaining %d, allowed %d", key, result.Remaining, result.Allowed)
		return false
	}

	klog.CtxDebugf(ctx, "Allow allowed %s, remaining %d, allowed %d", key, result.Remaining, result.Allowed)
	return true
}
