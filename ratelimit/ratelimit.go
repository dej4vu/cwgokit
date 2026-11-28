package ratelimit

import (
	"context"

	"github.com/go-redis/redis_rate/v10"
	"github.com/redis/go-redis/v9"

	"github.com/dej4vu/cwgokit/logx"
)

// Limiter 绑定一个 Redis 实例的限流器；不同实例之间互不影响。
type Limiter struct {
	limiter *redis_rate.Limiter
}

// NewLimiter 创建限流器。
func NewLimiter(redisClient *redis.Client) *Limiter {
	if redisClient == nil {
		return &Limiter{}
	}
	return &Limiter{limiter: redis_rate.NewLimiter(redisClient)}
}

// 允许每分钟通过次数
func (l *Limiter) AllowPerMinute(ctx context.Context, key string, rate int) bool {
	return l.allowWithRate(ctx, key, rate, redis_rate.PerMinute)
}

// 允许每秒钟通过次数
func (l *Limiter) AllowPerSecond(ctx context.Context, key string, rate int) bool {
	return l.allowWithRate(ctx, key, rate, redis_rate.PerSecond)
}

// 允许每小时通过次数
func (l *Limiter) AllowPerHour(ctx context.Context, key string, rate int) bool {
	return l.allowWithRate(ctx, key, rate, redis_rate.PerHour)
}

// 通用限流函数
func (l *Limiter) allowWithRate(ctx context.Context, key string, rate int, rateFunc func(int) redis_rate.Limit) bool {
	// 参数校验
	if rate <= 0 {
		logx.CtxWarnf(ctx, "Allow rate must be positive: %s %d", key, rate)
		return false
	}
	if l == nil || l.limiter == nil {
		logx.CtxErrorf(ctx, "Allow failed: limiter is not initialized")
		return false
	}

	limit := rateFunc(rate)
	result, err := l.limiter.Allow(ctx, key, limit)

	if err != nil {
		logx.CtxErrorf(ctx, "Allow error %s %d %v", key, rate, err)
		return false
	}

	// result.Allowed 是 int，表示允许通过的请求数量
	if result.Allowed <= 0 {
		logx.CtxDebugf(ctx, "Allow limited %s, remaining %d, allowed %d", key, result.Remaining, result.Allowed)
		return false
	}

	logx.CtxDebugf(ctx, "Allow allowed %s, remaining %d, allowed %d", key, result.Remaining, result.Allowed)
	return true
}
