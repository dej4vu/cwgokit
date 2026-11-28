package redislock

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/bsm/redislock"
	"github.com/redis/go-redis/v9"
)

var (
	once   sync.Once
	Locker *redislock.Client
)

func InitLocker(redisClient *redis.Client) {
	once.Do(func() {
		Locker = redislock.New(redisClient)
	})
}

func ObtainWithRetry(ctx context.Context, key string, duration time.Duration) (*redislock.Lock, error) {
	return Locker.Obtain(ctx, key, duration, &redislock.Options{
		RetryStrategy: redislock.LinearBackoff(1 * time.Second),
	})
}

// TryObtain 尝试获取锁(不重试,失败立即返回)。
// 拿到锁返回 (true, nil);锁已被持有返回 (false, nil);其他错误(如 Redis 不可用)返回 (false, err)。
func TryObtain(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	_, err := Locker.Obtain(ctx, key, ttl, &redislock.Options{
		RetryStrategy: redislock.NoRetry(), // fail-fast:拿不到立即返回,不阻塞消费循环
	})
	if err != nil {
		if errors.Is(err, redislock.ErrNotObtained) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// TryObtainLock 尝试获取锁(不重试)并返回锁对象,供调用方在使用完毕后 Release。
// 锁已被持有返回 (nil, nil);Redis 不可用等错误返回 (nil, err)。
func TryObtainLock(ctx context.Context, key string, ttl time.Duration) (*redislock.Lock, error) {
	lock, err := Locker.Obtain(ctx, key, ttl, &redislock.Options{
		RetryStrategy: redislock.NoRetry(),
	})
	if err != nil {
		if errors.Is(err, redislock.ErrNotObtained) {
			return nil, nil
		}
		return nil, err
	}
	return lock, nil
}
