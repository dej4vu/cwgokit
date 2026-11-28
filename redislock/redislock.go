package redislock

import (
	"context"
	"errors"
	"time"

	rlock "github.com/bsm/redislock"
	"github.com/redis/go-redis/v9"
)

var errNilClient = errors.New("redislock: redis client is nil")

// Locker 绑定一个 Redis 实例的分布式锁客户端。
type Locker struct {
	client *rlock.Client
	redis  *redis.Client
}

// NewLocker 创建分布式锁客户端。
func NewLocker(redisClient *redis.Client) *Locker {
	return &Locker{
		client: rlock.New(redisClient),
		redis:  redisClient,
	}
}

func (l *Locker) ready() error {
	if l == nil || l.redis == nil {
		return errNilClient
	}
	return nil
}

func (l *Locker) ObtainWithRetry(ctx context.Context, key string, duration time.Duration) (*rlock.Lock, error) {
	if err := l.ready(); err != nil {
		return nil, err
	}
	return l.client.Obtain(ctx, key, duration, &rlock.Options{
		RetryStrategy: rlock.LinearBackoff(1 * time.Second),
	})
}

// TryObtain 尝试获取锁(不重试,失败立即返回)。
// 拿到锁返回 (true, nil);锁已被持有返回 (false, nil);其他错误(如 Redis 不可用)返回 (false, err)。
func (l *Locker) TryObtain(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if err := l.ready(); err != nil {
		return false, err
	}
	_, err := l.client.Obtain(ctx, key, ttl, &rlock.Options{
		RetryStrategy: rlock.NoRetry(), // fail-fast:拿不到立即返回,不阻塞消费循环
	})
	if err != nil {
		if errors.Is(err, rlock.ErrNotObtained) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// TryObtainLock 尝试获取锁(不重试)并返回锁对象,供调用方在使用完毕后 Release。
// 锁已被持有返回 (nil, nil);Redis 不可用等错误返回 (nil, err)。
func (l *Locker) TryObtainLock(ctx context.Context, key string, ttl time.Duration) (*rlock.Lock, error) {
	if err := l.ready(); err != nil {
		return nil, err
	}
	lock, err := l.client.Obtain(ctx, key, ttl, &rlock.Options{
		RetryStrategy: rlock.NoRetry(),
	})
	if err != nil {
		if errors.Is(err, rlock.ErrNotObtained) {
			return nil, nil
		}
		return nil, err
	}
	return lock, nil
}
