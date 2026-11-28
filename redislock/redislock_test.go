package redislock

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestLocker(t *testing.T) (*Locker, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return NewLocker(rdb), mr
}

func TestTryObtainFailFast(t *testing.T) {
	locker, _ := newTestLocker(t)
	ctx := context.Background()

	ok, err := locker.TryObtain(ctx, "lock:key", time.Minute)
	require.NoError(t, err)
	assert.True(t, ok)

	ok, err = locker.TryObtain(ctx, "lock:key", time.Minute)
	require.NoError(t, err)
	assert.False(t, ok)
}

func TestTryObtainLockRelease(t *testing.T) {
	locker, _ := newTestLocker(t)
	ctx := context.Background()

	lock, err := locker.TryObtainLock(ctx, "lock:release", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, lock)

	held, err := locker.TryObtainLock(ctx, "lock:release", time.Minute)
	require.NoError(t, err)
	assert.Nil(t, held)

	require.NoError(t, lock.Release(ctx))

	again, err := locker.TryObtainLock(ctx, "lock:release", time.Minute)
	require.NoError(t, err)
	assert.NotNil(t, again)
	require.NoError(t, again.Release(ctx))
}

func TestObtainWithRetry(t *testing.T) {
	locker, _ := newTestLocker(t)
	ctx := context.Background()

	lock, err := locker.ObtainWithRetry(ctx, "lock:retry", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, lock)
	require.NoError(t, lock.Release(ctx))
}

func TestLockerRedisFailure(t *testing.T) {
	locker, mr := newTestLocker(t)
	mr.Close()

	_, err := locker.TryObtain(context.Background(), "lock:key", time.Minute)
	assert.Error(t, err)
	_, err = locker.TryObtainLock(context.Background(), "lock:key", time.Minute)
	assert.Error(t, err)
}

func TestNilLocker(t *testing.T) {
	var locker *Locker
	_, err := locker.TryObtain(context.Background(), "lock:key", time.Minute)
	assert.ErrorIs(t, err, errNilClient)

	_, err = locker.ObtainWithRetry(context.Background(), "lock:key", time.Minute)
	assert.ErrorIs(t, err, errNilClient)

	_, err = locker.TryObtainLock(context.Background(), "lock:key", time.Minute)
	assert.ErrorIs(t, err, errNilClient)
}
