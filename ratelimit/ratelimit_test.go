package ratelimit

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestLimiter(t *testing.T) (*Limiter, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return NewLimiter(rdb), mr
}

func TestLimiterAllowWindows(t *testing.T) {
	limiter, _ := newTestLimiter(t)
	ctx := context.Background()

	tests := []struct {
		name string
		key  string
		call func() bool
	}{
		{"minute", "minute", func() bool { return limiter.AllowPerMinute(ctx, "minute", 1) }},
		{"second", "second", func() bool { return limiter.AllowPerSecond(ctx, "second", 1) }},
		{"hour", "hour", func() bool { return limiter.AllowPerHour(ctx, "hour", 1) }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.True(t, tc.call())
			assert.False(t, tc.call())
		})
	}
}

func TestLimiterRejectsNonPositiveRate(t *testing.T) {
	limiter, _ := newTestLimiter(t)
	ctx := context.Background()
	assert.False(t, limiter.AllowPerMinute(ctx, "k", 0))
	assert.False(t, limiter.AllowPerMinute(ctx, "k", -1))
}

func TestLimiterRedisFailure(t *testing.T) {
	limiter, mr := newTestLimiter(t)
	mr.Close()
	assert.False(t, limiter.AllowPerSecond(context.Background(), "k", 1))
}

func TestNilLimiter(t *testing.T) {
	var limiter *Limiter
	assert.False(t, limiter.AllowPerMinute(context.Background(), "k", 1))
	assert.False(t, NewLimiter(nil).AllowPerMinute(context.Background(), "k", 1))
}

func TestLimiterAllowsBurstWithinWindow(t *testing.T) {
	limiter, _ := newTestLimiter(t)
	ctx := context.Background()
	assert.True(t, limiter.AllowPerMinute(ctx, "burst", 5))
	time.Sleep(10 * time.Millisecond)
	assert.True(t, limiter.AllowPerMinute(ctx, "burst", 5))
}

func TestNewLimiterWithMiniredis(t *testing.T) {
	limiter, _ := newTestLimiter(t)
	require.NotNil(t, limiter.limiter)
}
