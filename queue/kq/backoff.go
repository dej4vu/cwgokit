package kq

import (
	"context"
	"math/rand/v2"
	"time"
)

const (
	fetchBackoffBase = 100 * time.Millisecond
	fetchBackoffMax  = 30 * time.Second
)

// newFetchBackoff 构造 fetch 失败后的退避:100ms 起、上限 30s、带抖动。
func newFetchBackoff() *backoff {
	return newBackoff(fetchBackoffBase, fetchBackoffMax, 2, 1)
}

// backoff 指数退避,带抖动与上限。fetch 失败与 handler 重试共用。
//
// next 返回 [d, d*(1+jitter)) 内的随机值,其中 d 是当前退避(首次为 base,
// 之后每次乘 mult 并封顶 max)。下界取 d 而不是 d*(1-jitter),保证抖动
// 不会把退避缩短到低于名义值:failure 越多等得越久这条性质仍然成立。
type backoff struct {
	base    time.Duration
	max     time.Duration
	mult    float64
	jitter  float64
	current time.Duration
}

// newBackoff 构造退避器。非法参数按保守值归一:base 非正取 500ms,
// max 小于 base 时取 base,mult 小于 1 取 1,jitter 为负取 0。
func newBackoff(base, max time.Duration, mult, jitter float64) *backoff {
	if base <= 0 {
		base = 500 * time.Millisecond
	}
	if max < base {
		max = base
	}
	if mult < 1 {
		mult = 1
	}
	if jitter < 0 {
		jitter = 0
	}
	return &backoff{base: base, max: max, mult: mult, jitter: jitter}
}

// next 返回下一次等待时长,并推进内部退避:成功后 should reset。
func (b *backoff) next() time.Duration {
	if b.current == 0 {
		b.current = b.base
	}
	delay := b.current
	if b.jitter > 0 {
		// #nosec G404 -- retry jitter does not need a cryptographic RNG
		delay += time.Duration(rand.Int64N(int64(float64(b.current)*b.jitter) + 1))
	}
	b.current = min(time.Duration(float64(b.current)*b.mult), b.max)
	return delay
}

// reset 把退避恢复到起点,用于成功之后。
func (b *backoff) reset() {
	b.current = 0
}

// wait 等待 d,ctx 结束时提前返回。
func (b *backoff) wait(ctx context.Context, d time.Duration) {
	sleepCtx(ctx, d)
}
