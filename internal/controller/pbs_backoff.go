package controller

import (
	"math/rand"
	"time"
)

type pbsBackoff struct {
	failures uint
	next     time.Time
}

func (b *pbsBackoff) fail(now time.Time) time.Duration {
	base := (3 * time.Second) << b.failures

	if b.failures < 3 {
		b.failures++
	}

	jitter := time.Duration(rand.Int63n(int64(base/4) + 1))
	delay := base + jitter

	b.next = now.Add(delay)
	return delay
}

func (b *pbsBackoff) remaining(now time.Time) time.Duration {
	return b.next.Sub(now)
}

func (b *pbsBackoff) reset() {
	*b = pbsBackoff{}
}
