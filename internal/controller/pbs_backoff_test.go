package controller

import (
	"testing"
	"time"
)

func TestPBSBackoff(t *testing.T) {
	var b pbsBackoff
	now := time.Now()

	for _, base := range []time.Duration{
		3, 6, 12, 24, 24, 24,
	} {
		min := base * time.Second
		max := min + min/4

		delay := b.fail(now)

		if delay < min || delay > max {
			t.Fatalf("invalid delay: %s", delay)
		}

		if b.remaining(now) != delay {
			t.Fatal("incorrect retry deadline")
		}
	}

	b.reset()

	if b.failures != 0 || b.remaining(now) > 0 {
		t.Fatal("backoff reset failed")
	}
}
