package fracmanager

import (
	"sync"
	"time"

	"github.com/ozontech/seq-db/logger"
)

const (
	offloadBreakerOpenAfter     = 10 * time.Second
	offloadBreakerProbeInterval = 10 * time.Second
)

type offloadBreaker struct {
	mu           sync.Mutex
	now          func() time.Time
	failingSince time.Time
	openUntil    time.Time
	open         bool
}

func newOffloadBreaker() *offloadBreaker {
	return &offloadBreaker{now: time.Now}
}

func (b *offloadBreaker) allowAttempt() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	if !b.open {
		return true
	}

	now := b.now()
	if now.Before(b.openUntil) {
		return false
	}
	b.openUntil = now.Add(offloadBreakerProbeInterval)
	return true
}

func (b *offloadBreaker) recordFailure() {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := b.now()
	if b.failingSince.IsZero() {
		b.failingSince = now
	}
	if now.Sub(b.failingSince) < offloadBreakerOpenAfter {
		return
	}

	if !b.open {
		logger.Warn("offload circuit breaker opened")
		offloadingBreakerOpen.Set(1)
		b.open = true
	}

	b.openUntil = now.Add(offloadBreakerProbeInterval)
}

func (b *offloadBreaker) recordSuccess() {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.open {
		logger.Info("offload circuit breaker closed")
		offloadingBreakerOpen.Set(0)
	}

	b.failingSince = time.Time{}
	b.openUntil = time.Time{}
	b.open = false
}
