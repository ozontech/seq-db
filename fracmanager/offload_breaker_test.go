package fracmanager

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestOffloadBreakerAllowsWhileFailing(t *testing.T) {
	b := newOffloadBreaker()
	now := time.Now()
	b.now = func() time.Time { return now }

	for range 5 {
		now = now.Add(2 * time.Second)
		b.recordFailure()
		if b.allowAttempt() == false {
			t.Fatalf("attempt must be allowed during first %s of continuous failures", offloadBreakerOpenAfter)
		}
	}
}

func TestOffloadBreakerOpensAfterTenSeconds(t *testing.T) {
	b := newOffloadBreaker()
	now := time.Now()
	b.now = func() time.Time { return now }

	b.recordFailure()
	assert.True(t, b.allowAttempt())

	now = now.Add(offloadBreakerOpenAfter - time.Second)
	b.recordFailure()
	assert.False(t, b.open)

	now = now.Add(time.Second)
	b.recordFailure()
	assert.True(t, b.open)
	assert.False(t, b.allowAttempt())

	now = now.Add(offloadBreakerProbeInterval)
	assert.True(t, b.allowAttempt())
}

func TestOffloadBreakerProbeEveryTenSeconds(t *testing.T) {
	b := newOffloadBreaker()
	now := time.Now()
	b.now = func() time.Time { return now }

	b.recordFailure()
	now = now.Add(offloadBreakerOpenAfter)
	b.recordFailure()
	assert.True(t, b.open)

	for range 5 {
		now = now.Add(offloadBreakerProbeInterval)
		assert.True(t, b.allowAttempt())

		b.recordFailure()
		assert.False(t, b.allowAttempt())
	}
}

func TestOffloadBreakerSingleProbePerInterval(t *testing.T) {
	b := newOffloadBreaker()
	now := time.Now()
	b.now = func() time.Time { return now }

	b.recordFailure()
	now = now.Add(offloadBreakerOpenAfter)
	b.recordFailure()
	assert.True(t, b.open)

	now = now.Add(offloadBreakerProbeInterval)
	assert.True(t, b.allowAttempt())
	assert.False(t, b.allowAttempt())
	assert.False(t, b.allowAttempt())
}

func TestOffloadBreakerClosesOnSuccess(t *testing.T) {
	b := newOffloadBreaker()
	now := time.Now()
	b.now = func() time.Time { return now }

	b.recordFailure()
	now = now.Add(offloadBreakerOpenAfter)
	b.recordFailure()
	assert.True(t, b.open)

	b.recordSuccess()

	assert.True(t, b.allowAttempt())
	assert.False(t, b.open)
	assert.True(t, b.failingSince.IsZero())
}
