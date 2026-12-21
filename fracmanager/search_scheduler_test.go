package fracmanager

import (
	"context"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSearchScheduler_ChoosesImplementation(t *testing.T) {
	_, ok := newSearchScheduler(1, true).(*fairSearchScheduler)
	require.True(t, ok)

	_, ok = newSearchScheduler(1, false).(*legacySearchScheduler)
	require.True(t, ok)
}

func newFairTestScheduler(t *testing.T, workers int) *fairSearchScheduler {
	t.Helper()
	s, ok := newSearchScheduler(workers, true).(*fairSearchScheduler)
	require.True(t, ok)
	return s
}

func waitForWaiters(t *testing.T, s *fairSearchScheduler, want int) {
	t.Helper()
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.waiters.Len() == want
	}, 5*time.Second, time.Millisecond)
}

func receiveQuery(t *testing.T, ch chan *searchQuery) *searchQuery {
	t.Helper()
	select {
	case c := <-ch:
		return c
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for grant")
		return nil
	}
}

func TestSearchScheduler_FairGrantOrder(t *testing.T) {
	s := newFairTestScheduler(t, 1)
	heavy := s.newQuery()
	light := s.newQuery()
	defer s.closeQuery(heavy)
	defer s.closeQuery(light)

	ctx := context.Background()
	require.NoError(t, s.acquire(ctx, heavy))

	acquired := make(chan *searchQuery, 2)
	go func() {
		_ = s.acquire(ctx, heavy)
		acquired <- heavy
	}()
	go func() {
		_ = s.acquire(ctx, light)
		acquired <- light
	}()

	waitForWaiters(t, s, 2)

	s.release(heavy, 100*time.Millisecond)

	granted := receiveQuery(t, acquired)
	require.Same(t, light, granted, "grant must bypass the client ahead in vruntime")

	s.release(light, time.Millisecond)

	granted = receiveQuery(t, acquired)
	require.Same(t, heavy, granted)

	s.release(heavy, time.Millisecond)

	s.mu.Lock()
	defer s.mu.Unlock()
	require.Equal(t, 1, s.free)
	require.Equal(t, 0, s.waiters.Len())
}

func TestLegacySearchScheduler_CancelledContextDoesNotTakeFreeSlot(t *testing.T) {
	s, ok := newSearchScheduler(1, false).(*legacySearchScheduler)
	require.True(t, ok)

	query := s.newQuery()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.ErrorIs(t, s.acquire(ctx, query), context.Canceled)
	require.NoError(t, s.acquire(context.Background(), s.newQuery()))
	s.release(nil, 0)
}

func TestSearchScheduler_CancelledContextDoesNotTakeFreeSlot(t *testing.T) {
	s := newFairTestScheduler(t, 1)
	query := s.newQuery()
	defer s.closeQuery(query)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.ErrorIs(t, s.acquire(ctx, query), context.Canceled)

	s.mu.Lock()
	defer s.mu.Unlock()
	require.Equal(t, 1, s.free)
	require.Equal(t, 0, s.waiters.Len())
}

func TestSearchScheduler_FairTieBreakerUsesWaitOrder(t *testing.T) {
	s := newFairTestScheduler(t, 1)
	holder := s.newQuery()
	earlier := s.newQuery()
	later := s.newQuery()
	defer s.closeQuery(holder)
	defer s.closeQuery(earlier)
	defer s.closeQuery(later)

	require.NoError(t, s.acquire(context.Background(), holder))

	acquired := make(chan *searchQuery, 2)
	go func() {
		_ = s.acquire(context.Background(), later)
		acquired <- later
	}()
	waitForWaiters(t, s, 1)

	go func() {
		_ = s.acquire(context.Background(), earlier)
		acquired <- earlier
	}()
	waitForWaiters(t, s, 2)

	s.release(holder, time.Millisecond)

	granted := receiveQuery(t, acquired)
	require.Same(t, later, granted, "equal vruntimes must use wait order")

	s.release(later, time.Millisecond)

	granted = receiveQuery(t, acquired)
	require.Same(t, earlier, granted)

	s.release(earlier, time.Millisecond)

	s.mu.Lock()
	defer s.mu.Unlock()
	require.Equal(t, 1, s.free)
	require.Equal(t, 0, s.waiters.Len())
}

func TestSearchScheduler_NewClientClampedToMinVruntime(t *testing.T) {
	s := newFairTestScheduler(t, 2)
	a := s.newQuery()
	defer s.closeQuery(a)

	require.NoError(t, s.acquire(context.Background(), a))
	s.release(a, 50*time.Millisecond)

	b := s.newQuery()
	defer s.closeQuery(b)
	require.Equal(t, 50*time.Millisecond, b.vruntime)

	c := s.newQuery()
	defer s.closeQuery(c)
	require.Equal(t, 50*time.Millisecond, c.vruntime)
}

func TestSearchScheduler_CancelWhileWaiting(t *testing.T) {
	s := newFairTestScheduler(t, 1)
	holder := s.newQuery()
	defer s.closeQuery(holder)

	ctx, cancel := context.WithCancel(context.Background())
	waiter := s.newQuery()
	defer s.closeQuery(waiter)

	require.NoError(t, s.acquire(context.Background(), holder))

	done := make(chan error, 1)
	go func() { done <- s.acquire(ctx, waiter) }()

	waitForWaiters(t, s, 1)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)

	s.release(holder, time.Millisecond)

	fresh := s.newQuery()
	defer s.closeQuery(fresh)
	require.NoError(t, s.acquire(context.Background(), fresh))
	s.release(fresh, time.Millisecond)

	s.mu.Lock()
	defer s.mu.Unlock()
	require.Equal(t, 1, s.free)
	require.Equal(t, 0, s.waiters.Len())
}

func TestSearchScheduler_NoTokenLeaksUnderStress(t *testing.T) {
	const (
		workers    = 8
		clientsNum = 32
		iterations = 50
	)

	s := newFairTestScheduler(t, workers)

	var wg sync.WaitGroup
	for i := 0; i < clientsNum; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			q := s.newQuery()
			defer s.closeQuery(q)
			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(rand.Intn(30))*time.Millisecond)
			defer cancel()
			for j := 0; j < iterations; j++ {
				if err := s.acquire(ctx, q); err != nil {
					return
				}
				time.Sleep(time.Duration(rand.Intn(100)) * time.Microsecond)
				s.release(q, time.Duration(rand.Intn(10))*time.Millisecond)
			}
		}()
	}
	wg.Wait()

	s.mu.Lock()
	defer s.mu.Unlock()
	require.Equal(t, workers, s.free, "all worker slots must return to the pool")
	require.Equal(t, 0, s.waiters.Len())
	require.Empty(t, s.queries)
}
