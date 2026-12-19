package fracmanager

import (
	"context"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func waitForWaiters(t *testing.T, s *searchScheduler, want int) {
	t.Helper()
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.waiters.Len() == want
	}, 5*time.Second, time.Millisecond)
}

func receiveClient(t *testing.T, ch chan *searchClient) *searchClient {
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
	s := newSearchScheduler(1, true)
	heavy := s.newClient()
	light := s.newClient()
	defer s.closeClient(heavy)
	defer s.closeClient(light)

	ctx := context.Background()
	require.NoError(t, s.acquire(ctx, heavy))

	acquired := make(chan *searchClient, 2)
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

	granted := receiveClient(t, acquired)
	require.Same(t, light, granted, "grant must bypass the client ahead in vruntime")

	s.release(light, time.Millisecond)

	granted = receiveClient(t, acquired)
	require.Same(t, heavy, granted)

	s.release(heavy, time.Millisecond)

	s.mu.Lock()
	defer s.mu.Unlock()
	require.Equal(t, 1, s.free)
	require.Equal(t, 0, s.waiters.Len())
}

func TestSearchScheduler_FifoGrantOrderWithoutFairness(t *testing.T) {
	s := newSearchScheduler(1, false)
	holder := s.newClient()
	earlier := s.newClient()
	later := s.newClient()
	defer s.closeClient(holder)
	defer s.closeClient(earlier)
	defer s.closeClient(later)

	ctx := context.Background()
	require.NoError(t, s.acquire(ctx, holder))

	acquired := make(chan *searchClient, 2)
	go func() {
		_ = s.acquire(ctx, later)
		acquired <- later
	}()
	waitForWaiters(t, s, 1)

	go func() {
		_ = s.acquire(ctx, earlier)
		acquired <- earlier
	}()
	waitForWaiters(t, s, 2)

	s.release(holder, 100*time.Millisecond)

	granted := receiveClient(t, acquired)
	require.Same(t, later, granted, "grants must follow wait order when fairness is disabled")

	s.release(later, time.Millisecond)

	granted = receiveClient(t, acquired)
	require.Same(t, earlier, granted)

	s.release(earlier, time.Millisecond)

	s.mu.Lock()
	defer s.mu.Unlock()
	require.Equal(t, 1, s.free)
	require.Equal(t, 0, s.waiters.Len())
}

func TestSearchScheduler_CancelledContextDoesNotTakeFreeSlot(t *testing.T) {
	s := newSearchScheduler(1, true)
	client := s.newClient()
	defer s.closeClient(client)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.ErrorIs(t, s.acquire(ctx, client), context.Canceled)

	s.mu.Lock()
	defer s.mu.Unlock()
	require.Equal(t, 1, s.free)
	require.Equal(t, 0, s.waiters.Len())
}

func TestSearchScheduler_FairTieBreakerUsesWaitOrder(t *testing.T) {
	s := newSearchScheduler(1, true)
	holder := s.newClient()
	earlier := s.newClient()
	later := s.newClient()
	defer s.closeClient(holder)
	defer s.closeClient(earlier)
	defer s.closeClient(later)

	require.NoError(t, s.acquire(context.Background(), holder))

	acquired := make(chan *searchClient, 2)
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

	granted := receiveClient(t, acquired)
	require.Same(t, later, granted, "equal vruntimes must use wait order")

	s.release(later, time.Millisecond)

	granted = receiveClient(t, acquired)
	require.Same(t, earlier, granted)

	s.release(earlier, time.Millisecond)

	s.mu.Lock()
	defer s.mu.Unlock()
	require.Equal(t, 1, s.free)
	require.Equal(t, 0, s.waiters.Len())
}

func TestSearchScheduler_NewClientClampedToMinVruntime(t *testing.T) {
	s := newSearchScheduler(2, true)
	a := s.newClient()
	defer s.closeClient(a)

	require.NoError(t, s.acquire(context.Background(), a))
	s.release(a, 50*time.Millisecond)

	b := s.newClient()
	defer s.closeClient(b)
	require.Equal(t, 50*time.Millisecond, b.vruntime)

	c := s.newClient()
	defer s.closeClient(c)
	require.Equal(t, 50*time.Millisecond, c.vruntime)
}

func TestSearchScheduler_CancelWhileWaiting(t *testing.T) {
	s := newSearchScheduler(1, true)
	holder := s.newClient()
	defer s.closeClient(holder)

	ctx, cancel := context.WithCancel(context.Background())
	waiter := s.newClient()
	defer s.closeClient(waiter)

	require.NoError(t, s.acquire(context.Background(), holder))

	done := make(chan error, 1)
	go func() { done <- s.acquire(ctx, waiter) }()

	waitForWaiters(t, s, 1)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)

	s.release(holder, time.Millisecond)

	fresh := s.newClient()
	defer s.closeClient(fresh)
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

	s := newSearchScheduler(workers, true)

	var wg sync.WaitGroup
	for i := 0; i < clientsNum; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := s.newClient()
			defer s.closeClient(c)
			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(rand.Intn(30))*time.Millisecond)
			defer cancel()
			for j := 0; j < iterations; j++ {
				if err := s.acquire(ctx, c); err != nil {
					return
				}
				time.Sleep(time.Duration(rand.Intn(100)) * time.Microsecond)
				s.release(c, time.Duration(rand.Intn(10))*time.Millisecond)
			}
		}()
	}
	wg.Wait()

	s.mu.Lock()
	defer s.mu.Unlock()
	require.Equal(t, workers, s.free, "all worker slots must return to the pool")
	require.Equal(t, 0, s.waiters.Len())
	require.Empty(t, s.clients)
}
