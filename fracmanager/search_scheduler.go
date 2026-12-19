package fracmanager

import (
	"container/heap"
	"context"
	"sync"
	"time"
)

type searchClient struct {
	vruntime   time.Duration
	enqueueSeq uint64
	grantCh    chan struct{}
	heapIdx    int
}

type clientHeap struct {
	fair    bool
	clients []*searchClient
}

func (h *clientHeap) Len() int { return len(h.clients) }

func (h *clientHeap) Less(i, j int) bool {
	if h.fair && h.clients[i].vruntime != h.clients[j].vruntime {
		return h.clients[i].vruntime < h.clients[j].vruntime
	}
	return h.clients[i].enqueueSeq < h.clients[j].enqueueSeq
}

func (h *clientHeap) Swap(i, j int) {
	h.clients[i], h.clients[j] = h.clients[j], h.clients[i]
	h.clients[i].heapIdx = i
	h.clients[j].heapIdx = j
}

func (h *clientHeap) Push(x any) {
	c := x.(*searchClient)
	c.heapIdx = len(h.clients)
	h.clients = append(h.clients, c)
}

func (h *clientHeap) Pop() any {
	last := len(h.clients) - 1
	c := h.clients[last]
	h.clients[last] = nil
	h.clients = h.clients[:last]
	c.heapIdx = -1
	return c
}

type searchScheduler struct {
	mu         sync.Mutex
	free       int
	fair       bool
	enqueueSeq uint64
	waiters    clientHeap
	clients    map[*searchClient]struct{}
}

func newSearchScheduler(workers int, fair bool) *searchScheduler {
	return &searchScheduler{
		free:    workers,
		fair:    fair,
		waiters: clientHeap{fair: fair},
		clients: make(map[*searchClient]struct{}),
	}
}

func (s *searchScheduler) newClient() *searchClient {
	c := &searchClient{
		grantCh: make(chan struct{}, 1),
		heapIdx: -1,
	}
	s.mu.Lock()
	if s.fair {
		c.vruntime = s.minVruntimeLocked()
	}
	s.clients[c] = struct{}{}
	s.updateGaugesLocked()
	s.mu.Unlock()
	return c
}

func (s *searchScheduler) closeClient(c *searchClient) {
	s.mu.Lock()
	if c.heapIdx >= 0 {
		heap.Remove(&s.waiters, c.heapIdx)
	}
	delete(s.clients, c)
	s.updateGaugesLocked()
	s.mu.Unlock()
}

func (s *searchScheduler) minVruntimeLocked() time.Duration {
	var min time.Duration
	for c := range s.clients {
		if min == 0 || c.vruntime < min {
			min = c.vruntime
		}
	}
	return min
}

func (s *searchScheduler) acquire(ctx context.Context, c *searchClient) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	if s.waiters.Len() == 0 && s.free > 0 {
		s.free--
		s.updateGaugesLocked()
		s.mu.Unlock()
		return nil
	}
	// Waiting order must be captured when a client joins the queue, not when it
	// is created. A query acquires the pool repeatedly, and its creation order
	// would otherwise let an older query overtake every later waiter.
	c.enqueueSeq = s.enqueueSeq
	s.enqueueSeq++
	heap.Push(&s.waiters, c)
	s.updateGaugesLocked()
	s.mu.Unlock()

	select {
	case <-c.grantCh:
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		if c.heapIdx >= 0 {
			heap.Remove(&s.waiters, c.heapIdx)
			s.updateGaugesLocked()
			s.mu.Unlock()
			return ctx.Err()
		}
		select {
		case <-c.grantCh:
			s.handoffLocked()
		default:
		}
		s.updateGaugesLocked()
		s.mu.Unlock()
		return ctx.Err()
	}
}

func (s *searchScheduler) release(c *searchClient, spent time.Duration) {
	s.mu.Lock()
	c.vruntime += spent
	if c.heapIdx >= 0 {
		heap.Fix(&s.waiters, c.heapIdx)
	}
	s.handoffLocked()
	s.mu.Unlock()
}

func (s *searchScheduler) handoffLocked() {
	if s.waiters.Len() == 0 {
		s.free++
		s.updateGaugesLocked()
		return
	}
	w := heap.Pop(&s.waiters).(*searchClient)
	w.grantCh <- struct{}{}
	s.updateGaugesLocked()
}

func (s *searchScheduler) updateGaugesLocked() {
	schedulerClients.Set(float64(len(s.clients)))
	schedulerWaitingClients.Set(float64(s.waiters.Len()))
}
