package fracmanager

import (
	"container/heap"
	"context"
	"sync"
	"time"
)

type searchScheduler interface {
	newQuery() *searchQuery
	closeQuery(*searchQuery)
	acquire(context.Context, *searchQuery) error
	release(*searchQuery, time.Duration)
}

type searchQuery struct {
	vruntime   time.Duration
	enqueueSeq uint64
	grantCh    chan struct{}
	heapIdx    int
}

func newSearchScheduler(workers int, fair bool) searchScheduler {
	return newFairSearchScheduler(workers)
	//if fair {
	//	return newFairSearchScheduler(workers)
	//}
	//return newLegacySearchScheduler(workers)
}

type fairSearchScheduler struct {
	mu         sync.Mutex
	free       int
	enqueueSeq uint64
	waiters    fairQueryHeap
	queries    map[*searchQuery]struct{}
}

func newFairSearchScheduler(workers int) *fairSearchScheduler {
	return &fairSearchScheduler{
		free:    workers,
		queries: make(map[*searchQuery]struct{}),
	}
}

func (s *fairSearchScheduler) newQuery() *searchQuery {
	q := &searchQuery{
		grantCh: make(chan struct{}, 1),
		heapIdx: -1,
	}

	s.mu.Lock()
	q.vruntime = s.minVruntimeLocked()
	s.queries[q] = struct{}{}
	s.updateGaugesLocked()
	s.mu.Unlock()

	return q
}

func (s *fairSearchScheduler) closeQuery(q *searchQuery) {
	s.mu.Lock()
	if q.heapIdx >= 0 {
		heap.Remove(&s.waiters, q.heapIdx)
	}
	delete(s.queries, q)
	s.updateGaugesLocked()
	s.mu.Unlock()
}

func (s *fairSearchScheduler) minVruntimeLocked() time.Duration {
	var min time.Duration
	for q := range s.queries {
		if min == 0 || q.vruntime < min {
			min = q.vruntime
		}
	}
	return min
}

func (s *fairSearchScheduler) acquire(ctx context.Context, q *searchQuery) error {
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

	// Waiting order must be captured when a query joins the queue, not when it
	// is created. A search acquires the pool repeatedly, and its creation order
	// would otherwise let an older search overtake every later waiter.
	q.enqueueSeq = s.enqueueSeq
	s.enqueueSeq++
	heap.Push(&s.waiters, q)
	s.updateGaugesLocked()
	s.mu.Unlock()

	select {
	case <-q.grantCh:
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		if q.heapIdx >= 0 {
			heap.Remove(&s.waiters, q.heapIdx)
			s.updateGaugesLocked()
			s.mu.Unlock()
			return ctx.Err()
		}
		select {
		case <-q.grantCh:
			s.handoffLocked()
		default:
		}
		s.updateGaugesLocked()
		s.mu.Unlock()
		return ctx.Err()
	}
}

func (s *fairSearchScheduler) release(q *searchQuery, spent time.Duration) {
	s.mu.Lock()
	q.vruntime += spent
	if q.heapIdx >= 0 {
		heap.Fix(&s.waiters, q.heapIdx)
	}
	s.handoffLocked()
	s.mu.Unlock()
}

func (s *fairSearchScheduler) handoffLocked() {
	if s.waiters.Len() == 0 {
		s.free++
		s.updateGaugesLocked()
		return
	}
	q := heap.Pop(&s.waiters).(*searchQuery)
	q.grantCh <- struct{}{}
	s.updateGaugesLocked()
}

func (s *fairSearchScheduler) updateGaugesLocked() {
	schedulerClients.Set(float64(len(s.queries)))
	schedulerWaitingClients.Set(float64(s.waiters.Len()))
}

type fairQueryHeap struct {
	queries []*searchQuery
}

func (h *fairQueryHeap) Len() int { return len(h.queries) }

func (h *fairQueryHeap) Less(i, j int) bool {
	if h.queries[i].vruntime != h.queries[j].vruntime {
		return h.queries[i].vruntime < h.queries[j].vruntime
	}
	return h.queries[i].enqueueSeq < h.queries[j].enqueueSeq
}

func (h *fairQueryHeap) Swap(i, j int) {
	h.queries[i], h.queries[j] = h.queries[j], h.queries[i]
	h.queries[i].heapIdx = i
	h.queries[j].heapIdx = j
}

func (h *fairQueryHeap) Push(x any) {
	q := x.(*searchQuery)
	q.heapIdx = len(h.queries)
	h.queries = append(h.queries, q)
}

func (h *fairQueryHeap) Pop() any {
	last := len(h.queries) - 1
	q := h.queries[last]
	h.queries[last] = nil
	h.queries = h.queries[:last]
	q.heapIdx = -1
	return q
}

type legacySearchScheduler struct {
	sem chan struct{}
}

func newLegacySearchScheduler(workers int) *legacySearchScheduler {
	return &legacySearchScheduler{
		sem: make(chan struct{}, workers),
	}
}

func (s *legacySearchScheduler) newQuery() *searchQuery {
	return &searchQuery{}
}

func (s *legacySearchScheduler) closeQuery(*searchQuery) {}

func (s *legacySearchScheduler) acquire(ctx context.Context, _ *searchQuery) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case s.sem <- struct{}{}:
	}

	if err := ctx.Err(); err != nil {
		<-s.sem
		return err
	}
	return nil
}

func (s *legacySearchScheduler) release(*searchQuery, time.Duration) {
	<-s.sem
}
