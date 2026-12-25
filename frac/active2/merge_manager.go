package active2

import (
	"context"
	"sync"

	"go.uber.org/zap"
	"golang.org/x/sync/semaphore"

	"github.com/ozontech/seq-db/logger"
)

// Tuning parameters for the index merge strategy.
const (
	maxGenerationBuckets = 32   // cap of the generation of a merged index
	minMergeBatchSize    = 16   // smallest batch a background merge may take
	forceMergeThreshold  = 4096 // merge everything at once above this many indexes
)

// WorkerLimiter limits the number of concurrent workers.
type WorkerLimiter interface {
	Acquire()
	Release()
}

// workersLimiter adapts semaphore.Weighted to the WorkerLimiter interface.
type workersLimiter struct {
	sem *semaphore.Weighted
}

func NewWorkersLimiter(n int) WorkerLimiter {
	return &workersLimiter{sem: semaphore.NewWeighted(int64(n))}
}

func (l *workersLimiter) Acquire() {
	_ = l.sem.Acquire(context.Background(), 1)
}

func (l *workersLimiter) Release() {
	l.sem.Release(1)
}

// mergeManager merges in-memory indexes in the background.
type mergeManager struct {
	mu sync.Mutex
	wg sync.WaitGroup

	stopped   bool
	indexPool *memIndexPool

	mergeWorkers WorkerLimiter
	mergeSignal  chan struct{} // coalesced signal to re-evaluate merging
	done         chan struct{} // closed by Stop to exit the merge loop
}

func newMergeManager(indexes *memIndexPool, workerPool WorkerLimiter) *mergeManager {
	m := mergeManager{
		indexPool:    indexes,
		mergeWorkers: workerPool,
		mergeSignal:  make(chan struct{}, 1),
		done:         make(chan struct{}),
	}

	go m.mergeLoop()

	return &m
}

// Stop waits for ongoing merges and stops the manager.
func (m *mergeManager) Stop() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.stopped = true

	m.wg.Wait()
	close(m.done)
}

// ForceMergeAll merges all available indexes into one.
func (m *mergeManager) ForceMergeAll() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.wg.Wait()

	if batch := m.indexPool.ReadyToMerge(); len(batch) > 1 {
		logger.Debug("force merge all indexes", zap.Int("batch", len(batch)))
		m.indexPool.takeForMerge(batch)
		merged := mergeIndexes(unwrapIndexes(batch))
		m.indexPool.replace(batch, merged)
	}
}

func unwrapIndexes(items []indexEntry) []*memIndex {
	result := make([]*memIndex, 0, len(items))
	for _, item := range items {
		result = append(result, item.index)
	}
	return result
}

// mergeLoop schedules merge jobs as signals arrive.
func (m *mergeManager) mergeLoop() {
	for {
		select {
		case <-m.mergeSignal:
		case <-m.done:
			return
		}

		m.mergeWorkers.Acquire()

		m.mu.Lock()

		if m.stopped {
			m.mu.Unlock()
			m.mergeWorkers.Release()
			continue
		}

		batch := selectMergeBatch(m.indexPool.ReadyToMerge(), minMergeBatchSize)
		if len(batch) == 0 {
			m.mu.Unlock()
			m.mergeWorkers.Release()
			continue
		}

		m.indexPool.takeForMerge(batch)
		m.wg.Add(1) // must be incremented while holding the lock
		m.mu.Unlock()

		logger.Debug("merge indexes", zap.Int("generation", batch[0].gen), zap.Int("size", len(batch)))

		go func(batch []indexEntry) {
			defer m.wg.Done()
			defer m.mergeWorkers.Release()

			merged := mergeIndexes(unwrapIndexes(batch))
			m.indexPool.replace(batch, merged)
			m.requestMerge()
		}(batch)
	}
}

// requestMerge asks the merge loop to re-evaluate merging;
// pending signals are coalesced into one.
func (m *mergeManager) requestMerge() {
	select {
	case m.mergeSignal <- struct{}{}:
	default:
	}
}

func selectMergeBatch(items []indexEntry, minBatchSize int) []indexEntry {
	if len(items) < minBatchSize {
		return nil
	}

	if len(items) > forceMergeThreshold {
		return items
	}

	batch := largestGenerationGroup(items)
	if len(batch) < minBatchSize {
		return nil
	}
	return batch
}

// largestGenerationGroup returns the biggest batch of indexes of the same generation.
func largestGenerationGroup(items []indexEntry) []indexEntry {
	maxGen := 0
	batches := make([][]indexEntry, maxGenerationBuckets+1)
	for _, item := range items {
		gen := min(maxGenerationBuckets, item.gen)
		batches[gen] = append(batches[gen], item)
		if len(batches[gen]) > len(batches[maxGen]) || len(batches[gen]) == len(batches[maxGen]) && gen > maxGen {
			maxGen = gen
		}
	}
	return batches[maxGen]
}
