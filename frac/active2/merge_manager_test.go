package active2

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/indexer"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/tokenizer"
)

func TestMergeManagerForceMergeAll(t *testing.T) {
	pool := NewIndexPool(frac.NewInfo("test", 0, 0))

	mkIdx := func(mid seq.MID) *memIndex {
		return buildTestIndex(t, []indexer.MetaData{
			doc(seq.ID{MID: mid, RID: 1}, 10, tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")}),
		}, 0)
	}

	pool.Add(mkIdx(100), 10, 10)
	pool.Add(mkIdx(200), 10, 10)
	pool.Add(mkIdx(300), 10, 10)

	m := newMergeManager(pool, NewWorkersLimiter(2))
	m.ForceMergeAll()
	m.Stop()

	require.Len(t, pool.ReadyToMerge(), 1)

	snap, release := pool.Snapshot()
	require.Len(t, snap.indexes, 1)
	require.Equal(t, uint32(3), snap.info.DocsTotal)
	require.Equal(t, []seq.ID{
		{MID: 300, RID: 1}, {MID: 200, RID: 1}, {MID: 100, RID: 1},
	}, snap.indexes[0].ids)
	release()

	pool.Release()
}

func TestMergeManagerAutoMerge(t *testing.T) {
	pool := NewIndexPool(frac.NewInfo("test", 0, 0))

	for i := 0; i < minMergeBatchSize; i++ {
		idx := buildTestIndex(t, []indexer.MetaData{
			doc(seq.ID{MID: seq.MID(100 * (i + 1)), RID: 1}, 10,
				tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")}),
		}, 0)
		pool.Add(idx, 10, 10)
	}

	m := newMergeManager(pool, NewWorkersLimiter(2))
	defer m.Stop()

	m.requestMerge()

	// the batch of minMergeBatchSize indexes is merged into a single one
	require.Eventually(t, func() bool {
		snap, release := pool.Snapshot()
		defer release()
		return len(snap.indexes) == 1
	}, 2*time.Second, 10*time.Millisecond)

	require.Equal(t, uint32(minMergeBatchSize), pool.Info().DocsTotal)
}

func TestMergeManagerStop(t *testing.T) {
	pool := NewIndexPool(frac.NewInfo("test", 0, 0))
	m := newMergeManager(pool, NewWorkersLimiter(1))

	m.Stop()
	// signals after Stop must not panic or wake the loop up
	m.requestMerge()
	m.requestMerge()

	pool.Release()
}

func TestPoolConcurrentAddAndForceMerge(t *testing.T) {
	pool := NewIndexPool(frac.NewInfo("test", 0, 0))
	m := newMergeManager(pool, NewWorkersLimiter(2))

	const workers = 4
	const perWorker = 8
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				n := w*perWorker + i
				idx, err := NewMemIndex(buildMetaBlock(t, []indexer.MetaData{
					doc(seq.ID{MID: seq.MID(100 * (n + 1)), RID: 1}, 10,
						tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")}),
				}), 0)
				if err != nil {
					t.Error(err)
					return
				}
				pool.Add(idx, 10, 10)
			}
		}(w)
	}

	// force merges run while adds are still in flight
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 20; i++ {
			m.ForceMergeAll()
			time.Sleep(time.Millisecond)
		}
	}()

	wg.Wait()
	<-done
	m.Stop()

	// no documents lost or duplicated despite concurrent merges
	require.Equal(t, uint32(workers*perWorker), pool.Info().DocsTotal)

	pool.Release()
}
