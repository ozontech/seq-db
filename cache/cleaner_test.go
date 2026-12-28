package cache

import (
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func loadBlock(t *testing.T, c *ConcurrentCache[int], key uint32, size uint64) {
	t.Helper()
	v, err := c.Get(key, LoaderFunc[int](func(k uint32) (int, int, error) {
		return int(k), int(size - c.entrySize), nil
	}))
	require.NoError(t, err)
	require.Equal(t, int(key), v)
}

func TestProbationAndProtected(t *testing.T) {
	cleaner := NewCleaner(2000, nil)
	c := NewConcurrentCache[int](cleaner, nil)
	loadBlock(t, c, 1, 100)
	entry := c.payload[1]
	require.Same(t, cleaner.probation.current, entry.gen)
	loadBlock(t, c, 1, 100)
	require.Same(t, cleaner.protected.current, entry.gen)
	require.Zero(t, cleaner.probation.size())
	require.Equal(t, uint64(100), cleaner.protected.size())

	old := entry.gen
	cleaner.Rotate()
	loadBlock(t, c, 1, 100)
	require.Same(t, cleaner.protected.current, entry.gen)
	require.NotSame(t, old, entry.gen)
	require.Zero(t, old.size.Load())
	require.Equal(t, 1, cleaner.CleanEmptyGenerations())
	require.Equal(t, uint64(100), cleaner.getSize())

	c.Evict(1)
	require.Zero(t, cleaner.getSize())
	loadBlock(t, c, 1, 100)
	require.Same(t, cleaner.probation.current, c.payload[1].gen)
}

func TestProbationBorrowsUnusedCapacity(t *testing.T) {
	cleaner := NewCleaner(1000, nil)
	c := NewConcurrentCache[int](cleaner, nil)
	for key := range uint32(10) {
		loadBlock(t, c, key, 100)
		cleaner.Rotate()
		require.False(t, cleaner.Cleanup(&CleanStat{}))
	}
	require.Equal(t, uint64(1000), cleaner.probation.size())
	loadBlock(t, c, 0, 100)
	for key := uint32(10); key < 19; key++ {
		loadBlock(t, c, key, 100)
		cleaner.Rotate()
		stat := &CleanStat{}
		require.True(t, cleaner.Cleanup(stat))
		require.Equal(t, uint64(100), stat.BytesReleased)
		require.Equal(t, uint64(1000), cleaner.getSize())
		require.Contains(t, c.payload, uint32(0))
		require.NotContains(t, c.payload, key-9)
	}
}

func TestProtectedDemotesWholeGeneration(t *testing.T) {
	cleaner := NewCleaner(2000, nil)
	a := NewConcurrentCache[int](cleaner, nil)
	b := NewConcurrentCache[int](cleaner, nil)
	for range 2 {
		loadBlock(t, a, 1, 100)
		loadBlock(t, b, 1, 200)
	}
	old := cleaner.protected.current
	cleaner.Rotate()
	for i := uint32(2); i <= 16; i++ {
		loadBlock(t, a, i, 100)
		loadBlock(t, a, i, 100)
		cleaner.Rotate()
	}
	require.False(t, cleaner.Cleanup(&CleanStat{}))
	require.Equal(t, uint64(1500), cleaner.protected.size())
	require.Equal(t, uint64(300), cleaner.probation.size())
	require.Same(t, old, cleaner.probation.closed[0])
	require.Same(t, old, a.payload[1].gen)
	require.Same(t, old, b.payload[1].gen)

	loadBlock(t, a, 1, 100)
	loadBlock(t, a, 17, 400)
	require.True(t, cleaner.Cleanup(&CleanStat{}))
	require.NotContains(t, b.payload, uint32(1))
	require.Same(t, cleaner.protected.current, a.payload[1].gen)
	require.Equal(t, uint64(2000), cleaner.getSize())
	a.Release()
	require.Zero(t, cleaner.getSize())
	require.Equal(t, 1, cleaner.ReleaseBuckets())
	cleaner.Reset()
	require.Empty(t, b.payload)
	require.Equal(t, 2, cleaner.generationCount())
	require.Same(t, cleaner.probation.current, b.probation)
	require.Same(t, cleaner.protected.current, b.protected)
}

func TestProtectedSurvivesScans(t *testing.T) {
	cleaner := NewCleaner(2000, nil)
	c := NewConcurrentCache[int](cleaner, nil)
	for k := range uint32(16) {
		loadBlock(t, c, k, 100)
		loadBlock(t, c, k, 100)
		cleaner.Rotate()
	}
	for k := uint32(16); k < 416; k++ {
		loadBlock(t, c, k, 100)
		cleaner.Rotate()
		cleaner.Cleanup(&CleanStat{})
	}
	require.Equal(t, cleaner.protectedLimit, cleaner.protected.size())
	require.LessOrEqual(t, cleaner.getSize(), cleaner.SizeLimit())
	for k := range uint32(16) {
		require.Contains(t, c.payload, k)
	}
}

func TestEvictDuringLoad(t *testing.T) {
	cleaner := NewCleaner(2000, nil)
	c := NewConcurrentCache[int](cleaner, nil)
	_, err := c.Get(1, LoaderFunc[int](func(k uint32) (int, int, error) {
		c.Evict(k)
		loadBlock(t, c, k, 100)
		return 0, 0, assert.AnError
	}))
	require.ErrorIs(t, err, assert.AnError)
	require.Contains(t, c.payload, uint32(1))
	require.Equal(t, uint64(100), cleaner.getSize())
}

func TestWaitDoesNotPromote(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cleaner := NewCleaner(2000, nil)
		c := NewConcurrentCache[int](cleaner, nil)
		start := make(chan struct{})
		loader := LoaderFunc[int](func(uint32) (int, int, error) {
			<-start
			return 1, int(100 - c.entrySize), nil
		})
		for range 2 {
			go func() { _, _ = c.Get(1, loader) }()
		}
		synctest.Wait()
		loadBlock(t, c, 2, 100)
		cleaner.Rotate()
		c.Evict(2)
		cleaner.CleanEmptyGenerations()
		close(start)
		synctest.Wait()
		require.Same(t, cleaner.probation.current, c.payload[1].gen)
		require.Equal(t, uint64(100), cleaner.probation.size())
		require.Zero(t, cleaner.protected.size())
	})
}

func TestConcurrentRotations(t *testing.T) {
	cleaner := NewCleaner(10000, nil)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			c := NewConcurrentCache[int](cleaner, nil)
			defer c.Release()
			for i := range 4000 {
				_, _ = c.Get(uint32(i%50), LoaderFunc[int](func(k uint32) (int, int, error) {
					return int(k), 100, nil
				}))
				if i%7 == 0 {
					c.Evict(uint32(i % 50))
				}
			}
		})
	}
	for range 500 {
		cleaner.Rotate()
		cleaner.Cleanup(&CleanStat{})
		cleaner.CleanEmptyGenerations()
	}
	wg.Wait()
	require.Zero(t, cleaner.getSize())
	require.Equal(t, 4, cleaner.ReleaseBuckets())
}
