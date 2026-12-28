package cache

import (
	"sync"
	"time"
)

const (
	maxGenerationRatio  = 0.05
	minSizeToCleanRatio = 0.05
	protectedRatio      = 0.8
)

type bucket interface {
	setGenerations(probation, protected *Generation)
	Cleanup() uint64
	Released() bool

	Reset(*Generation) // tests only
}

type CleanStat struct {
	TotalSize      uint64
	GensTotal      int
	BucketsTotal   int
	GensCleaned    int
	OldestGenTime  int64
	SizeToClean    uint64
	BytesReleased  uint64
	BucketsCleaned int
}

type segment struct {
	closed  []*Generation
	current *Generation
}

func (s *segment) rotate() {
	if s.current != nil {
		s.closed = append(s.closed, s.current)
	}
	s.current = NewGeneration()
}

func (s *segment) size() uint64 {
	return s.current.size.Load() + s.closedSize()
}

func (s *segment) closedSize() uint64 {
	var size uint64
	for _, g := range s.closed {
		size += g.size.Load()
	}
	return size
}

func (s *segment) prune() int {
	live := s.closed[:0]
	for _, g := range s.closed {
		if g.size.Load() != 0 {
			live = append(live, g)
		}
	}
	removed := len(s.closed) - len(live)
	clear(s.closed[len(live):])
	s.closed = live
	return removed
}

func (s *segment) takeOldest(bytes uint64) []*Generation {
	n := 0
	for n < len(s.closed) && bytes > 0 {
		bytes -= min(bytes, s.closed[n].size.Load())
		n++
	}
	taken := s.closed[:n:n]
	s.closed = s.closed[n:]
	return taken
}

type Cleaner struct {
	sizeLimit      uint64
	protectedLimit uint64
	maxGenSize     uint64
	metrics        *CleanerMetrics

	probation segment
	protected segment

	mu      sync.Mutex
	buckets []bucket
}

func NewCleaner(sizeLimit uint64, metrics *CleanerMetrics) *Cleaner {
	c := &Cleaner{
		sizeLimit:      sizeLimit,
		protectedLimit: uint64(protectedRatio * float64(sizeLimit)),
		metrics:        metrics,
		maxGenSize:     uint64(maxGenerationRatio * float64(sizeLimit)),
	}
	c.rotate(true, true)
	return c
}

func (c *Cleaner) SizeLimit() uint64 {
	return c.sizeLimit
}

func (c *Cleaner) AddBucket(b bucket) {
	c.mu.Lock()
	b.setGenerations(c.probation.current, c.protected.current)
	c.buckets = append(c.buckets, b)
	c.mu.Unlock()

	c.metrics.BucketsInc()
}

func (c *Cleaner) getBuckets() []bucket {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.buckets
}

// Reset is used in tests only
func (c *Cleaner) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.metrics.GenerationsSub(c.generationCount())
	c.probation = segment{current: NewGeneration()}
	c.protected = segment{current: NewGeneration()}
	c.metrics.GenerationsInc()
	c.metrics.GenerationsInc()
	for _, b := range c.buckets {
		b.Reset(c.probation.current)
		b.setGenerations(c.probation.current, c.protected.current)
	}
}

func (c *Cleaner) getSize() uint64 {
	return c.probation.size() + c.protected.size()
}

func (c *Cleaner) generationCount() int {
	return len(c.probation.closed) + len(c.protected.closed) + 2
}

func (c *Cleaner) Rotate() (bool, uint64) {
	probation := c.probation.current.size.Load()
	protected := c.protected.current.size.Load()
	size := max(probation, protected)
	if c.maxGenSize == 0 || size < c.maxGenSize {
		return false, size
	}

	c.rotate(probation >= c.maxGenSize, protected >= c.maxGenSize)
	return true, size
}

func (c *Cleaner) rotate(probation, protected bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if probation {
		c.probation.rotate()
		c.metrics.GenerationsInc()
	}
	if protected {
		c.protected.rotate()
		c.metrics.GenerationsInc()
	}
	for _, b := range c.buckets {
		b.setGenerations(c.probation.current, c.protected.current)
	}
}

func (c *Cleaner) Cleanup(stat *CleanStat) bool {
	if c.sizeLimit == 0 {
		return false
	}

	protectedSize := c.protected.size()
	totalSize := protectedSize + c.probation.size()
	if protectedSize > c.protectedLimit {
		if c.protected.current.size.Load() > c.protectedLimit {
			c.rotate(false, true)
		}
		gens := c.protected.takeOldest(protectedSize - c.protectedLimit)
		c.probation.closed = append(c.probation.closed, gens...)
	}
	if totalSize <= c.sizeLimit {
		return false
	}

	minSize := uint64(float64(totalSize) * minSizeToCleanRatio)
	sizeToClean := max(minSize, totalSize-c.sizeLimit)
	gensCleaned := c.markStale(sizeToClean)
	buckets := c.getBuckets()
	stat.BucketsCleaned = 0
	stat.BytesReleased = 0

	for _, b := range buckets {
		free := b.Cleanup()
		if free == 0 {
			continue
		}
		stat.BucketsCleaned++
		stat.BytesReleased += free
	}

	stat.TotalSize = totalSize
	stat.BucketsTotal = len(buckets)
	stat.SizeToClean = sizeToClean
	stat.GensTotal = c.generationCount()
	stat.GensCleaned = gensCleaned
	stat.OldestGenTime = c.oldest()
	c.metrics.OldestSet(stat.OldestGenTime)
	return true
}

func (c *Cleaner) oldest() int64 {
	oldest := time.Now().UnixNano()
	for _, s := range []*segment{&c.probation, &c.protected} {
		if s.current.size.Load() != 0 {
			oldest = min(oldest, s.current.creationTime)
		}
		for _, g := range s.closed {
			if g.size.Load() != 0 {
				oldest = min(oldest, g.creationTime)
			}
		}
	}
	return oldest
}

func (c *Cleaner) CleanEmptyGenerations() int {
	empty := c.probation.prune() + c.protected.prune()
	c.metrics.GenerationsSub(empty)
	c.metrics.OldestSet(c.oldest())
	return empty
}

func (c *Cleaner) ReleaseBuckets() int {
	c.mu.Lock()

	var l int
	for _, b := range c.buckets {
		if !b.Released() {
			c.buckets[l] = b
			l++
		}
	}

	released := len(c.buckets) - l

	clear(c.buckets[l:])
	c.buckets = c.buckets[:l]

	c.mu.Unlock()

	c.metrics.BucketsSub(released)
	return released
}

func (c *Cleaner) markStale(sizeToClean uint64) int {
	if c.probation.current.size.Load() > 0 && c.probation.closedSize() < sizeToClean {
		c.rotate(true, false)
	}

	gens := c.probation.takeOldest(sizeToClean)
	for _, g := range gens {
		g.stale = true
	}
	c.metrics.GenerationsSub(len(gens))
	return len(gens)
}
