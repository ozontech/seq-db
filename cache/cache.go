package cache

import (
	"sync"
	"time"
	"unsafe"

	"go.uber.org/atomic"
)

const (
	recreateThreshold   = 200
	excessiveSizeFactor = 10
)

type Generation struct {
	size         atomic.Uint64
	creationTime int64
	stale        bool
}

func NewGeneration() *Generation {
	return &Generation{
		creationTime: time.Now().UnixNano(),
	}
}

// check docs/cache.md first
type entry[V any] struct {
	// value is written under Cache.mu lock
	// can be read without lock if wg is nil or waited on
	value V
	// wg is written under Cache.mu lock
	// can be read without lock if was waited on
	// (after previous read under lock)
	// wg allows to wait for value to be ready
	// and indicates entry current state
	// if not nil, wait on it
	// if after waiting it's still here,
	// value wasn't initialized and entry is abandoned, retry
	// if wg is nil, everything is good, value can be used
	wg *sync.WaitGroup
	// gen is written and read only under Cache.mu lock
	gen *Generation
	// size is written under Cache.mu lock
	// can be read without lock if wg is nil or waited on
	size uint64
	// to check if entry was delete from cache between `getOrCreate` and `save`
	deleted bool
}

func (e *entry[V]) updateGeneration(ng *Generation) {
	if ng != e.gen {
		e.gen.size.Sub(e.size)
		ng.size.Add(e.size)
		e.gen = ng
	}
}

type ConcurrentCache[V any] struct {
	mu             sync.Mutex // covers all Cache operations
	maxPayloadSize int        // max len payload map had
	payload        map[uint32]*entry[V]
	probation      *Generation
	protected      *Generation
	entrySize      uint64
	metrics        *Metrics
	released       bool
	trace          *bucketTrace
}

func NewConcurrentCache[V any](cleaner *Cleaner, metrics *Metrics) *ConcurrentCache[V] {
	keySize := unsafe.Sizeof(uint32(0))
	entrySize := unsafe.Sizeof(entry[V]{}) + unsafe.Sizeof(&entry[V]{})

	res := &ConcurrentCache[V]{
		payload:   make(map[uint32]*entry[V]),
		metrics:   metrics,
		entrySize: uint64(keySize + entrySize),
	}
	if cleaner != nil {
		cleaner.AddBucket(res)
	} else {
		res.SetGeneration(NewGeneration())
	}

	return res
}

// Reset is used in tests only
func (c *ConcurrentCache[V]) Reset(generation *Generation) {
	newPayload := make(map[uint32]*entry[V])

	c.mu.Lock()
	c.payload = newPayload
	c.maxPayloadSize = 0
	c.probation = generation
	c.protected = generation
	c.mu.Unlock()
}

func (c *ConcurrentCache[V]) SetGeneration(generation *Generation) {
	c.setGenerations(generation, generation)
}

func (c *ConcurrentCache[V]) setGenerations(probation, protected *Generation) {
	c.mu.Lock()
	c.probation = probation
	c.protected = protected
	c.mu.Unlock()
}

func (c *ConcurrentCache[V]) Cleanup() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()

	// collect old data
	var (
		bytesFreed   uint64
		entriesFreed uint64
	)
	if len(c.payload) > c.maxPayloadSize {
		c.maxPayloadSize = len(c.payload)
	}
	for k, e := range c.payload {
		if e.gen == nil || !e.gen.stale {
			continue
		}
		if c.trace != nil && e.wg == nil {
			c.trace.record(k, "evict", e.size)
		}
		delete(c.payload, k)
		e.deleted = true
		bytesFreed += e.size
		entriesFreed++
	}

	c.recreatePayload()
	c.metrics.reportReleased(bytesFreed, entriesFreed)

	return bytesFreed
}

func (c *ConcurrentCache[V]) Evict(key uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()

	e, ok := c.payload[key]
	if !ok {
		// no key in cache
		return
	}

	if c.trace != nil && e.wg == nil {
		c.trace.record(key, "invalidate", e.size)
	}
	delete(c.payload, key)
	if e.gen != nil {
		e.gen.size.Sub(e.size)
		c.metrics.reportReleased(e.size, 1)
	}
	e.deleted = true
}

// Recreates the payload map. If len is too small, fraction is probably out of date and useless
func (c *ConcurrentCache[V]) recreatePayload() {
	if c.maxPayloadSize < recreateThreshold { // not large enough
		return
	}
	if len(c.payload)*excessiveSizeFactor > c.maxPayloadSize { // not small enough
		return
	}

	newPayload := make(map[uint32]*entry[V], len(c.payload)*2)
	for k, v := range c.payload {
		newPayload[k] = v
	}
	c.payload = newPayload
	c.maxPayloadSize = len(c.payload)

	c.metrics.reportMapsRecreated()
}

// getOrCreate attempts to get value from cache
// in case of failure it creates new entry, puts it into cache and returns
func (c *ConcurrentCache[V]) getOrCreate(key uint32, loader Loader[V]) (*entry[V], *sync.WaitGroup, bool) {
	if !c.mu.TryLock() {
		// we only need this for metrics
		c.metrics.reportLockWait()
		c.mu.Lock()
	}
	// first try to retrieve value from cache
	e, ok := c.payload[key]
	if c.trace != nil {
		access := traceAccess(loader)
		switch {
		case !ok:
			c.trace.recordAccess(key, "miss", 0, access)
		case e.wg != nil:
			c.trace.recordAccess(key, "wait", 0, access)
		default:
			c.trace.recordAccess(key, "hit", e.size, access)
		}
	}
	for ok {
		wg := e.wg
		if wg == nil {
			e.updateGeneration(c.protected)
		}
		c.mu.Unlock()
		if wg != nil {
			// value is being added by someone else
			// we need to wait
			c.metrics.reportWait()
			wg.Wait()
		}
		// when wg is done or nil, wg, size and value no longer change
		// there's no need for locks
		if e.wg == nil {
			// entry is valid, value is in cache
			c.metrics.reportHits(e.size)
			return e, nil, true
		}
		// someone messed it up, we need to reattempt
		// this should happen rarely and only due to fn panics
		c.metrics.reportReattempt()
		c.mu.Lock()
		e, ok = c.payload[key]
	}
	// we are to put the value into cache ourselves
	e = &entry[V]{}
	wg := &sync.WaitGroup{}
	wg.Add(1)
	e.wg = wg
	c.payload[key] = e
	c.mu.Unlock()

	return e, wg, false
}

// save is called when everything went well, and we want to save the value in cache
// refMemSize - this is the size of the memory that the entry refers to
func (c *ConcurrentCache[V]) save(key uint32, e *entry[V], wg *sync.WaitGroup, value V, refMemSize int, latency float64, loader Loader[V]) {
	size := c.entrySize + uint64(refMemSize)

	c.mu.Lock()
	if e.deleted { // we need to check it because entry can be deleted between `getOrCreate()` and `save()`
		size = 0 // fix for correct statistics
	}

	if c.trace != nil && !e.deleted {
		c.trace.recordAccess(key, "store", size, traceAccess(loader))
	}

	// assign the value regardless of whether the entry is deleted or not,
	// since there may be some cache readers waiting to receive that value right now
	e.value = value
	e.size = size
	e.gen = c.probation
	e.gen.size.Add(size)

	e.wg = nil // from now on entry is valid
	c.mu.Unlock()

	wg.Done() // inform all waiters that the value is ready

	c.metrics.reportMiss(size, latency)
}

// recover is called when something went wrong, and we need to recover from unsuccessful attempt
func (c *ConcurrentCache[V]) recover(key uint32, wg *sync.WaitGroup) {
	c.mu.Lock()
	if e := c.payload[key]; e != nil && e.wg == wg {
		delete(c.payload, key)
	}
	c.mu.Unlock()
	// let everyone learn we messed it up
	wg.Done()
}

// handlePanic should be called directly with defer keyword
func (c *ConcurrentCache[V]) handlePanic(key uint32, wg *sync.WaitGroup) {
	err := recover()
	if err == nil {
		return
	}
	// we need to remove invalid entry from cache
	c.recover(key, wg)
	c.metrics.reportPanic()
	panic(err)
}

func (c *ConcurrentCache[V]) Get(key uint32, l Loader[V]) (V, error) {
	value, _, err := c.get(key, l)
	return value, err
}

func (c *ConcurrentCache[V]) get(key uint32, l Loader[V]) (V, *entry[V], error) {
	e, wg, success := c.getOrCreate(key, l)
	if success {
		return e.value, e, nil
	}

	defer c.handlePanic(key, wg)

	t := time.Now()
	value, refMemSize, err := l.Load(key)
	latency := time.Since(t).Seconds()

	if err != nil {
		c.recover(key, wg)
		return value, nil, err
	}

	c.save(key, e, wg, value, refMemSize, latency, l)
	return value, e, nil
}

func (c *ConcurrentCache[V]) Release() {
	c.mu.Lock()
	defer c.mu.Unlock()

	entriesFreed := uint64(len(c.payload))
	var totalFreed uint64
	for _, e := range c.payload {
		totalFreed += e.size
		if e.gen != nil {
			e.gen.size.Sub(e.size)
		}
		e.deleted = true
	}

	c.metrics.reportReleased(totalFreed, entriesFreed)

	c.payload = nil
	c.released = true
}

func (c *ConcurrentCache[V]) Released() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.released
}
