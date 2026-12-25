package active2

import (
	"cmp"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/ozontech/seq-db/frac"
)

// indexEntry is a memIndex inside the pool with its merge bookkeeping.
type indexEntry struct {
	id    uint64    // unique runtime ID of the index
	index *memIndex // pointer to the actual index
	gen   int       // generation, used for merge management
}

// indexSnapshot is a consistent snapshot of the pool state for readers.
type indexSnapshot struct {
	info          *frac.Info
	indexes       []*memIndex
	blocksOffsets []uint64
}

// memIndexPool manages the lifecycle of in-memory indexes and provides
// consistent snapshots for readers.
type memIndexPool struct {
	mu   sync.RWMutex
	info *frac.Info // aggregated information for all indexes

	ready   map[uint64]indexEntry // indexes ready to be merged
	merging map[uint64]indexEntry // indexes currently being merged

	// readable is a flat list of indexes available for reading.
	// It contains both ready and merging indexes.
	readable []*memIndex

	// blocksOffsets is the fraction-level block table: block id → docs file
	// offset. Blocks get their ids once at creation and keep them across
	// merges, so docs cache entries and document positions stay valid.
	blocksOffsets []uint64

	nextID atomic.Uint64
}

func NewIndexPool(info *frac.Info) *memIndexPool {
	return &memIndexPool{
		info:    info,
		ready:   make(map[uint64]indexEntry),
		merging: make(map[uint64]indexEntry),
	}
}

// Snapshot returns a snapshot of the pool state and a release function.
// While the snapshot is alive, indexes are protected from being released via wg.
func (p *memIndexPool) Snapshot() (*indexSnapshot, func()) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	info := *p.info

	iss := indexSnapshot{
		info:          &info,
		indexes:       make([]*memIndex, len(p.readable)),
		blocksOffsets: p.blocksOffsets,
	}

	for i, idx := range p.readable {
		iss.indexes[i] = idx
		idx.wg.Add(1)
	}

	return &iss, func() {
		for _, idx := range iss.indexes {
			idx.wg.Done()
		}
	}
}

// Info returns a copy of the aggregated pool information.
func (p *memIndexPool) Info() *frac.Info {
	p.mu.RLock()
	defer p.mu.RUnlock()

	info := *p.info
	return &info
}

func (p *memIndexPool) SetEpoch(epoch uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.info.Epoch = epoch
}

// AllocBlock registers the docs file offset of a new block
// and returns its global id.
func (p *memIndexPool) AllocBlock(offset uint64) uint32 {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.blocksOffsets = append(p.blocksOffsets, offset)
	return uint32(len(p.blocksOffsets) - 1)
}

// Add publishes a new memIndex and updates aggregated statistics.
func (p *memIndexPool) Add(idx *memIndex, docsLen, metaLen uint64) {
	maxMID := idx.ids[0].MID
	minMID := idx.ids[len(idx.ids)-1].MID

	entry := p.newEntry(idx, 0)

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.info.From > minMID {
		p.info.From = minMID
	}
	if p.info.To < maxMID {
		p.info.To = maxMID
	}

	p.info.DocsRaw += idx.docsSize
	p.info.DocsTotal += idx.docsCount
	if idx.hasNested {
		p.info.HasNested = true
	}

	p.info.DocsOnDisk += docsLen
	p.info.MetaOnDisk += metaLen

	p.ready[entry.id] = entry
	p.readable = append(p.readable, idx)
}

// ReadyToMerge returns the indexes available for merge without modifying the pool state.
func (p *memIndexPool) ReadyToMerge() []indexEntry {
	p.mu.RLock()
	defer p.mu.RUnlock()

	entries := make([]indexEntry, 0, len(p.ready))
	for _, entry := range p.ready {
		entries = append(entries, entry)
	}
	// insertion order keeps the merged index layout reproducible
	slices.SortFunc(entries, func(a, b indexEntry) int {
		return cmp.Compare(a.id, b.id)
	})
	return entries
}

// takeForMerge moves indexes from the "ready" state to the "merging" state.
func (p *memIndexPool) takeForMerge(entries []indexEntry) {
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, entry := range entries {
		delete(p.ready, entry.id)
		p.merging[entry.id] = entry
	}
}

// replace swaps several old indexes for a single merged index.
func (p *memIndexPool) replace(old []indexEntry, merged *memIndex) {
	newEntry := p.newEntry(merged, avgGeneration(old)+1)

	defer func() {
		for _, entry := range old {
			entry.index.Release()
		}
	}()

	p.mu.Lock()
	defer p.mu.Unlock()

	var docsCountToRemove uint32
	for _, entry := range old {
		docsCountToRemove += entry.index.docsCount
		delete(p.merging, entry.id)
	}
	p.ready[newEntry.id] = newEntry

	// deduplication can remove more documents than the merge adds
	if docsCountToRemove > p.info.DocsTotal {
		panic("inconsistent state of index pool")
	}
	p.info.DocsTotal -= docsCountToRemove
	p.info.DocsTotal += newEntry.index.docsCount

	p.rebuildReadable()
}

func avgGeneration(entries []indexEntry) int {
	gen := 0
	for _, entry := range entries {
		gen += entry.gen
	}
	return gen / len(entries)
}

// rebuildReadable rebuilds the list of indexes available for reading (ready + merging).
func (p *memIndexPool) rebuildReadable() {
	p.readable = p.readable[:0]
	p.readable = slices.Grow(p.readable, len(p.ready)+len(p.merging))

	for _, entry := range p.ready {
		p.readable = append(p.readable, entry.index)
	}
	for _, entry := range p.merging {
		p.readable = append(p.readable, entry.index)
	}
}

// Release fully releases the pool and all contained indexes.
func (p *memIndexPool) Release() {
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, idx := range p.readable {
		idx.Release()
	}

	p.readable = nil
	p.ready = nil
	p.merging = nil
	p.blocksOffsets = nil
}

func (p *memIndexPool) newEntry(index *memIndex, gen int) indexEntry {
	return indexEntry{
		id:    p.nextID.Add(1),
		gen:   gen,
		index: index,
	}
}
