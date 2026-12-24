package active2

import (
	"sync"

	"github.com/ozontech/seq-db/frac"
)

// indexSnapshot is a consistent snapshot of the pool state for readers.
type indexSnapshot struct {
	info    *frac.Info
	indexes []*memIndex
}

// memIndexPool manages the lifecycle of in-memory indexes and provides
// consistent snapshots for readers.
type memIndexPool struct {
	mu   sync.RWMutex
	info *frac.Info // aggregated information for all indexes

	indexes []*memIndex
}

func NewIndexPool(info *frac.Info) *memIndexPool {
	return &memIndexPool{
		info: info,
	}
}

// Snapshot returns a snapshot of the pool state and a release function.
func (p *memIndexPool) Snapshot() (*indexSnapshot, func()) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	info := *p.info

	indexes := make([]*memIndex, len(p.indexes))
	copy(indexes, p.indexes)

	return &indexSnapshot{
		info:    &info,
		indexes: indexes,
	}, func() {}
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

// Add publishes a new memIndex and updates aggregated statistics.
func (p *memIndexPool) Add(idx *memIndex, docsLen, metaLen uint64) {
	maxMID := idx.ids[0].MID
	minMID := idx.ids[len(idx.ids)-1].MID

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

	p.indexes = append(p.indexes, idx)
}

// Release drops all contained indexes.
func (p *memIndexPool) Release() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.indexes = nil
}
