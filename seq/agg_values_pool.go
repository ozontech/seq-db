package seq

import (
	"bytes"
	"container/heap"
	"slices"
)

const valuesPoolSegmentSize = 1024 * 1024

type valuesPoolBuilder struct {
	segments  []Column[[]byte]
	current   *StringColumn
	sizeBytes int
	cnt       int
	compress  bool
}

func newValuesPoolBuilder(compress bool) *valuesPoolBuilder {
	return &valuesPoolBuilder{
		current:  NewStringColumn(0),
		compress: compress,
	}
}

func (b *valuesPoolBuilder) Len() int {
	return b.cnt
}

func (b *valuesPoolBuilder) Append(value []byte) {
	b.current.Append(value)
	b.sizeBytes += len(value)
	b.cnt++
	if b.compress && b.sizeBytes >= valuesPoolSegmentSize {
		b.flush()
	}
}

func (b *valuesPoolBuilder) Column() Column[[]byte] {
	if !b.compress {
		return b.current
	}
	if len(b.segments) == 0 {
		return compressValuesPoolSegment(b.current)
	}
	b.flush()
	return &segmentedColumn[[]byte]{segments: b.segments, cnt: b.cnt}
}

func (b *valuesPoolBuilder) flush() {
	if b.current.Len() == 0 {
		return
	}
	b.segments = append(b.segments, compressValuesPoolSegment(b.current))
	b.current = NewStringColumn(0)
	b.sizeBytes = 0
}

func compressValuesPoolSegment(column *StringColumn) Column[[]byte] {
	if column.Len() == 0 {
		return column
	}
	frontCoded := frontCoding{}.Compress(column)
	return zstdCodec[[]byte]{}.Compress(frontCoded)
}

func poolRemapsForSource(remaps [][]uint32, source int) []uint32 {
	if source >= len(remaps) {
		return nil
	}
	return remaps[source]
}

func hasCompressedValuesPool(q *AggregatableSamples, aggs []AggregatableSamples) bool {
	for i := range q.Values {
		if isCompressedValuesPool(q.Values[i].ValuesPool) {
			return true
		}
	}
	for i := range aggs {
		for slot := range aggs[i].Values {
			if isCompressedValuesPool(aggs[i].Values[slot].ValuesPool) {
				return true
			}
		}
	}
	return false
}

func isCompressedValuesPool(pool Column[[]byte]) bool {
	switch pool.(type) {
	case *compressedColumn[[]byte], *segmentedColumn[[]byte]:
		return true
	default:
		return false
	}
}

func appendValuesPools(q *AggregatableSamples, aggs []AggregatableSamples, slot int) (Column[[]byte], [][]uint32) {
	pool := newValuesPoolBuilder(false)
	index := make(map[string]uint32)
	if q.Values[slot].ValuesPool != nil {
		it := q.Values[slot].ValuesPool.NewIter()
		for it.Next() {
			value := it.Value()
			index[string(value)] = uint32(pool.Len())
			pool.Append(value)
		}
	}

	remaps := make([][]uint32, len(aggs)+1)
	for i := range aggs {
		remaps[i+1] = appendValuesPool(pool, index, aggs[i].Values[slot].ValuesPool)
	}
	return pool.Column(), remaps
}

func appendValuesPool(pool *valuesPoolBuilder, index map[string]uint32, src Column[[]byte]) []uint32 {
	if src == nil || src.Len() == 0 {
		return nil
	}
	oldToNew := make([]uint32, src.Len())
	it := src.NewIter()
	for oldIdx := 0; it.Next(); oldIdx++ {
		value := string(it.Value())
		newIdx, ok := index[value]
		if !ok {
			newIdx = uint32(pool.Len())
			index[value] = newIdx
			pool.Append(it.Value())
		}
		oldToNew[oldIdx] = newIdx
	}
	return oldToNew
}

// mergeSortedValuesPools merges value pools via merge heap and returns a remap id matrix which can be used to remap ids
// on provided QPRs into a new value pool. If terminal is true, then it's the last merge and value pool is not required, only remap matrix is returned.
func mergeSortedValuesPools(q *AggregatableSamples, aggs []AggregatableSamples, slot int, terminal bool) (Column[[]byte], [][]uint32) {
	remaps := make([][]uint32, len(aggs)+1)
	h := make(valuesPoolMergeHeap, 0, len(aggs)+1)
	if q.Count() > 0 && q.Values[slot].ValuesPool != nil {
		remaps[0] = make([]uint32, q.Values[slot].ValuesPool.Len())
		cursor := newValuesPoolMergeCursor(q.Values[slot].ValuesPool, remaps[0])
		if cursor != nil {
			h = append(h, cursor)
		}
	}
	for i := range aggs {
		if aggs[i].Count() == 0 || aggs[i].Values[slot].ValuesPool == nil {
			continue
		}
		remaps[i+1] = make([]uint32, aggs[i].Values[slot].ValuesPool.Len())
		cursor := newValuesPoolMergeCursor(aggs[i].Values[slot].ValuesPool, remaps[i+1])
		if cursor != nil {
			h = append(h, cursor)
		}
	}
	if len(h) == 0 {
		if terminal {
			q.Values[slot].ValuesPool = nil
			for i := range aggs {
				aggs[i].Values[slot].ValuesPool = nil
			}
		}
		return nil, remaps
	}

	var pool *valuesPoolBuilder
	nextIdx := uint32(0)
	if !terminal {
		pool = newValuesPoolBuilder(true)
	}
	heap.Init(&h)
	for h.Len() > 0 {
		cursor := heap.Pop(&h).(*valuesPoolCursor)
		value := slices.Clone(cursor.entry.value)
		var newIdx uint32
		if terminal {
			newIdx = nextIdx
			nextIdx++
		} else {
			newIdx = uint32(pool.Len())
		}
		cursor.remap[cursor.entry.id] = newIdx
		if cursor.next() {
			heap.Push(&h, cursor)
		}
		for h.Len() > 0 && bytes.Equal(h[0].entry.value, value) {
			cursor = heap.Pop(&h).(*valuesPoolCursor)
			cursor.remap[cursor.entry.id] = newIdx
			if cursor.next() {
				heap.Push(&h, cursor)
			}
		}
		if pool != nil {
			pool.Append(value)
		}
	}
	if terminal {
		q.Values[slot].ValuesPool = nil
		for i := range aggs {
			aggs[i].Values[slot].ValuesPool = nil
		}
		return nil, remaps
	}
	return pool.Column(), remaps
}

type valuesPoolEntry struct {
	value []byte
	id    uint32
}

type valuesPoolCursor struct {
	iter  Iter[valuesPoolEntry]
	entry valuesPoolEntry
	remap []uint32
}

func (c *valuesPoolCursor) next() bool {
	if !c.iter.Next() {
		return false
	}
	c.entry = c.iter.Value()
	return true
}

func newValuesPoolMergeCursor(pool Column[[]byte], remap []uint32) *valuesPoolCursor {
	if pool.Len() == 0 {
		return nil
	}
	var iter Iter[valuesPoolEntry]
	if isCompressedValuesPool(pool) {
		iter = &sequentialValuesPoolIter{iter: pool.NewIter()}
	} else {
		entries := sortedValuesPoolEntries(pool)
		iter = &sortedValuesPoolIter{entries: entries}
	}
	cursor := &valuesPoolCursor{iter: iter, remap: remap}
	if !cursor.next() {
		return nil
	}
	return cursor
}

type sequentialValuesPoolIter struct {
	iter Iter[[]byte]
	id   uint32
}

func (it *sequentialValuesPoolIter) Next() bool {
	if !it.iter.Next() {
		return false
	}
	it.id++
	return true
}

func (it *sequentialValuesPoolIter) Value() valuesPoolEntry {
	return valuesPoolEntry{value: it.iter.Value(), id: it.id - 1}
}

type sortedValuesPoolIter struct {
	entries []valuesPoolEntry
	idx     int
}

func (it *sortedValuesPoolIter) Next() bool {
	if it.idx >= len(it.entries) {
		return false
	}
	it.idx++
	return true
}

func (it *sortedValuesPoolIter) Value() valuesPoolEntry {
	return it.entries[it.idx-1]
}

func sortedValuesPoolEntries(pool Column[[]byte]) []valuesPoolEntry {
	entries := make([]valuesPoolEntry, 0, pool.Len())
	it := pool.NewIter()
	for id := uint32(0); it.Next(); id++ {
		entries = append(entries, valuesPoolEntry{value: slices.Clone(it.Value()), id: id})
	}
	slices.SortFunc(entries, func(left, right valuesPoolEntry) int {
		return bytes.Compare(left.value, right.value)
	})
	return entries
}

type valuesPoolMergeHeap []*valuesPoolCursor

func (h valuesPoolMergeHeap) Len() int { return len(h) }

func (h valuesPoolMergeHeap) Less(i, j int) bool {
	return bytes.Compare(h[i].entry.value, h[j].entry.value) < 0
}

func (h valuesPoolMergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *valuesPoolMergeHeap) Push(x any) { *h = append(*h, x.(*valuesPoolCursor)) }

func (h *valuesPoolMergeHeap) Pop() any {
	old := *h
	last := len(old) - 1
	cursor := old[last]
	*h = old[:last]
	return cursor
}

// NormalizeValuesPool sorts the value pool and remaps unique IDs to the new ordinal positions.
func NormalizeValuesPool(values *AggValues) {
	if !values.Columns.UniqueIDs {
		return
	}
	pool := values.ValuesPool
	if pool == nil || isCompressedValuesPool(pool) || pool.Len() < 2 {
		return
	}
	entries := sortedValuesPoolEntries(pool)
	normalized := newValuesPoolBuilder(false)
	oldToNew := make([]uint32, len(entries))
	for newIdx, entry := range entries {
		oldToNew[entry.id] = uint32(newIdx)
		normalized.Append(entry.value)
	}
	values.ValuesPool = normalized.Column()
	values.UniqueIDs = remapUniqueIDsBySlice(values.UniqueIDs, oldToNew)
}

func remapUniqueIDsBySlice(ids Column[[]uint32], remap []uint32) Column[[]uint32] {
	if len(remap) == 0 {
		return ids
	}
	remapped := NewArraysColumn[uint32](ids.Len())
	it := ids.NewIter()
	for it.Next() {
		row := it.Value()
		newRow := make([]uint32, len(row))
		for i, id := range row {
			newRow[i] = remap[id]
		}
		slices.Sort(newRow)
		remapped.Append(newRow)
	}
	return remapped
}

func compressValuesPool(pool Column[[]byte]) Column[[]byte] {
	if pool == nil || isCompressedValuesPool(pool) || pool.Len() == 0 {
		return pool
	}
	builder := newValuesPoolBuilder(true)
	it := pool.NewIter()
	for it.Next() {
		builder.Append(it.Value())
	}
	return builder.Column()
}
