package active2

import (
	"bytes"
	"cmp"

	"go.uber.org/zap"

	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/util"
)

// mergeIndexes merges several in-memory indexes into one.
func mergeIndexes(indexes []*memIndex) *memIndex {
	dst := newMemIndex()

	for _, idx := range indexes {
		dst.docsSize += idx.docsSize
		dst.docsCount += idx.docsCount
		dst.allTokenLIDsCount += idx.allTokenLIDsCount
		dst.hasNested = dst.hasNested || idx.hasNested
	}

	arena := NewArena()
	defer arena.Release()

	// preallocate final structures; document positions keep the global
	// block ids of their sources, they stay valid across the merge
	dst.ids = dst.arena.GetIDs(int(dst.docsCount))[:0]
	dst.positions = dst.arena.GetDocPosSlice(int(dst.docsCount))[:0]

	lidsMap, doubles := mergeIDs(dst, arena, indexes)

	mergeTokens(dst, arena, indexes, lidsMap, doubles)

	return dst
}

// mergeIDs merges documents from all indexes into ordered stream.
// returns mapping oldLID → newLID for each index and the number of duplicate
// documents dropped.
func mergeIDs(
	dst *memIndex,
	arena *Arena,
	indexes []*memIndex,
) ([][]uint32, int) {

	lidsMap := arena.GetUint32Slices(len(indexes))
	docStreams := make([]OrderedStream[DocRef], len(indexes))

	for i, idx := range indexes {
		docStreams[i] = &DocStream{i: i, idx: idx}

		// LIDs start from 1, so add dummy element
		lidsMap[i] = arena.GetUint32s(int(idx.docsCount) + 1)[:1]
	}

	mergedDocStream := MergeSortedStreams(
		docStreams,
		func(a, b DocRef) int {
			r := seq.Compare(b.id, a.id)
			if r == 0 {
				r = cmp.Compare(a.i, b.i)
			}
			return r
		},
	)

	var (
		doubles int
		prevRef DocRef
	)
	for docRef, has := mergedDocStream.Next(); has; docRef, has = mergedDocStream.Next() {
		if docRef.id == prevRef.id && docRef.i != prevRef.i {
			doubles++
			// map old LID → 0 (will be filtered later)
			lidsMap[docRef.i] = append(lidsMap[docRef.i], 0)
			continue
		}
		prevRef = docRef

		dst.ids = append(dst.ids, docRef.id)
		dst.positions = append(dst.positions, docRef.pos)

		newLID := uint32(len(dst.ids))
		lidsMap[docRef.i] = append(lidsMap[docRef.i], newLID)
	}

	if doubles > 0 {
		dst.docsCount -= uint32(doubles)
		logger.Warn("doubles in index", zap.Int("count", doubles))
	}

	return lidsMap, doubles
}

// mergeTokens merges tokens from all indexes using new LIDs.
func mergeTokens(
	dst *memIndex,
	arena *Arena,
	indexes []*memIndex,
	lidsMap [][]uint32,
	doubles int,
) {
	totalTokens := 0
	tokenStreams := make([]OrderedStream[TokenRef], len(indexes))

	for i, idx := range indexes {
		totalTokens += len(idx.tokens)
		tokenStreams[i] = NewTokenStream(idx, lidsMap[i])
	}

	cmpToken := func(a, b TokenRef) int {
		r := bytes.Compare(a.Field(), b.Field())
		if r == 0 {
			return bytes.Compare(a.Value(), b.Value())
		}
		return r
	}

	// refs come out sorted by (field, value)
	refs := make([]TokenRef, 0, totalTokens)

	fieldCount := 0
	var prevField []byte

	mergedTokensStream := MergeSortedStreams(tokenStreams, cmpToken)
	for tokenRef, has := mergedTokensStream.Next(); has; tokenRef, has = mergedTokensStream.Next() {
		if !tokenRef.isAlive() {
			continue
		}
		if field := tokenRef.Field(); fieldCount == 0 || !bytes.Equal(prevField, field) {
			prevField = field
			fieldCount++
		}
		refs = append(refs, tokenRef)
	}

	// starts of the unique-token groups in refs, uniqTokensCount = len(starts)
	type fieldGroups struct {
		name       []byte
		firstGroup int32
		lastGroup  int32
	}
	fields := make([]fieldGroups, 0, fieldCount)
	starts := arena.GetUint32s(len(refs))[:0]
	uniqTokensSize := 0
	uniqFieldsSize := 0

	for i, ref := range refs {
		if i > 0 && cmpToken(refs[i-1], ref) == 0 {
			continue
		}
		starts = append(starts, uint32(i))
		g := int32(len(starts) - 1)
		uniqTokensSize += len(ref.Value())

		name := ref.Field()
		if len(fields) == 0 || !bytes.Equal(fields[len(fields)-1].name, name) {
			fields = append(fields, fieldGroups{name: name, firstGroup: g, lastGroup: g})
			uniqFieldsSize += len(name)
		} else {
			fields[len(fields)-1].lastGroup = g
		}
	}

	dst.fieldsTokens = make(map[string]tokenRange, len(fields))
	dst.fields = dst.arena.GetBytesSlices(len(fields))[:0]
	dst.tokens = dst.arena.GetBytesSlices(len(starts))[:0]
	dst.tokenLIDs = dst.arena.GetUint32Slices(len(starts))[:0]

	allTokens := byteSlice(dst.arena.GetBytes(uniqTokensSize)[:0])
	allFields := byteSlice(dst.arena.GetBytes(uniqFieldsSize)[:0])

	// backing storage of all token LID lists; upper bound before the in-document dedup
	backing := dst.arena.GetUint32s(dst.allTokenLIDsCount)[:0]
	var heap []lidHeapEntry
	var cursors []int32
	// shared 1..N LID list, filled on the first full-coverage token;
	// without duplicates the sum of the dups' LIDs is exact, so
	// sum == docsCount means the token covers every document
	var allLIDs []uint32

	for _, fg := range fields {
		field := allFields.Put(fg.name)
		dst.fields = append(dst.fields, field)
		fieldStr := util.ByteToStringUnsafe(field)
		fieldRange := tokenRange{start: uint32(len(dst.tokens))}

		for g := int(fg.firstGroup); g <= int(fg.lastGroup); g++ {
			from, to := int(starts[g]), len(refs)
			if g+1 < len(starts) {
				to = int(starts[g+1])
			}

			dst.tokens = append(dst.tokens, allTokens.Put(refs[from].Value()))

			// each dup yields its LIDs already mapped and sorted,
			// the k-way heap merge combines them into one sorted list
			start := len(backing)
			if to-from == 1 {
				lids := refs[from].LIDs()
				m := refs[from].lidsMap()
				for _, old := range lids {
					if lid := m[old]; lid != 0 {
						backing = append(backing, lid)
					}
				}
			} else {
				dups := refs[from:to]
				if doubles == 0 {
					total := 0
					for _, dup := range dups {
						total += len(dup.LIDs())
					}
					if total == int(dst.docsCount) {
						if allLIDs == nil {
							allLIDs = dst.arena.GetUint32s(int(dst.docsCount))
							for i := range allLIDs {
								allLIDs[i] = uint32(i) + 1
							}
						}
						dst.tokenLIDs = append(dst.tokenLIDs, allLIDs)
						continue
					}
				}
				heap = heap[:0]
				cursors = cursors[:0]
				for i, dup := range dups {
					cursors = append(cursors, 0)
					heap = append(heap, lidHeapEntry{lid: nextMappedLID(dup, cursors, i), src: int32(i)})
				}
				for i := len(heap)/2 - 1; i >= 0; i-- {
					siftLIDHeap(heap, i)
				}
				for heap[0].lid != ^uint32(0) {
					e := heap[0]
					backing = append(backing, e.lid)
					heap[0].lid = nextMappedLID(dups[e.src], cursors, int(e.src))
					siftLIDHeap(heap, 0)
				}
			}
			dst.tokenLIDs = append(dst.tokenLIDs, backing[start:len(backing):len(backing)])
		}

		fieldRange.count = uint32(len(dst.tokens)) - fieldRange.start
		dst.fieldsTokens[fieldStr] = fieldRange
	}

}

// byteSlice accumulates token and field bytes and hands out views into itself.
type byteSlice []byte

func (s *byteSlice) Put(v []byte) []byte {
	start := len(*s)
	*s = append(*s, v...)
	return (*s)[start:]
}

// lidHeapEntry is a node of the k-way LID merge heap;
// ^uint32(0) marks an exhausted run.
type lidHeapEntry struct {
	lid uint32
	src int32
}

// nextMappedLID returns the next new LID of the dup, advancing its cursor.
func nextMappedLID(dup TokenRef, cursors []int32, i int) uint32 {
	lids := dup.LIDs()
	m := dup.lidsMap()
	for pos := cursors[i]; pos < int32(len(lids)); pos++ {
		if lid := m[lids[pos]]; lid != 0 {
			cursors[i] = pos + 1
			return lid
		}
	}
	return ^uint32(0)
}

func siftLIDHeap(h []lidHeapEntry, i int) {
	n := len(h)
	for {
		l := 2*i + 1
		if l >= n {
			return
		}
		if l+1 < n && h[l+1].lid < h[l].lid {
			l++
		}
		if h[i].lid <= h[l].lid {
			return
		}
		h[i], h[l] = h[l], h[i]
		i = l
	}
}
