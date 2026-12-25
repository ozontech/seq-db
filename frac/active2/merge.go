package active2

import (
	"bytes"
	"cmp"
	"slices"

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

	dst.ids = make([]seq.ID, 0, dst.docsCount)
	dst.positions = make([]seq.DocPos, 0, dst.docsCount)

	lidsMap, _ := mergeIDs(dst, indexes)

	mergeTokens(dst, indexes, lidsMap)

	return dst
}

// mergeIDs merges documents from all indexes into ordered stream.
// returns mapping oldLID → newLID for each index and the number of duplicate
// documents dropped.
func mergeIDs(
	dst *memIndex,
	indexes []*memIndex,
) ([][]uint32, int) {

	lidsMap := make([][]uint32, len(indexes))
	docStreams := make([]OrderedStream[DocRef], len(indexes))

	for i, idx := range indexes {
		docStreams[i] = &DocStream{i: i, idx: idx}

		// LIDs start from 1, so add dummy element
		lidsMap[i] = make([]uint32, 1, idx.docsCount+1)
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
	indexes []*memIndex,
	lidsMap [][]uint32,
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
	starts := make([]uint32, 0, len(refs))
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
	dst.fields = make([][]byte, 0, len(fields))
	dst.tokens = make([][]byte, 0, len(starts))
	dst.tokenLIDs = make([][]uint32, 0, len(starts))

	allTokens := byteSlice(make([]byte, 0, uniqTokensSize))
	allFields := byteSlice(make([]byte, 0, uniqFieldsSize))

	// backing storage of all token LID lists; upper bound before the in-document dedup
	backing := make([]uint32, 0, dst.allTokenLIDsCount)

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
				// naive merge: collect the mapped LIDs of every dup and sort
				var lids []uint32
				for _, dup := range refs[from:to] {
					m := dup.lidsMap()
					for _, old := range dup.LIDs() {
						if lid := m[old]; lid != 0 {
							lids = append(lids, lid)
						}
					}
				}
				slices.Sort(lids)
				backing = append(backing, lids...)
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
