package active2

import (
	"sort"
	"sync"

	"github.com/ozontech/seq-db/seq"
)

// tokenRange describes a range of tokens belonging to a specific field.
type tokenRange struct {
	start uint32 // first TID of the field
	count uint32 // number of tokens in the field
}

// memIndex is an in-memory index of one metadata block.
//
// Invariants:
//   - index in ids array + 1 = LID (local document id)
//   - index in positions array + 1 = LID also
//   - index in tokens array = TID (token id)
//   - index in fieldsTokens array = TID
type memIndex struct {
	ids          []seq.ID              // document IDs sorted in descending order
	tokens       [][]byte              // all tokens sorted ASC by (field, value)
	tokenLIDs    [][]uint32            // for each TID: sorted LIDs of documents containing the token
	fieldsTokens map[string]tokenRange // field → range of TIDs belonging to this field
	fields       [][]byte              // all fields sorted ASC
	positions    []seq.DocPos          // document position inside the docs block; index = LID-1

	docsSize          uint64 // total size of documents in bytes
	docsCount         uint32 // number of documents in the index
	hasNested         bool   // the index contains nested document metadata (zero-size entries)
	allTokenLIDsCount int    // total number of tokenLIDs (for fast calc allocation size in merging)

	wg    sync.WaitGroup // used to wait for background operations to finish before releasing resources
	arena *Arena         // shared memory arena, all index allocations come from it
}

func (idx *memIndex) IsIntersecting(from, to seq.MID) bool {
	maxMID := idx.ids[0].MID
	minMID := idx.ids[len(idx.ids)-1].MID

	if to < minMID || maxMID < from {
		return false
	}
	return true
}

// GetLIDByID returns the LID of the document, LIDs start from 1.
func (idx *memIndex) GetLIDByID(id seq.ID) (uint32, bool) {
	i, ok := sort.Find(len(idx.ids), func(i int) int {
		return seq.Compare(idx.ids[i], id)
	})
	return uint32(i + 1), ok
}

// getTokenProvider returns the tokens of one field; unknown fields yield an empty range.
func (idx *memIndex) getTokenProvider(field string) *tokenProvider {
	if r, ok := idx.fieldsTokens[field]; ok {
		return &tokenProvider{
			tokens:   idx.tokens,
			firstTID: r.start,
			lastTID:  r.start + r.count - 1,
		}
	}
	return &tokenProvider{tokens: idx.tokens, firstTID: 1, lastTID: 0}
}

// newMemIndex creates a new in-memory index and initializes resources.
func newMemIndex() *memIndex {
	return &memIndex{
		arena: NewArena(),
	}
}

// Release frees the index resources in a separate goroutine once all
// ongoing operations (protected by wg) are completed.
func (idx *memIndex) Release() {
	go func() {
		idx.wg.Wait()
		idx.arena.Release()
	}()
}
