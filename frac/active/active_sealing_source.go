package active

import (
	"bytes"
	"context"
	"errors"
	"iter"
	"slices"
	"strings"
	"time"

	"github.com/bits-and-blooms/bitset"

	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/sealing"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
)

var _ frac.Source = (*ActiveSealingSource)(nil)
var _ sealing.DocsSource = (*docsIterator)(nil)

type ActiveSealingSource struct {
	info    *frac.Info // fraction Info
	created time.Time  // Creation time of the source

	blocksOffsets []uint64 // Document block offsets

	order        []uint32          // LIDs in the order documents are written to the sorted docs file
	duplicates   map[uint32]uint32 // nested doc LID → parent LID (they share the same ID)
	sortedLIDs   []uint32          // Sorted LIDs (Local ID)
	oldToNewLIDs []uint32          // Mapping from old LIDs to new ones (after sorting)

	mids *UInt64s // MIDs
	rids *UInt64s // RIDs

	fields    []string   // Sorted field names
	fieldTIDs [][]uint32 // Each field contains sorted TIDs based on token value

	tokens [][]byte     // Tokens (values) by TID
	lids   []*TokenLIDs // LID lists for each token

	docPosMap    map[seq.ID]seq.DocPos // Original document positions
	docPosSorted []seq.DocPos          // Document positions after sorting
	docsReader   storage.DocsReader    // Document storage reader
}

func NewActiveSealingSource(active *Active) *ActiveSealingSource {
	info := *active.info // copy

	sortedLIDs := active.GetAllDocuments()
	fields, fieldTIDs := sortFields(active.TokenList)

	src := ActiveSealingSource{
		info:    &info,
		created: time.Now(),

		sortedLIDs:   sortedLIDs,
		oldToNewLIDs: makeInverser(sortedLIDs), // Create LID mapping

		mids: active.MIDs,
		rids: active.RIDs,

		fields:    fields,
		fieldTIDs: fieldTIDs,
		tokens:    active.TokenList.tidToVal,
		lids:      active.TokenList.tidToLIDs,

		docPosMap:     active.DocsPositions.idToPos,
		blocksOffsets: active.DocBlocks.vals,
		docsReader: storage.NewDocsReader(
			active.readLimiter, active.docsFile, nil, active.DocBlocks.vals,
		),
	}

	src.prepareInfo()
	src.prepareLids()

	return &src
}

// SortDocs re-sorts documents and compacts them into a new docs file:
// by (field, ts) when sortField is set, by ts otherwise.
// Must be called at most once before sealing.
func (src *ActiveSealingSource) SortDocs(
	params frac.SealParams,
	memoryLimiter *frac.MemoryLimiter,
	sortField string,
) error {
	if src.order != nil {
		return errors.New("documents are already sorted")
	}

	if sortField != "" {
		src.order = src.fieldOrder(sortField)
	} else {
		src.order = src.tsOrder()
	}

	it := &docsIterator{src: src, order: src.order, memoryLimiter: memoryLimiter}
	blocksOffsets, positions, onDiskSize, err := sealing.SortDocs(src.info.Path, params, it)
	if err != nil {
		return err
	}

	src.remapPositions(positions)
	src.blocksOffsets = blocksOffsets
	src.info.DocsOnDisk = uint64(onDiskSize)
	src.info.Sorting = &frac.SortingInfo{Enabled: true, Field: sortField}
	return nil
}

func sortFields(tl *TokenList) ([]string, [][]uint32) {
	fields := make([]string, 0, len(tl.FieldTIDs))

	for field := range tl.FieldTIDs {
		// NOTE(dkharms): Detach the field name from the shared token buffer so the
		// buffer can be released once the active fraction is dropped.
		//
		// For more information take a look at [tokenLIDsWorker].
		fields = append(fields, strings.Clone(field))
	}

	slices.Sort(fields)
	fieldTIDs := make([][]uint32, len(tl.FieldTIDs))
	for i, field := range fields {
		// Make a copy because this memory is shared
		// with concurrent readers (user search queries).
		cp := slices.Clone(tl.FieldTIDs[field])

		slices.SortFunc(cp, func(i, j uint32) int {
			return bytes.Compare(tl.tidToVal[i], tl.tidToVal[j])
		})

		fieldTIDs[i] = cp
	}

	return fields, fieldTIDs
}

func (src *ActiveSealingSource) IDs() iter.Seq2[frac.DocLocation, error] {
	return func(yield func(frac.DocLocation, error) bool) {
		mids := src.mids.vals
		rids := src.rids.vals

		// System ID and DocPos are not stored in `src.sortedLIDs`.
		// However we do have to yield them to preserve 1-based indexing for ids.
		dloc := frac.DocLocation{First: seq.SystemID, Second: seq.SystemDocPos}
		if !yield(dloc, nil) {
			return
		}

		for i, lid := range src.sortedLIDs {
			dloc := frac.DocLocation{
				First: seq.ID{
					MID: seq.MID(mids[lid]),
					RID: seq.RID(rids[lid]),
				},
			}

			// Documents were not sorted previously.
			if len(src.docPosSorted) == 0 {
				dloc.Second = src.docPosMap[dloc.First]
				if !yield(dloc, nil) {
					return
				}
				continue
			}

			// `i` in range [0; len(src.sortedLIDs))
			// but lids indexes are 1-based.
			dloc.Second = src.docPosSorted[i+1]
			if !yield(dloc, nil) {
				return
			}
		}
	}
}

func (src *ActiveSealingSource) BlockOffsets() []uint64 {
	return src.blocksOffsets
}

func (src *ActiveSealingSource) prepareInfo() {
	src.info.MetaOnDisk = 0
	src.info.SealingTime = uint64(src.created.UnixMilli())
	mids := src.mids.vals
	if len(mids) > 1 {
		// skip system MID
		mids = mids[1:]
	}
	src.info.BuildDistribution(mids)
}

func (src *ActiveSealingSource) prepareLids() {
	for _, tl := range src.lids[1:] {
		tl.GetLIDs(src.mids, src.rids)
	}
}

func (src *ActiveSealingSource) Info() *frac.Info {
	return src.info
}

func (src *ActiveSealingSource) TokenTriplets() iter.Seq2[string, iter.Seq2[frac.TokenLIDs, error]] {
	return func(yield func(string, iter.Seq2[frac.TokenLIDs, error]) bool) {
		for idx, field := range src.fields {
			if !yield(field, src.postingsForField(field, idx)) {
				return
			}
		}
	}
}

func (src *ActiveSealingSource) postingsForField(field string, idx int) iter.Seq2[frac.TokenLIDs, error] {
	var lidsbuf []uint32
	return func(yield func(frac.TokenLIDs, error) bool) {
		for _, tid := range src.fieldTIDs[idx] {
			token := src.tokens[tid]

			lids := src.lids[tid].SortedLIDsUnsafe()
			lidsbuf = slices.Grow(lidsbuf[:0], len(lids))

			for _, lid := range lids {
				lidsbuf = append(lidsbuf, src.oldToNewLIDs[lid])
			}

			tpost := frac.TokenLIDs{First: token, Second: lidsbuf}
			if !yield(tpost, nil) {
				return
			}
		}
	}
}

func makeInverser(sortedLIDs []uint32) []uint32 {
	inverser := make([]uint32, len(sortedLIDs)+1)
	for i, lid := range sortedLIDs {
		inverser[lid] = uint32(i + 1) // +1 because 0 position is reserved and unused
	}
	return inverser
}

// docsIterator yields raw documents in the source's sorted order; it feeds the sorting stage.
type docsIterator struct {
	src           *ActiveSealingSource
	order         []uint32
	memoryLimiter *frac.MemoryLimiter
}

// Docs loads all document blocks into memory under the memory limiter
// and yields documents in the iterator's order.
func (it *docsIterator) Docs() iter.Seq2[sealing.Document, error] {
	return func(yield func(sealing.Document, error) bool) {
		release, err := it.memoryLimiter.Acquire(context.Background(), it.src.info.DocsRaw)
		if err != nil {
			yield(sealing.Document{}, err)
			return
		}
		defer release()

		blocks := make([][]byte, len(it.src.blocksOffsets))
		for i := range blocks {
			block, _, err := it.src.docsReader.Load(uint32(i))
			if err != nil {
				yield(sealing.Document{}, err)
				return
			}
			blocks[i] = block
		}

		if !yield(sealing.Document{ID: seq.SystemID}, nil) {
			return
		}
		for _, lid := range it.order[1:] {
			id := it.src.documentID(it.src.sortedLIDs[lid-1])
			blockIndex, offset := it.src.docPosMap[id].Unpack()
			if !yield(sealing.Document{ID: id, Body: storage.ExtractDoc(blocks[blockIndex], offset)}, nil) {
				return
			}
		}
	}
}

func (src *ActiveSealingSource) tsOrder() []uint32 {
	order := make([]uint32, len(src.sortedLIDs)+1)
	for i := range order {
		order[i] = uint32(i)
	}
	return order
}

func (src *ActiveSealingSource) fieldOrder(field string) []uint32 {
	var tids []uint32
	if index, ok := slices.BinarySearch(src.fields, field); ok {
		tids = src.fieldTIDs[index]
	}

	lidCount := len(src.sortedLIDs) + 1
	added := bitset.New(uint(lidCount))
	added.Set(0)
	duplicates := map[uint32]uint32{}

	var previous seq.ID
	var lastLIDForDuplicate uint32

	for i, lid := range src.sortedLIDs {
		newLID := uint32(i + 1)
		id := src.documentID(lid)

		if i > 0 && id == previous {
			duplicates[newLID] = lastLIDForDuplicate
			added.Set(uint(newLID))
		} else {
			lastLIDForDuplicate = newLID
		}

		previous = id
	}

	newOrder := make([]uint32, 1, lidCount-len(duplicates))
	for _, tid := range tids {
		for _, oldLID := range src.lids[tid].SortedLIDsUnsafe() {
			lid := src.oldToNewLIDs[oldLID]

			if duplOrigLID, ok := duplicates[lid]; ok {
				lid = duplOrigLID
			}

			if added.Test(uint(lid)) {
				continue
			}

			added.Set(uint(lid))
			newOrder = append(newOrder, lid)
		}
	}

	for lid := 1; lid < lidCount; lid++ {
		if added.Test(uint(lid)) {
			continue
		}
		newOrder = append(newOrder, uint32(lid))
	}

	src.duplicates = duplicates
	return newOrder
}

func (src *ActiveSealingSource) documentID(lid uint32) seq.ID {
	return seq.ID{MID: seq.MID(src.mids.vals[lid]), RID: seq.RID(src.rids.vals[lid])}
}

func (src *ActiveSealingSource) remapPositions(physical []seq.DocPos) {
	positions := make([]seq.DocPos, len(src.sortedLIDs)+1)
	for i, lid := range src.order[1:] {
		positions[lid] = physical[i+1]
	}
	// nested docs are not in the order: they inherit the parent's position
	for duplicate, origLID := range src.duplicates {
		positions[duplicate] = positions[origLID]
	}
	src.docPosSorted = positions
}
