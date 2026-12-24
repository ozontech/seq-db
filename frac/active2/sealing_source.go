package active2

import (
	"context"
	"errors"
	"iter"
	"time"

	"github.com/bits-and-blooms/bitset"

	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/sealing"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
)

var _ frac.Source = (*SealingSource)(nil)
var _ sealing.DocsSource = (*docsIterator)(nil)

// SealingSource provides data from a single memIndex in the format required by the sealing stage.
type SealingSource struct {
	info          *frac.Info
	index         *memIndex
	docsReader    storage.DocsReader // reads the docs file, set by the source provider
	positions     []seq.DocPos       // positions of documents in the docs file, updated after sorting
	blocksOffsets []uint64           // offsets of document blocks in the docs file, updated after sorting
	order         []uint32           // LIDs in the order documents are written to the sorted docs file
	duplicates    map[uint32]uint32  // nested doc LID → parent LID (they share the same ID)
}

// NewSealingSource prepares a sealing source from the given index.
// blocksOffsets is the fraction block table the index positions refer to.
// The source is ready for sealing as is; call SortDocs to re-sort
// and compact documents into a new docs file before sealing.
func NewSealingSource(info *frac.Info, index *memIndex, blocksOffsets []uint64) *SealingSource {
	src := &SealingSource{
		info:          info,
		index:         index,
		positions:     index.positions,
		blocksOffsets: blocksOffsets,
	}

	src.info.MetaOnDisk = 0
	src.info.SealingTime = uint64(time.Now().UnixMilli())
	mids := make([]uint64, 0, len(index.ids))
	for _, id := range index.ids {
		mids = append(mids, uint64(id.MID))
	}
	src.info.BuildDistribution(mids)

	return src
}

// SortDocs re-sorts documents and compacts them into a new docs file:
// by (field, ts) when sortField is set, by ts otherwise.
// Must be called at most once before sealing.
func (src *SealingSource) SortDocs(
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

// Info returns fraction metadata.
func (src *SealingSource) Info() *frac.Info {
	return src.info
}

// IDs yields document IDs and their positions in descending order.
// The first entry is the reserved system document.
func (src *SealingSource) IDs() iter.Seq2[frac.DocLocation, error] {
	return func(yield func(frac.DocLocation, error) bool) {
		// System ID and DocPos are not stored in the index.
		// However we do have to yield them to preserve 1-based indexing for ids.
		dloc := frac.DocLocation{First: seq.SystemID, Second: seq.SystemDocPos}
		if !yield(dloc, nil) {
			return
		}

		for i, id := range src.index.ids {
			dloc := frac.DocLocation{First: id, Second: src.positions[i]}
			if !yield(dloc, nil) {
				return
			}
		}
	}
}

// BlockOffsets returns document block offsets in the docs file.
func (src *SealingSource) BlockOffsets() []uint64 {
	return src.blocksOffsets
}

// TokenTriplets yields fields in lexicographic order; for each field,
// tokens in lexicographic order paired with the local document ID list.
func (src *SealingSource) TokenTriplets() iter.Seq2[string, iter.Seq2[frac.TokenLIDs, error]] {
	return func(yield func(string, iter.Seq2[frac.TokenLIDs, error]) bool) {
		for fid, field := range src.index.fields {
			// detach the field name from the arena-backed token buffer:
			// the table of the sealed fraction keeps it after release
			f := string(field)
			if !yield(f, src.postingsForField(f, uint32(fid))) {
				return
			}
		}
	}
}

func (src *SealingSource) postingsForField(field string, fid uint32) iter.Seq2[frac.TokenLIDs, error] {
	r := src.index.fieldsTokens[field]
	all := make([]uint32, src.index.docsCount)
	for i := range all {
		all[i] = uint32(i) + 1
	}

	return func(yield func(frac.TokenLIDs, error) bool) {
		for tid := r.start; tid < r.start+r.count; tid++ {
			lids := src.index.tokenLIDs[tid]
			// the reserved _all_ token has no LIDs of its own, it matches every document
			if len(lids) == 0 {
				lids = all
			}
			post := frac.TokenLIDs{First: src.index.tokens[tid], Second: lids}
			if !yield(post, nil) {
				return
			}
		}
	}
}

// tsOrder returns document LIDs in their index order (ts DESC),
// preceded by the system document.
func (src *SealingSource) tsOrder() []uint32 {
	order := make([]uint32, int(src.index.docsCount)+1)
	for i := range order {
		order[i] = uint32(i)
	}
	return order
}

// fieldOrder returns document LIDs ordered by (field value ASC, ts DESC):
// documents having the field, grouped by token value, then the rest in ts order.
func (src *SealingSource) fieldOrder(field string) []uint32 {
	src.duplicates = src.nestedDuplicates()

	lidCount := int(src.index.docsCount) + 1
	added := bitset.New(uint(lidCount))
	added.Set(0) // the system document is always first

	order := make([]uint32, 1, lidCount)
	if r, ok := src.index.fieldsTokens[field]; ok {
		for tid := r.start; tid < r.start+r.count; tid++ {
			for _, lid := range src.index.tokenLIDs[tid] {
				if orig, ok := src.duplicates[lid]; ok {
					lid = orig // the nested doc is represented by its parent
				}
				if added.Test(uint(lid)) {
					continue // multi-value field: the document is already placed
				}
				added.Set(uint(lid))
				order = append(order, lid)
			}
		}
	}
	for lid := uint32(1); lid < uint32(lidCount); lid++ {
		if !added.Test(uint(lid)) {
			order = append(order, lid)
		}
	}
	return order
}

// nestedDuplicates maps the LIDs of nested documents to the LID of the first
// document with the same ID (nested docs share the parent's ID and body).
func (src *SealingSource) nestedDuplicates() map[uint32]uint32 {
	var duplicates map[uint32]uint32
	var previous seq.ID
	var lastLID uint32
	for i, id := range src.index.ids {
		lid := uint32(i + 1)
		if i > 0 && id == previous {
			if duplicates == nil {
				duplicates = make(map[uint32]uint32)
			}
			duplicates[lid] = lastLID
		} else {
			lastLID = lid
		}
		previous = id
	}
	return duplicates
}

// docsIterator yields raw documents in the source's sorted order; it feeds the sorting stage.
type docsIterator struct {
	src           *SealingSource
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

		// blocks are indexed by their global id, positions refer to it
		blocks := make([][]byte, len(it.src.blocksOffsets))
		for gid := range blocks {
			block, _, err := it.src.docsReader.Load(uint32(gid))
			if err != nil {
				yield(sealing.Document{}, err)
				return
			}
			blocks[gid] = block
		}

		if !yield(sealing.Document{ID: seq.SystemID}, nil) {
			return
		}
		for _, lid := range it.order[1:] {
			blockIndex, offset := it.src.positions[lid-1].Unpack()
			doc := storage.ExtractDoc(blocks[blockIndex], offset)
			if !yield(sealing.Document{ID: it.src.index.ids[lid-1], Body: doc}, nil) {
				return
			}
		}
	}
}

// remapPositions converts positions from the physical order of the sorted
// docs file (the first entry is the system document) to the per-LID layout.
func (src *SealingSource) remapPositions(physical []seq.DocPos) {
	positions := make([]seq.DocPos, src.index.docsCount)
	for i, lid := range src.order[1:] {
		positions[lid-1] = physical[i+1]
	}
	// nested docs are not in the order: they inherit the parent's position
	for duplicate, origLID := range src.duplicates {
		positions[duplicate-1] = positions[origLID-1]
	}
	src.positions = positions
}
