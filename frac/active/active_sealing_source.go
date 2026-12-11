package active

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/alecthomas/units"
	"github.com/bits-and-blooms/bitset"
	"go.uber.org/zap"

	"github.com/ozontech/seq-db/bytespool"
	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
	"github.com/ozontech/seq-db/util"
)

type (
	Document        = util.Pair[seq.ID, []byte]
	IndexedDocBlock = util.Pair[[]byte, []seq.DocPos]
)

type ActiveSealingSource struct {
	params frac.SealParams // Sealing parameters

	info    *frac.Info // fraction Info
	created time.Time  // Creation time of the source

	blocksOffsets []uint64 // Document block offsets

	sortedLIDs   []uint32 // Sorted LIDs (Local ID)
	oldToNewLIDs []uint32 // Mapping from old LIDs to new ones (after sorting)

	mids *UInt64s // MIDs
	rids *UInt64s // RIDs

	fields    []string   // Sorted field names
	fieldTIDs [][]uint32 // Each field contains sorted TIDs based on token value

	tokens [][]byte     // Tokens (values) by TID
	lids   []*TokenLIDs // LID lists for each token

	docPosMap    map[seq.ID]seq.DocPos // Original document positions
	docPosSorted []seq.DocPos          // Document positions after sorting
	docsReader   storage.DocsReader    // Document storage reader

	memoryLimiter *frac.MemoryLimiter
}

func NewActiveSealingSource(active *Active, params frac.SealParams, memoryLimiter *frac.MemoryLimiter) (*ActiveSealingSource, error) {
	info := *active.info // copy

	sortedLIDs := active.GetAllDocuments()
	fields, fieldTIDs := sortFields(active.TokenList)

	src := ActiveSealingSource{
		params:        params,
		memoryLimiter: memoryLimiter,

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
			active.readLimiter, active.docsFile, active.sortCache, active.DocBlocks.vals,
		),
	}

	src.prepareInfo()
	src.prepareLids()

	// Sort documents if not skipped in configuration
	if active.Config.EnableSortDocs {
		var err error
		if active.Config.SortDocsField != "" {
			err = src.sortDocsByField(active.Config.SortDocsField)
		} else {
			err = src.SortDocs()
		}
		if err != nil {
			return nil, err
		}
		src.info.Sorting = &frac.SortingInfo{Enabled: true, Field: active.Config.SortDocsField}
	}

	return &src, nil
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

// Docs returns an iterator for documents with their IDs.
// Handles duplicate IDs (for nested indexes).
func (src *ActiveSealingSource) Docs() iter.Seq2[Document, error] {
	return func(yield func(Document, error) bool) {
		var (
			curdoc []byte
			prev   seq.ID = seq.SystemID
		)

		for dloc, err := range src.IDs() {
			if err != nil {
				yield(Document{}, err)
				return
			}

			id, pos := dloc.First, dloc.Second

			if id != prev {
				xcurdoc, xerr := src.doc(pos)
				if xerr != nil {
					yield(Document{}, xerr)
					return
				}
				curdoc = xcurdoc
			}

			prev = id
			doc := Document{First: id, Second: curdoc}

			if !yield(doc, nil) {
				return
			}
		}
	}
}

// doc reads a document from storage by its position.
func (src *ActiveSealingSource) doc(pos seq.DocPos) ([]byte, error) {
	blockIndex, docOffset := pos.Unpack()

	var doc []byte
	err := src.docsReader.ReadDocsFunc(
		blockIndex, []uint64{docOffset},
		func(b []byte) error {
			doc = b
			return nil
		},
	)
	if err != nil {
		return nil, err
	}

	return doc, nil
}

// SortDocs sorts documents and writes them in compressed form to disk.
// Creates a temporary file that is then renamed to the final one.
func (src *ActiveSealingSource) SortDocs() error {
	return src.saveDocs(src.Docs())
}

func (src *ActiveSealingSource) sortDocsByField(field string) error {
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

	if err := src.saveDocs(src.docsInOrder(newOrder)); err != nil {
		return err
	}

	positions := make([]seq.DocPos, lidCount)
	for i, lid := range newOrder {
		positions[lid] = src.docPosSorted[i]
	}
	for duplicate, duplOrigLID := range duplicates {
		positions[duplicate] = positions[duplOrigLID]
	}
	src.docPosSorted = positions

	return nil
}

func (src *ActiveSealingSource) documentID(lid uint32) seq.ID {
	return seq.ID{MID: seq.MID(src.mids.vals[lid]), RID: seq.RID(src.rids.vals[lid])}
}

func (src *ActiveSealingSource) docsInOrder(order []uint32) iter.Seq2[Document, error] {
	return func(yield func(Document, error) bool) {
		release, err := src.memoryLimiter.Acquire(context.Background(), src.info.DocsRaw)
		if err != nil {
			yield(Document{}, err)
			return
		}
		defer release()

		blocks := make([][]byte, len(src.blocksOffsets))
		for i := range blocks {
			block, _, err := src.docsReader.Load(uint32(i))
			if err != nil {
				yield(Document{}, err)
				return
			}
			blocks[i] = block
		}

		if !yield(Document{First: seq.SystemID}, nil) {
			return
		}
		for _, lid := range order[1:] {
			id := src.documentID(src.sortedLIDs[lid-1])
			blockIndex, offset := src.docPosMap[id].Unpack()
			if !yield(Document{First: id, Second: storage.ExtractDoc(blocks[blockIndex], offset)}, nil) {
				return
			}
		}
	}
}

func (src *ActiveSealingSource) saveDocs(docs iter.Seq2[Document, error]) error {
	start := time.Now()
	logger.Info("sorting docs...")

	// Create temporary file for sorted documents
	sdocsFile, err := os.Create(src.info.Path + consts.SdocsTmpFileSuffix)
	if err != nil {
		return err
	}

	bw := bytespool.AcquireWriterSize(sdocsFile, int(units.MiB))
	defer bytespool.ReleaseWriter(bw)

	// Group documents into blocks
	blocks := docBlocks(docs, src.params.DocBlockSize)

	// Write blocks and get new offsets and positions
	blocksOffsets, positions, err := src.writeDocs(blocks, bw)
	if err != nil {
		return err
	}

	if err := bw.Flush(); err != nil {
		return err
	}

	src.docPosSorted = positions
	src.blocksOffsets = blocksOffsets

	// Get file statistics
	stat, err := sdocsFile.Stat()
	if err != nil {
		return err
	}
	src.info.DocsOnDisk = uint64(stat.Size())

	// Synchronize and rename file
	if err := sdocsFile.Sync(); err != nil {
		return err
	}

	if err := sdocsFile.Close(); err != nil {
		return err
	}

	if err := os.Rename(sdocsFile.Name(), src.info.Path+consts.SdocsFileSuffix); err != nil {
		return err
	}

	if err := util.SyncPath(filepath.Dir(src.info.Path)); err != nil {
		return err
	}

	// Log compression statistics
	ratio := float64(src.info.DocsRaw) / float64(src.info.DocsOnDisk)
	logger.Info("docs sorting stat",
		util.ZapUint64AsSizeStr("raw", src.info.DocsRaw),
		util.ZapUint64AsSizeStr("compressed", src.info.DocsOnDisk),
		util.ZapFloat64WithPrec("ratio", ratio, 2),
		zap.Int("blocks_count", len(blocksOffsets)),
		zap.Int("docs_total", len(positions)),
		util.ZapDurationWithPrec("write_duration_ms", time.Since(start), "ms", 0),
	)

	return nil
}

// writeDocs compresses and writes document blocks, calculating new offsets
// and collecting document positions.
func (src *ActiveSealingSource) writeDocs(blocks iter.Seq2[IndexedDocBlock, error], w io.Writer) ([]uint64, []seq.DocPos, error) {
	offset := 0
	buf := make([]byte, 0)
	blocksOffsets := make([]uint64, 0)
	allPositions := make([]seq.DocPos, 0, len(src.mids.vals))

	// Process each document block
	for docBlock, err := range blocks {
		if err != nil {
			return nil, nil, err
		}

		allPositions = append(allPositions, docBlock.Second...)
		blocksOffsets = append(blocksOffsets, uint64(offset))

		// Compress document block
		buf = storage.CompressDocBlock(docBlock.First, buf[:0], src.params.DocBlocksZstdLevel)
		if _, err := w.Write(buf); err != nil {
			return nil, nil, err
		}

		offset += len(buf)
	}

	return blocksOffsets, allPositions, nil
}

// docBlocks groups documents into fixed-size blocks.
// Returns an iterator for blocks and corresponding document positions.
func docBlocks(docs iter.Seq2[Document, error], blockSize int) iter.Seq2[IndexedDocBlock, error] {
	return func(yield func(IndexedDocBlock, error) bool) {
		const defaultBlockSize = 128 * units.KiB

		if blockSize <= 0 {
			blockSize = int(defaultBlockSize)
			logger.Warn("document block size not specified", zap.Int("default_size", blockSize))
		}

		var (
			prev  seq.ID
			index uint32 // Current block index
		)

		pos := make([]seq.DocPos, 0)
		buf := make([]byte, 0, blockSize)

		// Iterate through documents
		for doc, err := range docs {
			if err != nil {
				yield(IndexedDocBlock{}, err)
				return
			}

			id, doc := doc.First, doc.Second
			if id == prev {
				// Duplicate IDs (for nested indexes) - store document once,
				// but create positions for each LID
				pos = append(pos, seq.PackDocPos(index, uint64(len(buf))))
				continue
			}

			prev = id

			// If block is full, yield it
			if len(buf) >= blockSize {
				docBlock := IndexedDocBlock{First: buf, Second: pos}
				if !yield(docBlock, nil) {
					return
				}

				index++
				buf = buf[:0]
				pos = pos[:0]
			}

			// Add document position
			pos = append(pos, seq.PackDocPos(index, uint64(len(buf))))

			// Write document size and the document itself
			buf = binary.LittleEndian.AppendUint32(buf, uint32(len(doc)))
			buf = append(buf, doc...)
		}

		docBlock := IndexedDocBlock{First: buf, Second: pos}
		yield(docBlock, nil)
	}
}
