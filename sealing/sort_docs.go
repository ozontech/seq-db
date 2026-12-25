package sealing

import (
	"encoding/binary"
	"io"
	"iter"
	"os"
	"path/filepath"
	"time"

	"github.com/alecthomas/units"
	"go.uber.org/zap"

	"github.com/ozontech/seq-db/bytespool"
	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
	"github.com/ozontech/seq-db/util"
)

type Document struct {
	ID   seq.ID
	Body []byte
}

type IndexedDocBlock struct {
	Data      []byte       // uncompressed block payload
	Positions []seq.DocPos // positions of documents within the block
}

type DocsSource interface {
	Docs() iter.Seq2[Document, error]
}

// SortDocs sorts documents and writes them in compressed form to disk.
// Creates a temporary file that is then renamed to the final one.
func SortDocs(name string, params frac.SealParams, ds DocsSource) ([]uint64, []seq.DocPos, int, error) {
	start := time.Now()
	logger.Info("sorting docs...")

	// Create temporary file for sorted documents
	sdocsFile, err := os.Create(name + consts.SdocsTmpFileSuffix)
	if err != nil {
		return nil, nil, 0, err
	}

	bw := bytespool.AcquireWriterSize(sdocsFile, int(units.MB))
	defer bytespool.ReleaseWriter(bw)

	// Group documents into blocks
	blocks := docBlocks(ds.Docs(), params.DocBlockSize)

	// Write blocks and get new offsets and positions
	blocksOffsets, positions, onDiskSize, err := writeDocs(blocks, bw, params)
	if err != nil {
		return nil, nil, 0, err
	}

	if err := bw.Flush(); err != nil {
		return nil, nil, 0, err
	}

	// Synchronize and rename file
	if err := sdocsFile.Sync(); err != nil {
		return nil, nil, 0, err
	}
	if err := sdocsFile.Close(); err != nil {
		return nil, nil, 0, err
	}
	if err := os.Rename(sdocsFile.Name(), name+consts.SdocsFileSuffix); err != nil {
		return nil, nil, 0, err
	}
	if err := util.SyncPath(filepath.Dir(name)); err != nil {
		return nil, nil, 0, err
	}

	// Log compression statistics
	logger.Info("docs sorting stat",
		zap.Int("blocks_count", len(blocksOffsets)),
		zap.Int("docs_total", len(positions)),
		zap.Int("on_disk_size", onDiskSize),
		util.ZapDurationWithPrec("write_duration_ms", time.Since(start), "ms", 0),
	)

	return blocksOffsets, positions, onDiskSize, nil
}

// writeDocs compresses and writes document blocks, calculating new offsets
// and collecting document positions.
func writeDocs(
	blocks iter.Seq2[IndexedDocBlock, error],
	w io.Writer,
	params frac.SealParams,
) ([]uint64, []seq.DocPos, int, error) {
	offset := 0
	buf := make([]byte, 0)
	blocksOffsets := make([]uint64, 0)
	allPositions := make([]seq.DocPos, 0)

	onDiskSize := 0

	// Process each document block
	for docBlock, err := range blocks {
		if err != nil {
			return nil, nil, 0, err
		}

		allPositions = append(allPositions, docBlock.Positions...)
		blocksOffsets = append(blocksOffsets, uint64(offset))

		// Compress document block
		blockBuf := storage.CompressDocBlock(docBlock.Data, buf[:0], params.DocBlocksZstdLevel)
		onDiskSize += len(blockBuf)
		buf = blockBuf

		if _, err := w.Write(buf); err != nil {
			return nil, nil, 0, err
		}
		offset += len(buf)
	}

	return blocksOffsets, allPositions, onDiskSize, nil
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

			id, doc := doc.ID, doc.Body
			if id == prev {
				// Duplicate IDs (for nested indexes) - store document once,
				// but create positions for each LID pointing at the stored body
				pos = append(pos, pos[len(pos)-1])
				continue
			}
			prev = id

			// If block is full, yield it
			if len(buf) >= blockSize {
				if !yield(IndexedDocBlock{Data: buf, Positions: pos}, nil) {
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
		yield(IndexedDocBlock{Data: buf, Positions: pos}, nil)
	}
}
