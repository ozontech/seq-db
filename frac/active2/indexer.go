package active2

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"strings"
	"unsafe"

	"github.com/ozontech/seq-db/indexer"
	"github.com/ozontech/seq-db/metric/stopwatch"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
	"github.com/ozontech/seq-db/util"
)

const uint32Size = uint32(unsafe.Sizeof(uint32(0)))

// WorkerLimiter limits the number of concurrent indexing workers.
type WorkerLimiter interface {
	Acquire()
	Release()
}

// Indexer indexes documents with concurrency limitation
type Indexer struct {
	workerPool WorkerLimiter
	// allocBlock assigns the global id to the new document block
	// and registers its docs file offset in the fraction block table.
	allocBlock func(uint64) uint32
}

// NewIndexer creates a new indexer with specified number of workers
func NewIndexer(workerPool WorkerLimiter, allocBlock func(uint64) uint32) *Indexer {
	return &Indexer{
		workerPool: workerPool,
		allocBlock: allocBlock,
	}
}

// indexerBuffer holds throwaway data of a single index construction.
type indexerBuffer struct {
	sizes     []uint32
	fields    []string
	fieldTIDs []uint32
	tokenMap  map[tokenStr]uint32
}

// Index starts asynchronous document indexing
func (idx *Indexer) Index(block storage.WalBlock, apply func(index *memIndex, err error)) {
	idx.workerPool.Acquire()
	go func() {
		var blockID uint32
		if idx.allocBlock != nil {
			blockID = idx.allocBlock(block.DocsOffset())
		}
		apply(NewMemIndex(block, blockID))
		idx.workerPool.Release()
	}()
}

// NewMemIndex creates an in-memory index from a metadata block.
// blockID is the global id of the block, document positions are packed with it.
func NewMemIndex(data storage.WalBlock, blockID uint32) (*memIndex, error) {
	sw := stopwatch.New()

	arena := NewArena()
	defer arena.Release()

	// decompress metadata
	payload, err := decompressMeta(arena, data, sw)
	if err != nil {
		return nil, err
	}

	buf := arena.GetBuffer()

	// decode metadata
	meta, err := decodeMetadata(arena, buf, payload, sw)
	if err != nil {
		return nil, err
	}
	// initialize index
	idx := newMemIndex()
	idx.docsCount = uint32(len(meta))
	idx.ids = idx.arena.GetIDs(len(meta))
	idx.positions = idx.arena.GetDocPosSlice(len(meta))

	// extract tokens from metadata
	tids, lids, tokens, err := extractTokens(idx, arena, buf, meta, blockID)
	if err != nil {
		return nil, err
	}
	// the total tokenLIDs size, an upper bound before the in-document dedup;
	// used by the merge for the LID buffer allocation
	idx.allTokenLIDsCount = len(lids)

	// group documents by token
	tokenLIDs := groupLIDsByTID(idx, arena, tids, lids, len(tokens))

	// organize tokens and fields
	organizeTokens(idx, arena, buf, tokens, tokenLIDs)

	return idx, nil
}

// tokenStr represents a unique token as a (field, value) pair.
// used as a map key during token deduplication.
type tokenStr struct {
	field string
	value string
}

func toToken(k, v []byte) tokenStr {
	return tokenStr{
		field: util.ByteToStringUnsafe(k),
		value: util.ByteToStringUnsafe(v),
	}
}

// extractTokens extracts tokens from document metadata
func extractTokens(
	idx *memIndex,
	arena *Arena,
	buf *indexerBuffer,
	meta []indexer.MetaData,
	blockID uint32,
) ([]uint32, []uint32, []tokenStr, error) {
	var docOffset uint64
	var totalTokens uint32

	// each document is stored as [size: uint32][data: size bytes]
	positions := arena.GetDocPosSlice(len(meta))
	prev := seq.PackDocPos(blockID, docOffset)

	for i := range meta {
		docMeta := meta[i]
		if docMeta.Size > 0 {
			prev = seq.PackDocPos(blockID, docOffset)
			docOffset += uint64(docMeta.Size) + uint64(uint32Size)
		} else {
			idx.hasNested = true
		}
		positions[i] = prev
		totalTokens += docMeta.TokensCount()
	}

	// documents are ordered by ID descending, an array index + 1 is the LID
	order := arena.GetUint32s(len(meta))
	for i := range order {
		order[i] = uint32(i)
	}
	slices.SortFunc(order, func(a, b uint32) int {
		return seq.Compare(meta[b].ID, meta[a].ID)
	})

	for i, origIdx := range order {
		docMeta := meta[origIdx]
		idx.ids[i] = docMeta.ID
		idx.positions[i] = positions[origIdx]
		idx.docsSize += uint64(docMeta.Size)
	}

	lids := arena.GetUint32s(int(totalTokens))[:0] // LID of each token occurrence
	tids := arena.GetUint32s(int(totalTokens))[:0] // TID of each token occurrence

	buf.tokenMap[tokenStr{field: seq.TokenAll}] = 0 // TID 0 is reserved for the _all_ token

	// process documents in ID-sorted order
	for i, origIdx := range order {
		docMeta := meta[origIdx]

		lid := uint32(i + 1)

		err := docMeta.DecodeTokens(func(k, v []byte) error {
			if bytes.Equal(k, seq.AllTokenName) {
				return nil
			}
			token := toToken(k, v)
			tid, exists := buf.tokenMap[token]
			if !exists {
				tid = uint32(len(buf.tokenMap)) // assign new token ID
				buf.tokenMap[token] = tid
			}
			tids = append(tids, tid)
			lids = append(lids, lid)
			return nil
		})

		if err != nil {
			return nil, nil, nil, err
		}
	}

	// create reverse mapping: tokenID -> tokenKey
	tokens := arena.GetTokens(len(buf.tokenMap))
	for key, tokenID := range buf.tokenMap {
		tokens[tokenID] = key
	}

	return tids, lids, tokens, nil
}

// groupLIDsByTID groups token occurrences by TID: tokenLIDs[tid] = list of LIDs.
func groupLIDsByTID(idx *memIndex, arena *Arena, tids, lids []uint32, tokenCount int) [][]uint32 {
	counts := arena.GetUint32s(tokenCount)
	clear(counts)
	for _, tid := range tids {
		counts[tid]++
	}

	tokenLIDs := arena.GetUint32Slices(tokenCount)
	allTokenLIDs := idx.arena.GetUint32s(len(lids))

	tokenLIDs = tokenLIDs[:len(counts)]
	for tid, count := range counts {
		tokenLIDs[tid] = allTokenLIDs[:count][:0]
		allTokenLIDs = allTokenLIDs[count:]
	}

	lids = lids[:len(tids)]
	for i, tid := range tids {
		if len(tokenLIDs[tid]) > 0 {
			if lids[i] == lastLID(tokenLIDs[tid]) {
				// the same token can occur several times in one document
				continue
			}
		}
		tokenLIDs[tid] = append(tokenLIDs[tid], lids[i])
	}

	return tokenLIDs
}

func lastLID(s []uint32) uint32 {
	return s[len(s)-1]
}

// organizeTokens sorts tokens by (field, value) and rebuilds the token and
// field tables; after it a TID is the position of the token in sorted order.
func organizeTokens(idx *memIndex, arena *Arena, buf *indexerBuffer, tokens []tokenStr, tokenLIDs [][]uint32) {
	tokenSize := 0
	order := arena.GetUint32s(len(tokens))
	order = order[:len(tokens)]
	for i, t := range tokens {
		order[i] = uint32(i)
		tokenSize += len(t.value)
	}

	slices.SortFunc(order, func(a, b uint32) int {
		tokenA, tokenB := tokens[a], tokens[b]
		if r := strings.Compare(tokenA.field, tokenB.field); r != 0 {
			return r
		}
		return strings.Compare(tokenA.value, tokenB.value)
	})

	fieldSize := 0
	prevField := ""

	tokenBuffer := idx.arena.GetBytes(tokenSize)[:0]
	idx.tokenLIDs = idx.arena.GetUint32Slices(len(order))
	idx.tokens = idx.arena.GetBytesSlices(len(order))

	for tid, origIdx := range order {
		token := tokens[origIdx]

		if token.field != prevField || prevField == "" {
			fieldSize += len(token.field)
			buf.fields = append(buf.fields, token.field)
			buf.fieldTIDs = append(buf.fieldTIDs, uint32(tid))
		}
		prevField = token.field

		start := len(tokenBuffer)
		tokenBuffer = append(tokenBuffer, token.value...)

		idx.tokens[tid] = tokenBuffer[start:]
		idx.tokenLIDs[tid] = tokenLIDs[origIdx]
	}
	// sentinel: one past the last TID, simplifies field range calculation
	buf.fieldTIDs = append(buf.fieldTIDs, uint32(len(tokens)))

	fieldBuffer := idx.arena.GetBytes(fieldSize)[:0]
	idx.fields = idx.arena.GetBytesSlices(len(buf.fields))

	idx.fieldsTokens = make(map[string]tokenRange, len(buf.fields))

	for i, field := range buf.fields {
		start := len(fieldBuffer)
		fieldBuffer = append(fieldBuffer, field...)
		idx.fields[i] = fieldBuffer[start:]

		startTID := buf.fieldTIDs[i]
		endTID := buf.fieldTIDs[i+1]
		idx.fieldsTokens[util.ByteToStringUnsafe(fieldBuffer[start:])] = tokenRange{
			start: startTID,
			count: endTID - startTID,
		}
	}
}

func decompressMeta(arena *Arena, block storage.WalBlock, sw *stopwatch.Stopwatch) ([]byte, error) {
	m := sw.Start("decompress_meta")
	defer m.Stop()

	// allocate exact size needed for compressed data
	buffer := arena.GetBytes(int(block.RawLen()))
	payload, err := block.DecompressTo(buffer)
	if err != nil {
		return nil, err
	}
	return payload, nil
}

// decodeMetadata decodes the metadata block:
// [size: uint32][data: size bytes] repeated.
func decodeMetadata(arena *Arena, buf *indexerBuffer, payload []byte, sw *stopwatch.Stopwatch) ([]indexer.MetaData, error) {
	m := sw.Start("decode_meta")
	defer m.Stop()

	var offset uint64
	for offset < uint64(len(payload)) {
		if offset+uint64(uint32Size) > uint64(len(payload)) {
			return nil, fmt.Errorf("malformed metadata: truncated size header")
		}
		size := binary.LittleEndian.Uint32(payload[offset:])
		offset += uint64(uint32Size) + uint64(size)
		if offset > uint64(len(payload)) {
			return nil, fmt.Errorf("malformed metadata: entry size out of range")
		}
		buf.sizes = append(buf.sizes, size)
	}

	meta := arena.GetMetadata(len(buf.sizes))
	for i, size := range buf.sizes {
		data := payload[uint32Size : size+uint32(uint32Size)]
		if err := meta[i].Unmarshal(data); err != nil {
			return nil, err
		}
		payload = payload[size+uint32(uint32Size):]
	}

	return meta, nil
}
