package active2

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"strings"

	"github.com/ozontech/seq-db/indexer"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
)

const uint32Size = 4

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

// tokenKey is a unique token as a (field, value) pair.
type tokenKey struct {
	field string
	value string
}

// NewMemIndex builds an in-memory index from a metadata block.
// blockID is the global id of the block, document positions are packed with it.
func NewMemIndex(data storage.WalBlock, blockID uint32) (*memIndex, error) {
	payload, err := data.DecompressTo(make([]byte, data.RawLen()))
	if err != nil {
		return nil, err
	}

	meta, err := decodeMetadata(payload)
	if err != nil {
		return nil, err
	}

	idx := &memIndex{
		docsCount: uint32(len(meta)),
		ids:       make([]seq.ID, len(meta)),
		positions: make([]seq.DocPos, len(meta)),
	}

	positions := make([]seq.DocPos, len(meta))
	var docOffset uint64
	prev := seq.PackDocPos(blockID, docOffset)
	for i := range meta {
		if meta[i].Size > 0 {
			prev = seq.PackDocPos(blockID, docOffset)
			docOffset += uint64(meta[i].Size) + uint64(uint32Size)
		} else {
			idx.hasNested = true
		}
		positions[i] = prev
		idx.docsSize += uint64(meta[i].Size)
	}

	order := make([]int, len(meta))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int {
		return seq.Compare(meta[b].ID, meta[a].ID)
	})
	for i, origIdx := range order {
		idx.ids[i] = meta[origIdx].ID
		idx.positions[i] = positions[origIdx]
	}

	occ := make(map[tokenKey][]uint32)
	occ[tokenKey{field: seq.TokenAll}] = []uint32{} // TID 0 is reserved for the _all_ token

	for i, origIdx := range order {
		lid := uint32(i + 1)
		err := meta[origIdx].DecodeTokens(func(k, v []byte) error {
			if bytes.Equal(k, seq.AllTokenName) {
				return nil
			}
			key := tokenKey{field: string(k), value: string(v)}
			lids := occ[key]
			if len(lids) == 0 || lids[len(lids)-1] != lid {
				// the same token can occur several times in one document
				occ[key] = append(lids, lid)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}

	keys := make([]tokenKey, 0, len(occ))
	for key := range occ {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b tokenKey) int {
		if r := strings.Compare(a.field, b.field); r != 0 {
			return r
		}
		return strings.Compare(a.value, b.value)
	})

	idx.tokens = make([][]byte, len(keys))
	idx.tokenLIDs = make([][]uint32, len(keys))
	idx.fields = make([][]byte, 0, len(keys))
	idx.fieldsTokens = make(map[string]tokenRange)

	prevField := ""
	prevStart := uint32(0)
	for tid, key := range keys {
		idx.tokens[tid] = []byte(key.value)
		idx.tokenLIDs[tid] = occ[key]

		if tid == 0 || key.field != prevField {
			if tid > 0 {
				idx.fieldsTokens[prevField] = tokenRange{
					start: prevStart,
					count: uint32(tid) - prevStart,
				}
			}
			prevField = key.field
			prevStart = uint32(tid)
			idx.fields = append(idx.fields, []byte(key.field))
		}
	}
	idx.fieldsTokens[prevField] = tokenRange{
		start: prevStart,
		count: uint32(len(keys)) - prevStart,
	}

	return idx, nil
}

// decodeMetadata decodes the metadata block:
// [size: uint32][data: size bytes] repeated.
func decodeMetadata(payload []byte) ([]indexer.MetaData, error) {
	var sizes []uint32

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
		sizes = append(sizes, size)
	}

	meta := make([]indexer.MetaData, len(sizes))
	for i, size := range sizes {
		data := payload[uint32Size : size+uint32(uint32Size)]
		if err := meta[i].Unmarshal(data); err != nil {
			return nil, err
		}
		payload = payload[size+uint32(uint32Size):]
	}

	return meta, nil
}
