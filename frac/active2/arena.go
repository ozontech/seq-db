package active2

import (
	"github.com/ozontech/seq-db/indexer"
	"github.com/ozontech/seq-db/resources"
	"github.com/ozontech/seq-db/seq"
)

const poolBuckets = 24

var (
	tokenKeyPool        = resources.NewSizedPool[tokenStr](poolBuckets)
	indexerMetaDataPool = resources.NewSizedPool[indexer.MetaData](poolBuckets)
	docPosSlicesPool    = resources.NewSizedPool[[]seq.DocPos](poolBuckets)
	bufPool             = resources.TypedPool[*indexerBuffer]{}
	arenaPool           = resources.TypedPool[*Arena]{}
)

// Arena provides pooled memory allocation for index construction.
// It manages reusable buffers to avoid GC pressure during indexing.
type Arena struct {
	releases *resources.CallStack

	uint32s         resources.SliceOnBytes[uint32]
	uint64s         resources.SliceOnBytes[uint64]
	bytes           resources.SlicesPool[byte]
	bytesSlices     resources.SlicesPool[[]byte]
	uint32Slices    resources.SlicesPool[[]uint32]
	tokenKeys       resources.SlicesPool[tokenStr]
	indexerMetaData resources.SlicesPool[indexer.MetaData]
	buf             resources.ObjectsPool[indexerBuffer]
	ids             resources.SliceOnBytes[seq.ID]
	docPos          resources.SliceOnBytes[seq.DocPos]
	docPosSlices    resources.SlicesPool[[]seq.DocPos]
}

func NewArena() *Arena {
	a, ok := arenaPool.Get()
	if !ok {
		s := resources.CallStack{}
		a = &Arena{
			releases: &s,

			bytes:           resources.NewBytes(&s),
			uint32s:         resources.NewUint32s(&s),
			uint64s:         resources.NewUint64s(&s),
			uint32Slices:    resources.NewUint32Slices(&s),
			bytesSlices:     resources.NewBytesSlices(&s),
			ids:             resources.NewSliceOnBytes[seq.ID](&s),
			docPos:          resources.NewSliceOnBytes[seq.DocPos](&s),
			docPosSlices:    resources.NewSlicesPool(&docPosSlicesPool, &s),
			indexerMetaData: resources.NewSlicesPool(&indexerMetaDataPool, &s),
			tokenKeys:       resources.NewSlicesPool(&tokenKeyPool, &s),
			buf:             resources.NewObjectsPool(&bufPool, &s),
		}
	}
	return a
}

func (a *Arena) Release() {
	a.releases.CallAll()
	arenaPool.Put(a)
}

func (a *Arena) GetBytesSlices(s int) [][]byte {
	return a.bytesSlices.GetSlice(s)
}

func (a *Arena) GetBytes(s int) []byte {
	return a.bytes.GetSlice(s)
}

func (a *Arena) GetUint32s(s int) []uint32 {
	return a.uint32s.GetSlice(s)
}

func (a *Arena) GetIDs(s int) []seq.ID {
	return a.ids.GetSlice(s)
}

func (a *Arena) GetDocPosSlice(s int) []seq.DocPos {
	return a.docPos.GetSlice(s)
}

func (a *Arena) GetDocPosSlices(s int) [][]seq.DocPos {
	return a.docPosSlices.GetSlice(s)
}

func (a *Arena) GetUint64s(s int) []uint64 {
	return a.uint64s.GetSlice(s)
}

func (a *Arena) GetUint32Slices(s int) [][]uint32 {
	return a.uint32Slices.GetSlice(s)
}

func (a *Arena) GetMetadata(s int) []indexer.MetaData {
	return a.indexerMetaData.GetSlice(s)
}

func (a *Arena) GetTokens(s int) []tokenStr {
	return a.tokenKeys.GetSlice(s)
}

func (a *Arena) GetBuffer() *indexerBuffer {
	return a.buf.Get(func() *indexerBuffer {
		return &indexerBuffer{
			sizes:     make([]uint32, 0, 1000),
			fields:    make([]string, 0, 100),
			fieldTIDs: make([]uint32, 0, 100),
			tokenMap:  make(map[tokenStr]uint32, 1000),
		}
	}, func(b *indexerBuffer) {
		b.fields = b.fields[:0]
		b.fieldTIDs = b.fieldTIDs[:0]
		b.sizes = b.sizes[:0]
		clear(b.tokenMap)
	})
}
