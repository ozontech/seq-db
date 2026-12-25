package active2

import (
	"encoding/binary"
	"iter"
	"os"
	"path/filepath"
	"testing"

	"github.com/alecthomas/units"
	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/indexer"
	"github.com/ozontech/seq-db/sealing"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
	"github.com/ozontech/seq-db/tokenizer"
)

func defaultSealingParams() frac.SealParams {
	const minZstdLevel = 1
	return frac.SealParams{
		IDsZstdLevel:           minZstdLevel,
		LIDsZstdLevel:          minZstdLevel,
		TokenListZstdLevel:     minZstdLevel,
		DocsPositionsZstdLevel: minZstdLevel,
		TokenTableZstdLevel:    minZstdLevel,
		DocBlocksZstdLevel:     minZstdLevel,
		DocBlockSize:           128 * int(units.KiB),
	}
}

// writeTestFraction writes raw docs of each bulk into a docs file and indexes
// the corresponding metadata blocks; returns the pool and the docs file path.
func writeTestFraction(t *testing.T, dir, name string, bulks []struct {
	metas []indexer.MetaData
	docs  [][]byte
},
) (*memIndexPool, string) {
	t.Helper()

	docsPath := filepath.Join(dir, name+".docs")
	f, err := os.Create(docsPath)
	require.NoError(t, err)
	defer f.Close()

	pool := NewIndexPool(frac.NewInfo(filepath.Join(dir, name), 0, 0))

	var offset uint64
	for _, bulk := range bulks {
		var payload []byte
		for _, doc := range bulk.docs {
			if doc == nil { // nested doc: no own payload
				continue
			}
			payload = binary.LittleEndian.AppendUint32(payload, uint32(len(doc)))
			payload = append(payload, doc...)
		}
		docsBlock := storage.PackDocBlock(payload, nil)
		_, err = f.Write(docsBlock)
		require.NoError(t, err)

		metaBlock := buildMetaBlock(t, bulk.metas)
		metaBlock.SetDocsOffset(offset)
		idx, err := NewMemIndex(metaBlock, pool.AllocBlock(offset))
		require.NoError(t, err)
		offset += uint64(len(docsBlock))
		pool.Add(idx, uint64(len(docsBlock)), uint64(len(metaBlock)))
	}

	return pool, docsPath
}

func openDocsReader(t *testing.T, docsPath string, blockOffsets []uint64) (storage.DocsReader, func()) {
	t.Helper()
	f, err := os.Open(docsPath)
	require.NoError(t, err)
	reader := storage.NewDocsReader(storage.NewReadLimiter(1, nil), f, nil, blockOffsets)
	return reader, func() { f.Close() }
}

// readSortedBlocks decompresses the blocks of a docs file and returns their payloads.
func readSortedBlocks(t *testing.T, path string, blocksOffsets []uint64) [][]byte {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()

	var blocks [][]byte
	for i, off := range blocksOffsets {
		var next int64
		if i+1 < len(blocksOffsets) {
			next = int64(blocksOffsets[i+1])
		} else {
			stat, err := f.Stat()
			require.NoError(t, err)
			next = stat.Size()
		}
		block := make([]byte, next-int64(off))
		_, err = f.ReadAt(block, int64(off))
		require.NoError(t, err)

		payload, err := storage.DocBlock(block).DecompressTo(nil)
		require.NoError(t, err)
		blocks = append(blocks, payload)
	}
	return blocks
}

// readSortedDocs returns the documents stored in a docs file, in physical order.
func readSortedDocs(t *testing.T, path string, blocksOffsets []uint64) []string {
	t.Helper()

	var docs []string
	for _, payload := range readSortedBlocks(t, path, blocksOffsets) {
		for len(payload) > 0 {
			size := binary.LittleEndian.Uint32(payload)
			payload = payload[4:]
			docs = append(docs, string(payload[:size]))
			payload = payload[size:]
		}
	}
	return docs
}

// mergedTestIndex merges two bulks into a single index, like the sealing flow does.
func mergedTestIndex(t *testing.T, dir, name string) (*memIndexPool, *memIndex, string) {
	t.Helper()

	level := tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")}
	warn := tokenizer.MetaToken{Key: []byte("level"), Value: []byte("warn")}
	api := tokenizer.MetaToken{Key: []byte("service"), Value: []byte("api")}

	doc100 := []byte(`{"level":"error"}`)
	doc200 := []byte(`{"level":"warn","long":"padding to make this document larger than the first one"}`)
	doc300 := []byte(`{"service":"api"}`)

	pool, docsPath := writeTestFraction(t, dir, name, []struct {
		metas []indexer.MetaData
		docs  [][]byte
	}{
		{
			metas: []indexer.MetaData{
				doc(seq.ID{MID: 100, RID: 1}, uint32(len(doc100)), level),
				doc(seq.ID{MID: 200, RID: 2}, uint32(len(doc200)), warn),
			},
			docs: [][]byte{doc100, doc200},
		},
		{
			metas: []indexer.MetaData{
				doc(seq.ID{MID: 200, RID: 2}, uint32(len(doc200)), warn), // duplicate of bulk A doc
				doc(seq.ID{MID: 300, RID: 3}, uint32(len(doc300)), api),
			},
			docs: [][]byte{doc200, doc300},
		},
	})

	m := newMergeManager(pool, NewWorkersLimiter(2))
	m.ForceMergeAll()
	m.Stop()

	snap, release := pool.Snapshot()
	require.Len(t, snap.indexes, 1)
	t.Cleanup(release)

	return pool, snap.indexes[0], docsPath
}

func TestSealingSourceWithoutSort(t *testing.T) {
	dir := t.TempDir()
	pool, index, _ := mergedTestIndex(t, dir, "frac")
	defer pool.Release()

	info := *pool.Info()
	src := NewSealingSource(&info, index, pool.blocksOffsets)

	require.Equal(t, uint32(3), src.info.DocsTotal)
	require.Zero(t, src.info.MetaOnDisk)
	require.NotZero(t, src.info.SealingTime)
	require.NotNil(t, src.info.Distribution)

	// IDs: reserved system document first, then documents in DESC order with their positions
	var locs []frac.DocLocation
	for dloc, err := range src.IDs() {
		require.NoError(t, err)
		locs = append(locs, dloc)
	}
	require.Equal(t, []frac.DocLocation{
		{First: seq.SystemID, Second: seq.SystemDocPos},
		{First: seq.ID{MID: 300, RID: 3}, Second: seq.PackDocPos(1, 85)}, // after doc 200 (81 bytes + size field)
		{First: seq.ID{MID: 200, RID: 2}, Second: seq.PackDocPos(0, 21)}, // after doc 100 (17 bytes + size field)
		{First: seq.ID{MID: 100, RID: 1}, Second: seq.PackDocPos(0, 0)},
	}, locs)

	// fields in lexicographic order, reserved _all_ matches every document
	var fields []string
	for field, postings := range src.TokenTriplets() {
		fields = append(fields, field)
		switch field {
		case seq.TokenAll:
			requireTokenLIDs(t, postings, []frac.TokenLIDs{
				{First: []byte{}, Second: []uint32{1, 2, 3}},
			})
		case "level":
			requireTokenLIDs(t, postings, []frac.TokenLIDs{
				{First: []byte("error"), Second: []uint32{3}},
				{First: []byte("warn"), Second: []uint32{2}},
			})
		case "service":
			requireTokenLIDs(t, postings, []frac.TokenLIDs{
				{First: []byte("api"), Second: []uint32{1}},
			})
		default:
			t.Fatalf("unexpected field: %s", field)
		}
	}
	require.Equal(t, []string{seq.TokenAll, "level", "service"}, fields)
}

func requireTokenLIDs(t *testing.T, postings iter.Seq2[frac.TokenLIDs, error], want []frac.TokenLIDs) {
	t.Helper()
	var got []frac.TokenLIDs
	for post, err := range postings {
		require.NoError(t, err)
		got = append(got, frac.TokenLIDs{First: post.First, Second: post.Second})
	}
	require.Equal(t, want, got)
}

func TestSealingSourceWithSort(t *testing.T) {
	dir := t.TempDir()
	pool, index, docsPath := mergedTestIndex(t, dir, "frac")
	defer pool.Release()

	reader, closeReader := openDocsReader(t, docsPath, pool.blocksOffsets)
	defer closeReader()

	params := defaultSealingParams()
	params.DocBlockSize = 16 // force multiple blocks

	info := *pool.Info()
	src := NewSealingSource(&info, index, pool.blocksOffsets)
	src.docsReader = reader
	require.NoError(t, src.SortDocs(params, nil, ""))

	require.FileExists(t, info.Path+consts.SdocsFileSuffix)
	require.NotZero(t, src.info.DocsOnDisk)

	// documents are re-sorted into a new docs file: system document first,
	// then documents in DESC ID order, compacted into blocks
	blocksOffsets := src.BlockOffsets()
	require.NotEqual(t, pool.blocksOffsets, blocksOffsets)

	require.Equal(t, []string{
		``, // system document
		`{"service":"api"}`,
		`{"level":"warn","long":"padding to make this document larger than the first one"}`,
		`{"level":"error"}`,
	}, readSortedDocs(t, info.Path+consts.SdocsFileSuffix, blocksOffsets))

	// positions now point into the sorted docs file
	require.Len(t, src.positions, 3)
	for _, pos := range src.positions {
		blockIndex, _ := pos.Unpack()
		require.Less(t, blockIndex, uint32(len(blocksOffsets)))
	}
}

func TestSealingSourceSeal(t *testing.T) {
	dir := t.TempDir()
	pool, index, docsPath := mergedTestIndex(t, dir, "frac")
	defer pool.Release()

	reader, closeReader := openDocsReader(t, docsPath, pool.blocksOffsets)
	defer closeReader()

	info := *pool.Info()
	src := NewSealingSource(&info, index, pool.blocksOffsets)
	src.docsReader = reader
	require.NoError(t, src.SortDocs(defaultSealingParams(), nil, ""))

	sealed, err := sealing.Seal(src, defaultSealingParams())
	require.NoError(t, err)

	require.Equal(t, uint32(3), sealed.Info.DocsTotal)
	require.NotEmpty(t, sealed.BlocksData.BlocksOffsets)

	for _, suffix := range []string{
		consts.IDFileSuffix, consts.LIDFileSuffix, consts.TokenFileSuffix,
		consts.OffsetsFileSuffix, consts.InfoFileSuffix, consts.DocsFileSuffix,
	} {
		require.FileExists(t, info.Path+suffix)
	}
}

func TestSealingSourceDocsDeduplicatesNestedIDs(t *testing.T) {
	dir := t.TempDir()

	level := tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")}
	doc100 := []byte(`{"level":"error"}`)

	pool, docsPath := writeTestFraction(t, dir, "frac", []struct {
		metas []indexer.MetaData
		docs  [][]byte
	}{
		{
			metas: []indexer.MetaData{
				doc(seq.ID{MID: 100, RID: 1}, uint32(len(doc100)), level),
				doc(seq.ID{MID: 100, RID: 1}, 0), // nested: parent's ID, no own payload
			},
			docs: [][]byte{doc100},
		},
	})

	snap, release := pool.Snapshot()
	defer release()
	index := snap.indexes[0]
	reader, closeReader := openDocsReader(t, docsPath, pool.blocksOffsets)
	defer closeReader()

	info := *pool.Info()
	src := NewSealingSource(&info, index, pool.blocksOffsets)
	src.docsReader = reader
	require.NoError(t, src.SortDocs(defaultSealingParams(), nil, ""))
	defer pool.Release()

	// nested LIDs share the parent's ID and body: the sorted docs file stores it once
	require.Equal(t, []string{"", `{"level":"error"}`},
		readSortedDocs(t, info.Path+consts.SdocsFileSuffix, src.BlockOffsets()))

	// both the parent and the nested LID point at the single body
	blocks := readSortedBlocks(t, info.Path+consts.SdocsFileSuffix, src.BlockOffsets())
	var locs []frac.DocLocation
	for dloc, err := range src.IDs() {
		require.NoError(t, err)
		locs = append(locs, dloc)
	}
	require.Len(t, locs, 3) // system document + parent + nested
	for _, dloc := range locs[1:] {
		blockIndex, offset := dloc.Second.Unpack()
		require.Equal(t, doc100, []byte(storage.ExtractDoc(blocks[blockIndex], offset)))
	}
}

func TestSealingSourceNestedFieldSort(t *testing.T) {
	dir := t.TempDir()

	level := tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")}
	nested := tokenizer.MetaToken{Key: []byte("nested"), Value: []byte("mark")}
	doc100 := []byte(`{"level":"error","nested":"mark"}`)

	pool, docsPath := writeTestFraction(t, dir, "frac", []struct {
		metas []indexer.MetaData
		docs  [][]byte
	}{
		{
			metas: []indexer.MetaData{
				doc(seq.ID{MID: 100, RID: 1}, uint32(len(doc100)), level),
				doc(seq.ID{MID: 100, RID: 1}, 0, nested), // nested: parent's ID, zero size
			},
			docs: [][]byte{doc100},
		},
	})

	snap, release := pool.Snapshot()
	defer release()
	index := snap.indexes[0]
	reader, closeReader := openDocsReader(t, docsPath, pool.blocksOffsets)
	defer closeReader()

	info := *pool.Info()
	// sorting by the nested field: the nested LID lands in the field's token
	// group while its parent does not
	src := NewSealingSource(&info, index, pool.blocksOffsets)
	src.docsReader = reader
	require.NoError(t, src.SortDocs(defaultSealingParams(), nil, "nested"))
	defer pool.Release()

	// the nested doc is represented by its parent: the body is stored once
	require.Equal(t, []string{"", `{"level":"error","nested":"mark"}`},
		readSortedDocs(t, info.Path+consts.SdocsFileSuffix, src.BlockOffsets()))

	// both the parent and the nested LID point at the single body
	blocks := readSortedBlocks(t, info.Path+consts.SdocsFileSuffix, src.BlockOffsets())
	var locs []frac.DocLocation
	for dloc, err := range src.IDs() {
		require.NoError(t, err)
		locs = append(locs, dloc)
	}
	require.Len(t, locs, 3) // system document + parent + nested
	for _, dloc := range locs[1:] {
		blockIndex, offset := dloc.Second.Unpack()
		require.Equal(t, doc100, []byte(storage.ExtractDoc(blocks[blockIndex], offset)))
	}
}

func TestSealingSourceWithFieldSort(t *testing.T) {
	dir := t.TempDir()
	pool, index, docsPath := mergedTestIndex(t, dir, "frac")
	defer pool.Release()

	reader, closeReader := openDocsReader(t, docsPath, pool.blocksOffsets)
	defer closeReader()

	info := *pool.Info()
	src := NewSealingSource(&info, index, pool.blocksOffsets)
	src.docsReader = reader
	require.NoError(t, src.SortDocs(defaultSealingParams(), nil, "level"))

	require.Equal(t, &frac.SortingInfo{Enabled: true, Field: "level"}, src.info.Sorting)

	// documents having the field go first, grouped by token value (error, warn),
	// the rest follow in ts order
	require.Equal(t, []string{
		``, // system document
		`{"level":"error"}`,
		`{"level":"warn","long":"padding to make this document larger than the first one"}`,
		`{"service":"api"}`,
	}, readSortedDocs(t, info.Path+consts.SdocsFileSuffix, src.BlockOffsets()))

	// remapped positions point at the right documents in the sorted docs file
	blocks := readSortedBlocks(t, info.Path+consts.SdocsFileSuffix, src.BlockOffsets())
	wantByMID := map[seq.MID][]byte{
		100: []byte(`{"level":"error"}`),
		200: []byte(`{"level":"warn","long":"padding to make this document larger than the first one"}`),
		300: []byte(`{"service":"api"}`),
	}
	for dloc, err := range src.IDs() {
		require.NoError(t, err)
		if dloc.First == seq.SystemID {
			continue
		}
		blockIndex, offset := dloc.Second.Unpack()
		doc := storage.ExtractDoc(blocks[blockIndex], offset)
		require.Equal(t, wantByMID[dloc.First.MID], []byte(doc))
	}
}

func TestSealingSourceFieldOrder(t *testing.T) {
	idx := buildTestIndex(t, []indexer.MetaData{
		doc(seq.ID{MID: 300, RID: 1}, 10, tokenizer.MetaToken{Key: []byte("z"), Value: []byte("1")}),
		doc(seq.ID{MID: 200, RID: 1}, 10, tokenizer.MetaToken{Key: []byte("a"), Value: []byte("x")}),
		doc(seq.ID{MID: 100, RID: 1}, 10,
			tokenizer.MetaToken{Key: []byte("a"), Value: []byte("x")},
			tokenizer.MetaToken{Key: []byte("a"), Value: []byte("y")}),
	}, 0)
	defer idx.Release()

	src := &SealingSource{index: idx}

	// docs with the field grouped by token value (x, y), the multi-value doc
	// is placed once; the doc without the field goes last
	require.Equal(t, []uint32{0, 2, 3, 1}, src.fieldOrder("a"))

	// unknown field: ts order
	require.Equal(t, []uint32{0, 1, 2, 3}, src.fieldOrder("nope"))
}
