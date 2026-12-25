package active2

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/indexer"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/tokenizer"
)

func buildTestIndex(t *testing.T, metas []indexer.MetaData, blockID uint32) *memIndex {
	t.Helper()
	idx, err := NewMemIndex(buildMetaBlock(t, metas), blockID)
	require.NoError(t, err)
	return idx
}

func TestMergeIndexes(t *testing.T) {
	idxA := buildTestIndex(t, []indexer.MetaData{
		doc(seq.ID{MID: 100, RID: 1}, 10, tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")}),
		doc(seq.ID{MID: 200, RID: 2}, 20, tokenizer.MetaToken{Key: []byte("level"), Value: []byte("warn")}),
	}, 0)
	idxB := buildTestIndex(t, []indexer.MetaData{
		doc(seq.ID{MID: 200, RID: 2}, 20, tokenizer.MetaToken{Key: []byte("level"), Value: []byte("warn")}), // dup of idxA doc
		doc(seq.ID{MID: 300, RID: 3}, 10, tokenizer.MetaToken{Key: []byte("service"), Value: []byte("api")}),
	}, 1)
	idxC := buildTestIndex(t, []indexer.MetaData{
		doc(seq.ID{MID: 400, RID: 4}, 10, tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")}),
	}, 2)

	merged := mergeIndexes([]*memIndex{idxA, idxB, idxC})
	defer merged.Release()
	idxA.Release()
	idxB.Release()
	idxC.Release()

	// docs are unique and sorted DESC, the duplicate (MID 200) is deduplicated
	require.Equal(t, uint32(4), merged.docsCount)
	require.Equal(t, []seq.ID{
		{MID: 400, RID: 4}, {MID: 300, RID: 3}, {MID: 200, RID: 2}, {MID: 100, RID: 1},
	}, merged.ids)

	// LIDs follow the DESC ids order: 400→1, 300→2, 200→3, 100→4
	lid, ok := merged.GetLIDByID(seq.ID{MID: 300, RID: 3})
	require.True(t, ok)
	require.Equal(t, uint32(2), lid)

	// positions keep the global block ids of their source indexes
	// and stay valid across the merge
	require.Equal(t, []seq.DocPos{
		seq.PackDocPos(2, 0),  // doc 400 from idxC (block 2)
		seq.PackDocPos(1, 24), // doc 300 from idxB (block 1, second doc)
		seq.PackDocPos(0, 14), // doc 200 from idxA (block 0, second doc)
		seq.PackDocPos(0, 0),  // doc 100 from idxA (block 0, first doc)
	}, merged.positions)

	// reserved _all_ stays first, fields sorted ASC, token values sorted ASC
	require.Equal(t, [][]byte{[]byte(seq.TokenAll), []byte("level"), []byte("service")}, merged.fields)
	require.Equal(t, [][]byte{{}, []byte("error"), []byte("warn"), []byte("api")}, merged.tokens)

	// tokens spanning several indexes are merged with deduplicated, ascending-sorted LIDs
	require.Equal(t, [][]uint32{{}, {1, 4}, {3}, {2}}, merged.tokenLIDs[:4])

	require.Equal(t, tokenRange{start: 1, count: 2}, merged.fieldsTokens["level"])
	require.Equal(t, tokenRange{start: 3, count: 1}, merged.fieldsTokens["service"])
}

func TestMergeIndexesEmptyOverlap(t *testing.T) {
	idxA := buildTestIndex(t, []indexer.MetaData{
		doc(seq.ID{MID: 100, RID: 1}, 10, tokenizer.MetaToken{Key: []byte("a"), Value: []byte("x")}),
	}, 0)
	idxB := buildTestIndex(t, []indexer.MetaData{
		doc(seq.ID{MID: 200, RID: 2}, 10, tokenizer.MetaToken{Key: []byte("a"), Value: []byte("x")}),
	}, 1)

	merged := mergeIndexes([]*memIndex{idxA, idxB})
	defer merged.Release()
	idxA.Release()
	idxB.Release()

	require.Equal(t, uint32(2), merged.docsCount)
	require.Equal(t, [][]uint32{{}, {1, 2}}, merged.tokenLIDs[:2])
}

func TestSelectMergeBatch(t *testing.T) {
	mkEntries := func(n, gen int) []indexEntry {
		entries := make([]indexEntry, n)
		for i := range entries {
			entries[i] = indexEntry{id: uint64(i + 1), gen: gen}
		}
		return entries
	}

	// below the minimum batch size
	require.Nil(t, selectMergeBatch(mkEntries(minMergeBatchSize-1, 0), minMergeBatchSize))

	// exactly the minimum batch size, single generation
	require.Len(t, selectMergeBatch(mkEntries(minMergeBatchSize, 0), minMergeBatchSize), minMergeBatchSize)

	// over the force threshold: everything is merged
	all := mkEntries(forceMergeThreshold+1, 0)
	require.Len(t, selectMergeBatch(all, minMergeBatchSize), forceMergeThreshold+1)

	// generation grouping: the largest group wins even if it is not the oldest
	items := append(mkEntries(3, 1), mkEntries(minMergeBatchSize, 0)...)
	slices.Reverse(items)
	batch := selectMergeBatch(items, minMergeBatchSize)
	require.Len(t, batch, minMergeBatchSize)
	for _, e := range batch {
		require.Equal(t, 0, e.gen)
	}
}

func TestLargestGenerationGroupTieBreak(t *testing.T) {
	mkEntries := func(n, gen int) []indexEntry {
		entries := make([]indexEntry, n)
		for i := range entries {
			entries[i] = indexEntry{id: uint64(i + 1), gen: gen}
		}
		return entries
	}

	// equal group sizes: the higher generation is preferred
	items := append(mkEntries(2, 1), mkEntries(2, 5)...)
	batch := largestGenerationGroup(items)
	require.Len(t, batch, 2)
	for _, e := range batch {
		require.Equal(t, 5, e.gen)
	}
}

func TestMergeIndexesNestedDocs(t *testing.T) {
	idxA := buildTestIndex(t, []indexer.MetaData{
		doc(seq.ID{MID: 100, RID: 1}, 10, tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")}),
		doc(seq.ID{MID: 100, RID: 1}, 0, tokenizer.MetaToken{Key: []byte("nested"), Value: []byte("mark")}), // nested: parent's ID, zero size
	}, 0)
	idxB := buildTestIndex(t, []indexer.MetaData{
		doc(seq.ID{MID: 200, RID: 1}, 10, tokenizer.MetaToken{Key: []byte("level"), Value: []byte("warn")}),
		doc(seq.ID{MID: 200, RID: 1}, 0, tokenizer.MetaToken{Key: []byte("nested"), Value: []byte("mark")}), // nested: parent's ID, zero size
	}, 1)

	merged := mergeIndexes([]*memIndex{idxA, idxB})
	defer merged.Release()
	idxA.Release()
	idxB.Release()

	// nested docs share the parent's ID: both LIDs are kept
	require.Equal(t, []seq.ID{
		{MID: 200, RID: 1}, {MID: 200, RID: 1}, {MID: 100, RID: 1}, {MID: 100, RID: 1},
	}, merged.ids)

	// nested docs must point to the remapped position of their parent
	require.Equal(t, []seq.DocPos{
		seq.PackDocPos(1, 0), // doc 200 (idxB, block 1)
		seq.PackDocPos(1, 0), // nested into 200
		seq.PackDocPos(0, 0), // doc 100 (idxA, block 0)
		seq.PackDocPos(0, 0), // nested into 100
	}, merged.positions)

	require.True(t, merged.hasNested) // nested metadata survives the merge

	require.Equal(t, [][]uint32{{}, {3}, {1}, {2, 4}}, merged.tokenLIDs[:4])
}

func TestMergeIndexesTokenOnlyOnDuplicatedDoc(t *testing.T) {
	idxA := buildTestIndex(t, []indexer.MetaData{
		doc(seq.ID{MID: 100, RID: 1}, 10, tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")}),
	}, 0)
	idxB := buildTestIndex(t, []indexer.MetaData{
		doc(seq.ID{MID: 100, RID: 1}, 10, tokenizer.MetaToken{Key: []byte("only"), Value: []byte("dup")}),
	}, 1)

	merged := mergeIndexes([]*memIndex{idxA, idxB})
	defer merged.Release()
	idxA.Release()
	idxB.Release()

	// the token of the losing copy is dropped: no documents are left behind it,
	// and an empty LID list must only mean the reserved _all_ token
	require.Equal(t, [][]byte{[]byte(seq.TokenAll), []byte("level")}, merged.fields)
	require.Equal(t, [][]uint32{{}, {1}}, merged.tokenLIDs[:2])
}

func TestMergeIndexesTokenCoveringAllDocs(t *testing.T) {
	mkIdx := func(mid seq.MID) *memIndex {
		return buildTestIndex(t, []indexer.MetaData{
			doc(seq.ID{MID: mid, RID: 1}, 10, tokenizer.MetaToken{Key: []byte("z"), Value: []byte("full")}),
		}, 0)
	}
	idxA, idxB, idxC := mkIdx(100), mkIdx(200), mkIdx(300)

	merged := mergeIndexes([]*memIndex{idxA, idxB, idxC})
	defer merged.Release()
	idxA.Release()
	idxB.Release()
	idxC.Release()

	// full coverage takes the pre-filled all-LIDs path in mergeTokens
	require.Equal(t, uint32(3), merged.docsCount)
	require.Equal(t, [][]uint32{{}, {1, 2, 3}}, merged.tokenLIDs[:2])
}

func TestMergeIndexesDedupPicksLowestStreamIndex(t *testing.T) {
	idxA := buildTestIndex(t, []indexer.MetaData{
		doc(seq.ID{MID: 100, RID: 1}, 10, tokenizer.MetaToken{Key: []byte("level"), Value: []byte("a")}),
	}, 0)
	idxB := buildTestIndex(t, []indexer.MetaData{
		doc(seq.ID{MID: 100, RID: 1}, 20, tokenizer.MetaToken{Key: []byte("level"), Value: []byte("b")}),
	}, 1)
	idxC := buildTestIndex(t, []indexer.MetaData{
		doc(seq.ID{MID: 100, RID: 1}, 30, tokenizer.MetaToken{Key: []byte("level"), Value: []byte("c")}),
	}, 2)

	merged := mergeIndexes([]*memIndex{idxA, idxB, idxC})
	defer merged.Release()
	idxA.Release()
	idxB.Release()
	idxC.Release()

	// the copy from the earliest stream wins, including its position
	require.Equal(t, uint32(1), merged.docsCount)
	require.Equal(t, []seq.ID{{MID: 100, RID: 1}}, merged.ids)
	require.Equal(t, []seq.DocPos{seq.PackDocPos(0, 0)}, merged.positions)

	// tokens of the losing copies are dropped: their documents were deduplicated away
	require.Equal(t, [][]byte{[]byte("a")}, merged.tokens[1:])
	require.Equal(t, [][]uint32{{}, {1}}, merged.tokenLIDs[:2])
}

func TestMemIndexPoolReplace(t *testing.T) {
	pool := NewIndexPool(frac.NewInfo("test", 0, 0))

	buildIdx := func(mids ...seq.MID) *memIndex {
		var metas []indexer.MetaData
		for _, mid := range mids {
			metas = append(metas, doc(seq.ID{MID: mid, RID: 1}, 10,
				tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")}))
		}
		return buildTestIndex(t, metas, 0)
	}

	i1 := poolIdx(pool, buildIdx(100))
	i2 := poolIdx(pool, buildIdx(100, 200)) // duplicate doc 100 inside
	poolIdx(pool, buildIdx(300))
	require.Equal(t, uint32(4), pool.Info().DocsTotal)

	entries := pool.ReadyToMerge()
	require.Len(t, entries, 3)

	var pair []indexEntry
	for _, e := range entries {
		if e.index == i1 || e.index == i2 {
			pair = append(pair, e)
		}
	}
	pool.takeForMerge(pair)

	merged := mergeIndexes([]*memIndex{pair[0].index, pair[1].index})
	pool.replace(pair, merged)

	// DocsTotal accounts for deduplication: 4 - 3 + 2
	require.Equal(t, uint32(3), pool.Info().DocsTotal)
	require.Len(t, pool.ReadyToMerge(), 2)

	snap, release := pool.Snapshot()
	require.Len(t, snap.indexes, 2)
	release()

	// the merged index enters with generation 1
	for _, e := range pool.ReadyToMerge() {
		if e.index == merged {
			require.Equal(t, 1, e.gen)
		}
	}

	pool.Release()
}

func poolIdx(pool *memIndexPool, idx *memIndex) *memIndex {
	pool.Add(idx, 10, 10)
	return idx
}
