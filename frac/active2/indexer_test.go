package active2

import (
	"encoding/binary"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/indexer"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
	"github.com/ozontech/seq-db/tokenizer"
)

func buildMetaBlock(t *testing.T, metas []indexer.MetaData) storage.WalBlock {
	t.Helper()
	var payload []byte
	for i := range metas {
		data := metas[i].MarshalTo(nil)
		payload = binary.LittleEndian.AppendUint32(payload, uint32(len(data)))
		payload = append(payload, data...)
	}
	return storage.CompressWalBlock(payload, nil, 1)
}

func doc(id seq.ID, size uint32, tokens ...tokenizer.MetaToken) indexer.MetaData {
	return indexer.MetaData{ID: id, Size: size, Tokens: tokens}
}

func TestNewMemIndexStructure(t *testing.T) {
	metas := []indexer.MetaData{
		doc(seq.ID{MID: 300, RID: 3}, 10,
			tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")},
			tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")}, // dup token in one doc
			tokenizer.MetaToken{Key: []byte("service"), Value: []byte("api")},
		),
		doc(seq.ID{MID: 200, RID: 2}, 20,
			tokenizer.MetaToken{Key: []byte("level"), Value: []byte("warn")},
			tokenizer.MetaToken{Key: []byte("_all_"), Value: []byte("warn api")}, // reserved token, skipped
		),
		doc(seq.ID{MID: 100, RID: 1}, 0, // nested doc: same position as previous
			tokenizer.MetaToken{Key: []byte("service"), Value: []byte("seq-db")},
		),
	}

	idx, err := NewMemIndex(buildMetaBlock(t, metas), 0)
	require.NoError(t, err)
	defer idx.Release()

	require.Equal(t, uint32(3), idx.docsCount)
	require.Equal(t, uint64(30), idx.docsSize)

	// ids are sorted DESC, LID = position + 1
	require.Equal(t, []seq.ID{{MID: 300, RID: 3}, {MID: 200, RID: 2}, {MID: 100, RID: 1}}, idx.ids)

	// nested metadata (zero-size entry) marks the index
	require.True(t, idx.hasNested)

	// nested doc (Size=0) points to the parent's position
	require.Equal(t, []seq.DocPos{seq.PackDocPos(0, 0), seq.PackDocPos(0, 14), seq.PackDocPos(0, 14)}, idx.positions)

	lid, ok := idx.GetLIDByID(seq.ID{MID: 200, RID: 2})
	require.True(t, ok)
	require.Equal(t, uint32(2), lid)

	_, ok = idx.GetLIDByID(seq.ID{MID: 999, RID: 999})
	require.False(t, ok)

	// fields are sorted ASC, "_all_" is reserved first (TID 0), tokens grouped by field ASC
	require.Equal(t, [][]byte{[]byte(seq.TokenAll), []byte("level"), []byte("service")}, idx.fields)
	require.Equal(t, [][]byte{{}, []byte("error"), []byte("warn"), []byte("api"), []byte("seq-db")}, idx.tokens)

	// dedup: "level=error" occurs twice in one doc -> single LID 1 (TIDs shifted by reserved _all_)
	// lids follow DESC doc order: lid 1 = MID 300, lid 2 = MID 200, lid 3 = MID 100
	require.Equal(t, [][]uint32{{}, {1}, {2}, {1}, {3}}, idx.tokenLIDs[:5])

	// _all_ is reserved for sealing, it is TID 0 with no LIDs
	require.Empty(t, idx.tokenLIDs[0])

	r := idx.fieldsTokens["level"]
	require.Equal(t, uint32(1), r.start)
	require.Equal(t, uint32(2), r.count)
}

func TestNewMemIndexEmptyTokens(t *testing.T) {
	idx, err := NewMemIndex(buildMetaBlock(t, []indexer.MetaData{doc(seq.ID{MID: 1, RID: 1}, 5)}), 0)
	require.NoError(t, err)
	defer idx.Release()

	require.Equal(t, uint32(1), idx.docsCount)
	require.Equal(t, [][]byte{[]byte(seq.TokenAll)}, idx.fields)
	require.Equal(t, [][]byte{{}}, idx.tokens)
}

func TestMemIndexPoolAddAndSnapshot(t *testing.T) {
	mkIdx := func(mid seq.MID, rid seq.RID) *memIndex {
		idx, err := NewMemIndex(buildMetaBlock(t, []indexer.MetaData{doc(seq.ID{MID: mid, RID: rid}, 10,
			tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")},
		)}), 0)
		require.NoError(t, err)
		return idx
	}

	pool := NewIndexPool(frac.NewInfo("test", 0, 0))

	i1, i2 := mkIdx(100, 1), mkIdx(200, 2)
	pool.Add(i1, 10, 20)
	pool.Add(i2, 30, 40)

	snap, release := pool.Snapshot()
	require.Len(t, snap.indexes, 2)
	require.Equal(t, seq.MID(100), snap.info.From)
	require.Equal(t, seq.MID(200), snap.info.To)
	require.Equal(t, uint64(20), snap.info.DocsRaw)
	require.Equal(t, uint64(40), snap.info.DocsOnDisk)
	require.Equal(t, uint64(60), snap.info.MetaOnDisk)
	release()

	pool.Release()
}

func TestNewMemIndexCorruptPayload(t *testing.T) {
	tests := []struct {
		name    string
		payload []byte
		wantErr string
	}{
		{
			name:    "huge entry size",
			payload: []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x01, 0x02},
			wantErr: "entry size out of range",
		},
		{
			name:    "truncated size header",
			payload: []byte{0x08, 0x00, 0x00},
			wantErr: "truncated size header",
		},
		{
			name:    "entry size beyond payload",
			payload: []byte{0x08, 0x00, 0x00, 0x00, 0x01},
			wantErr: "entry size out of range",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			block := storage.CompressWalBlock(tt.payload, nil, 1)
			done := make(chan struct{})
			var idx *memIndex
			var err error
			go func() {
				defer close(done)
				idx, err = NewMemIndex(block, 0)
			}()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("NewMemIndex does not return on corrupt payload")
			}
			require.ErrorContains(t, err, tt.wantErr)
			require.Nil(t, idx)
		})
	}
}

func TestMemIndexContentDeterminism(t *testing.T) {
	metas := []indexer.MetaData{
		doc(seq.ID{MID: 100, RID: 1}, 10, tokenizer.MetaToken{Key: []byte("a"), Value: []byte("x")}),
		doc(seq.ID{MID: 200, RID: 2}, 20, tokenizer.MetaToken{Key: []byte("b"), Value: []byte("y")}),
	}
	reversed := slices.Clone(metas)
	slices.Reverse(reversed)

	idx1, err := NewMemIndex(buildMetaBlock(t, metas), 0)
	require.NoError(t, err)
	defer idx1.Release()

	idx2, err := NewMemIndex(buildMetaBlock(t, reversed), 0)
	require.NoError(t, err)
	defer idx2.Release()

	require.Equal(t, idx1.ids, idx2.ids)
	require.Equal(t, idx1.tokenLIDs, idx2.tokenLIDs)
}

func TestMemIndexIsIntersecting(t *testing.T) {
	mkIdx := func(mids ...seq.MID) *memIndex {
		var metas []indexer.MetaData
		for i, mid := range mids {
			metas = append(metas, doc(seq.ID{MID: mid, RID: seq.RID(i + 1)}, 10))
		}
		idx, err := NewMemIndex(buildMetaBlock(t, metas), 0)
		require.NoError(t, err)
		return idx
	}

	idx := mkIdx(100, 200, 300)
	defer idx.Release()

	require.True(t, idx.IsIntersecting(0, 1000))
	require.True(t, idx.IsIntersecting(100, 300)) // exact boundaries
	require.True(t, idx.IsIntersecting(150, 250))
	require.False(t, idx.IsIntersecting(0, 99))
	require.False(t, idx.IsIntersecting(301, 1000))
}

func TestSnapshotProtectsFromRelease(t *testing.T) {
	pool := NewIndexPool(frac.NewInfo("test", 0, 0))
	idx, err := NewMemIndex(buildMetaBlock(t, []indexer.MetaData{
		doc(seq.ID{MID: 100, RID: 1}, 10, tokenizer.MetaToken{Key: []byte("a"), Value: []byte("x")}),
	}), 0)
	require.NoError(t, err)
	pool.Add(idx, 10, 10)

	snap, release := pool.Snapshot()
	require.Len(t, snap.indexes, 1)

	snap.indexes[0].Release()

	// give the release goroutine a chance to run: the snapshot must keep resources alive
	time.Sleep(50 * time.Millisecond)

	_, ok := snap.indexes[0].GetLIDByID(seq.ID{MID: 100, RID: 1})
	require.True(t, ok)

	release()
}

func TestPoolConcurrentAddAndSnapshot(t *testing.T) {
	pool := NewIndexPool(frac.NewInfo("test", 0, 0))

	const workers = 8
	var wg sync.WaitGroup
	for n := 0; n < workers; n++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			idx, err := NewMemIndex(buildMetaBlock(t, []indexer.MetaData{
				doc(seq.ID{MID: seq.MID(100 * (n + 1)), RID: seq.RID(n + 1)}, 10),
			}), 0)
			if err != nil {
				t.Error(err)
				return
			}
			pool.Add(idx, 10, 10)
			snap, release := pool.Snapshot()
			if len(snap.indexes) < 1 {
				t.Error("snapshot must contain at least the index added by this goroutine")
			}
			release()
		}(n)
	}
	wg.Wait()

	pool.Release()
}
