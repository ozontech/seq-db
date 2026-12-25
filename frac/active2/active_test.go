package active2

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/cache"
	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/processor"
	"github.com/ozontech/seq-db/indexer"
	"github.com/ozontech/seq-db/parser"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
	"github.com/ozontech/seq-db/tokenizer"
)

func TestAppendDeduplicatesBulks(t *testing.T) {
	a := NewActive(filepath.Join(t.TempDir(), "frac"), &frac.Config{}, storage.NewReadLimiter(1, nil), cache.NewConcurrentCache[[]byte](nil, nil), 2, 1)
	defer a.Release()

	level := tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")}
	metas := []indexer.MetaData{doc(seq.ID{MID: 100, RID: 1}, 17, level)}
	docs := []byte(`{"level":"error"}`)

	var wg sync.WaitGroup
	for range 2 {
		// identical but separate buffers: Append pins its docs block offset
		// into the meta block, so callers must not reuse the buffer until
		// the previous append is awaited
		wg.Add(1)
		require.NoError(t, a.Append(docs, buildMetaBlock(t, metas), &wg))
	}
	wg.Wait()

	snap, release := a.indexes.Snapshot()
	defer release()

	require.Len(t, snap.indexes, 1)
	require.Equal(t, uint32(1), snap.info.DocsTotal)
}

func TestAppendRejectsInvalidMetaBlock(t *testing.T) {
	a := NewActive(filepath.Join(t.TempDir(), "frac"), &frac.Config{}, storage.NewReadLimiter(1, nil), cache.NewConcurrentCache[[]byte](nil, nil), 1, 1)
	defer a.Release()

	var wg sync.WaitGroup
	wg.Add(1)
	require.Error(t, a.Append([]byte(`{"level":"error"}`), []byte("not a wal block"), &wg))
	wg.Done() // panics if Append already released the wait group
}

func TestAppendPinsMetaToDocs(t *testing.T) {
	a := NewActive(filepath.Join(t.TempDir(), "frac"), &frac.Config{}, storage.NewReadLimiter(1, nil), cache.NewConcurrentCache[[]byte](nil, nil), 1, 1)
	defer a.Release()

	docs := []byte(`{"level":"error"}`)
	// docs block payload: [size:4][doc] per document, like the indexer produces
	docsPayload := binary.LittleEndian.AppendUint32(nil, uint32(len(docs)))
	docsPayload = append(docsPayload, docs...)
	docsBlock := storage.CompressDocBlock(docsPayload, nil, 1)
	meta := buildMetaBlock(t, []indexer.MetaData{
		doc(seq.ID{MID: 100, RID: 1}, uint32(len(docs)),
			tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")}),
	})

	var wg sync.WaitGroup
	wg.Add(1)
	require.NoError(t, a.Append(docsBlock, meta, &wg))
	wg.Wait()

	metaRaw, err := os.ReadFile(a.walFile.Name())
	require.NoError(t, err)
	require.NotEmpty(t, metaRaw)
	// the writer pinned the meta block to its docs block (written at offset 0)
	require.Equal(t, uint64(0), storage.WalBlock(meta).DocsOffset())

	docsRaw, err := os.ReadFile(a.docsFile.Name())
	require.NoError(t, err)
	require.Len(t, docsRaw, int(storage.DocBlock(docsRaw).FullLen()))
	payload, err := storage.DocBlock(docsRaw).DecompressTo(nil)
	require.NoError(t, err)
	require.Equal(t, docs, []byte(storage.ExtractDoc(payload, 0)))
}

// stopWithoutRelease stops the background machinery keeping the files on disk,
// like a process crash between restarts.
func stopWithoutRelease(a *Active) {
	a.merger.Stop()
	a.writer.Stop()
	a.docsFile.Close()
	a.walFile.Close()
}

func appendTestFraction(t *testing.T, a *Active, docs []string, mids []seq.MID) []indexer.MetaData {
	t.Helper()

	level := tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")}
	warn := tokenizer.MetaToken{Key: []byte("level"), Value: []byte("warn")}

	var metas []indexer.MetaData
	var wg sync.WaitGroup
	for i, d := range docs {
		tokens := []tokenizer.MetaToken{level}
		if mids[i] == 100 {
			tokens = []tokenizer.MetaToken{warn}
		}
		metas = append(metas, doc(seq.ID{MID: mids[i], RID: 1}, uint32(len(d)), tokens...))
	}
	wg.Add(1)
	require.NoError(t, a.Append(buildDocsPayload(t, docs), buildMetaBlock(t, metas), &wg))
	wg.Wait()
	return metas
}

// buildDocsPayload packs raw documents into a docs block payload: [size:4][doc].
func buildDocsPayload(t *testing.T, docs []string) []byte {
	t.Helper()
	var payload []byte
	for _, doc := range docs {
		payload = binary.LittleEndian.AppendUint32(payload, uint32(len(doc)))
		payload = append(payload, doc...)
	}
	return storage.CompressDocBlock(payload, nil, 1)
}

func TestFetchAndSearch(t *testing.T) {
	a := NewActive(filepath.Join(t.TempDir(), "frac"), &frac.Config{}, storage.NewReadLimiter(1, nil), cache.NewConcurrentCache[[]byte](nil, nil), 2, 1)
	defer a.Release()

	docs := []string{`{"level":"error","n":1}`, `{"level":"error","n":2}`, `{"level":"warn","n":3}`}
	mids := []seq.MID{300, 200, 100}
	appendTestFraction(t, a, docs, mids)

	t.Run("search by token", func(t *testing.T) {
		q, err := parser.ParseSeqQL(`level:error`, nil)
		require.NoError(t, err)
		params := processor.SearchParams{
			AST:       q.Root,
			From:      0,
			To:        1000,
			Limit:     10,
			Order:     seq.DocsOrderDesc,
			WithTotal: true,
		}
		qpr, err := a.Search(t.Context(), params)
		require.NoError(t, err)
		require.Equal(t, uint64(2), qpr.Total)
		require.Len(t, qpr.IDs, 2)
		// newest first
		require.Equal(t, seq.ID{MID: 300, RID: 1}, qpr.IDs[0].ID)
		require.Equal(t, seq.ID{MID: 200, RID: 1}, qpr.IDs[1].ID)
	})

	t.Run("search match all", func(t *testing.T) {
		q, err := parser.ParseSeqQL(``, nil)
		require.NoError(t, err)
		params := processor.SearchParams{
			AST:       q.Root,
			From:      0,
			To:        1000,
			Limit:     10,
			Order:     seq.DocsOrderDesc,
			WithTotal: true,
		}
		qpr, err := a.Search(t.Context(), params)
		require.NoError(t, err)
		require.Equal(t, uint64(3), qpr.Total)
	})

	t.Run("fetch by ids", func(t *testing.T) {
		ids := []seq.ID{{MID: 300, RID: 1}, {MID: 100, RID: 1}, {MID: 999, RID: 1}}
		res, err := a.Fetch(t.Context(), ids, true)
		require.NoError(t, err)
		require.Len(t, res, 3)
		require.JSONEq(t, docs[0], string(res[0]))
		require.JSONEq(t, docs[2], string(res[1]))
		require.Empty(t, res[2])
	})
}

func TestEpochAndLifecycle(t *testing.T) {
	base := filepath.Join(t.TempDir(), "frac")

	a := NewActive(base, &frac.Config{}, storage.NewReadLimiter(1, nil), cache.NewConcurrentCache[[]byte](nil, nil), 1, 1)
	level := tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")}

	a.SetEpoch(42)
	snap, release := a.indexes.Snapshot()
	require.Equal(t, uint64(42), snap.info.Epoch)
	release()

	var wg sync.WaitGroup
	wg.Add(1)
	require.NoError(t, a.Append(
		[]byte(`{"level":"error"}`),
		buildMetaBlock(t, []indexer.MetaData{doc(seq.ID{MID: 100, RID: 1}, 17, level)}),
		&wg,
	))
	wg.Wait()

	a.Release() // keeps the docs file for the sealed fraction
	require.FileExists(t, base+consts.DocsFileSuffix)
	require.NoFileExists(t, base+consts.WalFileSuffix)

	a2 := NewActive(base, &frac.Config{}, storage.NewReadLimiter(1, nil), cache.NewConcurrentCache[[]byte](nil, nil), 1, 1)
	a2.Suicide()
	require.NoFileExists(t, base+consts.DocsFileSuffix)
	require.NoFileExists(t, base+consts.WalFileSuffix)
}

func TestReplay(t *testing.T) {
	base := filepath.Join(t.TempDir(), "frac")

	a1 := NewActive(base, &frac.Config{}, storage.NewReadLimiter(1, nil), cache.NewConcurrentCache[[]byte](nil, nil), 2, 1)
	level := tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")}

	var wg sync.WaitGroup
	wg.Add(1)
	require.NoError(t, a1.Append(
		[]byte(`{"level":"error"}`),
		buildMetaBlock(t, []indexer.MetaData{doc(seq.ID{MID: 100, RID: 1}, 17, level)}),
		&wg,
	))
	wg.Add(1)
	require.NoError(t, a1.Append(
		[]byte(`{"level":"warn"}`),
		buildMetaBlock(t, []indexer.MetaData{doc(seq.ID{MID: 200, RID: 1}, 16, level)}),
		&wg,
	))
	wg.Wait()
	stopWithoutRelease(a1)

	a2 := NewActive(base, &frac.Config{}, storage.NewReadLimiter(1, nil), cache.NewConcurrentCache[[]byte](nil, nil), 2, 1)
	defer a2.Release()

	require.Equal(t, uint32(0), a2.info.DocsTotal) // the index is empty until replay
	require.NoError(t, a2.Replay(t.Context()))

	snap, release := a2.indexes.Snapshot()
	defer release()

	require.Len(t, snap.indexes, 2)
	require.Equal(t, uint32(2), snap.info.DocsTotal)
	require.NotZero(t, snap.info.DocsOnDisk)
}

func TestReplaySkipsCorruptedBlocks(t *testing.T) {
	base := filepath.Join(t.TempDir(), "frac")

	a1 := NewActive(base, &frac.Config{}, storage.NewReadLimiter(1, nil), cache.NewConcurrentCache[[]byte](nil, nil), 2, 1)
	level := tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")}

	var wg sync.WaitGroup
	wg.Add(1)
	require.NoError(t, a1.Append(
		[]byte(`{"level":"error"}`),
		buildMetaBlock(t, []indexer.MetaData{doc(seq.ID{MID: 100, RID: 1}, 17, level)}),
		&wg,
	))
	wg.Add(1)
	require.NoError(t, a1.Append(
		[]byte(`{"level":"warn"}`),
		buildMetaBlock(t, []indexer.MetaData{doc(seq.ID{MID: 200, RID: 1}, 16, level)}),
		&wg,
	))
	wg.Wait()
	stopWithoutRelease(a1)

	// corrupt the payload of the first wal entry (file header 5 bytes, blocks 64-aligned)
	wal, err := os.ReadFile(base + consts.WalFileSuffix)
	require.NoError(t, err)
	firstBlock := int(storage.WalBlockAlignment)
	wal[firstBlock+storage.WalBlockHeaderLen+1] ^= 0xFF
	require.NoError(t, os.WriteFile(base+consts.WalFileSuffix, wal, 0o600))

	a2 := NewActive(base, &frac.Config{}, storage.NewReadLimiter(1, nil), cache.NewConcurrentCache[[]byte](nil, nil), 2, 1)
	defer a2.Release()

	require.NoError(t, a2.Replay(t.Context()))

	snap, release := a2.indexes.Snapshot()
	defer release()

	require.Len(t, snap.indexes, 1) // only the second bulk survived
	require.Equal(t, uint32(1), snap.info.DocsTotal)

	// corrupted files are backed up for analysis
	brokenWal := filepath.Join(filepath.Dir(base), consts.BrokenDir, filepath.Base(base)+consts.WalFileSuffix)
	require.FileExists(t, brokenWal)
	require.FileExists(t, filepath.Join(filepath.Dir(base), consts.BrokenDir, filepath.Base(base)+consts.DocsFileSuffix))
}

func TestConcurrentReadsAndWrites(t *testing.T) {
	a := NewActive(filepath.Join(t.TempDir(), "frac"), &frac.Config{}, storage.NewReadLimiter(1, nil), cache.NewConcurrentCache[[]byte](nil, nil), 4, 2)
	defer a.Release()

	const writers = 4
	const docsPerBulk = 50

	var stop atomic.Bool
	var readerWg sync.WaitGroup
	for range 2 {
		readerWg.Add(1)
		go func() {
			defer readerWg.Done()
			for !stop.Load() {
				q, err := parser.ParseSeqQL(``, nil)
				if err != nil {
					t.Error(err)
					return
				}
				params := processor.SearchParams{
					AST:   q.Root,
					From:  0,
					To:    math.MaxUint64,
					Limit: 10,
					Order: seq.DocsOrderDesc,
				}
				qpr, err := a.Search(t.Context(), params)
				if err != nil {
					t.Error(err)
					return
				}
				if len(qpr.IDs) > 0 {
					ids := make([]seq.ID, 0, len(qpr.IDs))
					for _, id := range qpr.IDs {
						ids = append(ids, id.ID)
					}
					if _, err := a.Fetch(t.Context(), ids, true); err != nil {
						t.Error(err)
						return
					}
				}
			}
		}()
	}

	var wg sync.WaitGroup
	for w := range writers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			docs := make([]string, docsPerBulk)
			mids := make([]seq.MID, docsPerBulk)
			for i := range docsPerBulk {
				docs[i] = fmt.Sprintf(`{"level":"error","w":%d,"i":%d}`, w, i)
				mids[i] = seq.MID(1000*w + i)
			}
			var metas []indexer.MetaData
			for i, d := range docs {
				metas = append(metas, doc(seq.ID{MID: mids[i], RID: 1}, uint32(len(d)),
					tokenizer.MetaToken{Key: []byte("level"), Value: []byte("error")}))
			}
			var bulkWg sync.WaitGroup
			bulkWg.Add(1)
			if err := a.Append(buildDocsPayload(t, docs), buildMetaBlock(t, metas), &bulkWg); err != nil {
				t.Error(err)
			}
			bulkWg.Wait()
		}(w)
	}
	wg.Wait()
	a.merger.ForceMergeAll()
	stop.Store(true)
	readerWg.Wait()

	snap, release := a.indexes.Snapshot()
	defer release()
	require.Equal(t, uint32(writers*docsPerBulk), snap.info.DocsTotal)
}
