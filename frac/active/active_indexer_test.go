package active_test

import (
	"encoding/binary"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/RoaringBitmap/roaring/v2"

	"github.com/ozontech/seq-db/cache"
	"github.com/ozontech/seq-db/config"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/active"
	"github.com/ozontech/seq-db/indexer"

	"github.com/ozontech/seq-db/metric/stopwatch"
	"github.com/ozontech/seq-db/node"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
	"github.com/ozontech/seq-db/tokenizer"
)

func getTestProcessor() *indexer.Processor {
	mapping := seq.Mapping{
		"clientip": seq.NewSingleType(seq.TokenizerTypeKeyword, "clientip", 1024),
		"request":  seq.NewSingleType(seq.TokenizerTypeText, "request", 1024),
		"status":   seq.NewSingleType(seq.TokenizerTypeKeyword, "status", 1024),
		"size":     seq.NewSingleType(seq.TokenizerTypeKeyword, "size", 1024),
	}

	tokenizers := map[seq.TokenizerType]tokenizer.Tokenizer{
		seq.TokenizerTypeText:    tokenizer.NewTextTokenizer(1024, false, true, 8192),
		seq.TokenizerTypeKeyword: tokenizer.NewKeywordTokenizer(1024, false, true),
		seq.TokenizerTypePath:    tokenizer.NewPathTokenizer(1024, false, true),
		seq.TokenizerTypeExists:  tokenizer.NewExistsTokenizer(),
	}

	return indexer.NewProcessor(mapping, tokenizers, 0, 0, config.DocIDModeTsAndRand)
}

type testSkipMaskProvider struct{}

func (testSkipMaskProvider) GetIDsIteratorByFrac(string, uint32, uint32, bool) (node.Node, bool, func() error, error) {
	return nil, false, nil, nil
}

func (testSkipMaskProvider) GetIDsBitmapByFrac(string, uint32, uint32) (*roaring.Bitmap, error) {
	return nil, nil
}

func (testSkipMaskProvider) RemoveFrac(string) {}

func TestIndexerDuplicateIDWithinBulk(t *testing.T) {
	idx, stop := active.NewActiveIndexer(1, 1)
	defer stop()

	fr := active.NewActive(
		filepath.Join(t.TempDir(), "test"),
		idx,
		storage.NewReadLimiter(1, nil),
		cache.NewConcurrentCache[[]byte](nil, nil),
		&frac.Config{},
		testSkipMaskProvider{},
	)
	defer fr.Release()

	processor := getTestProcessor()
	docs := [][]byte{
		[]byte(`{"status":"200","request":"first"}`),
		[]byte(`{"status":"500","request":"second with the same id"}`),
		[]byte(`{"status":"404","request":"third"}`),
	}

	var metas []indexer.MetaData
	for _, doc := range docs {
		_, docMetas, err := processor.ProcessDoc(doc, time.Now())
		require.NoError(t, err)
		for _, m := range docMetas {
			m.Tokens = slices.Clone(m.Tokens)
			metas = append(metas, m)
		}
	}
	metas[1].ID = metas[0].ID

	var raw []byte
	for _, m := range metas {
		lenPos := len(raw)
		raw = append(raw, 0, 0, 0, 0)
		raw = m.MarshalTo(raw)
		binary.LittleEndian.PutUint32(raw[lenPos:], uint32(len(raw)-lenPos-4))
	}

	wg := sync.WaitGroup{}
	wg.Add(1)
	idx.Index(fr, storage.CompressWalBlock(raw, nil, 3), &wg, stopwatch.New())
	wg.Wait()

	assert.Equal(t, uint32(2), fr.Info().DocsTotal)
	assert.Equal(t, fr.Info().DocsTotal, fr.MIDs.Len()-1)
	assert.Len(t, fr.GetAllDocuments(), int(fr.Info().DocsTotal))
}
