package skipmask

import (
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/cache"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
)

func openMaskFile(t *testing.T, path string) *os.File {
	t.Helper()

	file, err := os.Open(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, file.Close()) })

	return file
}

type countingFile struct {
	*memFile
	reads int
}

func (f *countingFile) ReadAt(p []byte, off int64) (int, error) {
	f.reads++
	return f.memFile.ReadAt(p, off)
}

func newLIDsCache() *cache.ConcurrentCache[[]uint32] {
	return cache.NewConcurrentCache[[]uint32](nil, nil)
}

func TestLoader(t *testing.T) {
	multipleBlocksSize := MaxLIDsBlockLen*3 + 15
	multipleBlocksLIDs := make([]seq.LID, 0, multipleBlocksSize)
	for i := range multipleBlocksSize {
		multipleBlocksLIDs = append(multipleBlocksLIDs, seq.LID(i))
	}

	rawSkipMask := MarshalSkipMask(nil, &SkipMaskBinIn{LIDs: multipleBlocksLIDs})
	filePath := filepath.Join(t.TempDir(), "some.skipmask")
	err := os.WriteFile(filePath, rawSkipMask, 0o644)
	require.NoError(t, err)

	loader := NewLoader(openMaskFile(t, filePath), storage.NewReadLimiter(1, nil), cache.NewConcurrentCache[[]BlockHeader](nil, nil), newLIDsCache())

	// test load to []uint32
	resLIDs := make([]uint32, 0, len(multipleBlocksLIDs))
	const numberOfBlocks = 4
	for i := range numberOfBlocks {
		block, err := loader.GetBlock(i)
		require.NoError(t, err)
		resLIDs = append(resLIDs, block...)
	}
	require.Equal(t, lidsToUint32s(multipleBlocksLIDs), resLIDs)

	_, err = loader.GetBlock(numberOfBlocks)
	require.Error(t, err)

	// test load to bitmap
	bitmap := roaring.New()
	err = loader.LoadToBitmap(bitmap, 0, math.MaxUint32)
	require.NoError(t, err)
	require.Equal(t, lidsToUint32s(multipleBlocksLIDs), bitmap.ToArray())
}

func TestLoaderCachesBlocks(t *testing.T) {
	lids := make([]seq.LID, 0, MaxLIDsBlockLen+1)
	for i := range MaxLIDsBlockLen + 1 {
		lids = append(lids, seq.LID(i))
	}
	payload := MarshalSkipMask(nil, &SkipMaskBinIn{LIDs: lids})

	file := &countingFile{memFile: newMemFile("seq-db-test.skipmask", payload)}
	headersCache := cache.NewConcurrentCache[[]BlockHeader](nil, nil)
	lidsCache := newLIDsCache()

	block, err := NewLoader(file, storage.NewReadLimiter(1, nil), headersCache, lidsCache).GetBlock(1)
	require.NoError(t, err)
	require.Equal(t, lidsToUint32s(lids[MaxLIDsBlockLen:]), block)
	reads := file.reads
	require.Positive(t, reads)

	cached, err := NewLoader(file, storage.NewReadLimiter(1, nil), headersCache, lidsCache).GetBlock(1)
	require.NoError(t, err)
	require.Equal(t, block, cached)
	require.Equal(t, reads, file.reads, "a block must be read from the file only once")
}

func TestLoaderCachesHeaders(t *testing.T) {
	payload := MarshalSkipMask(nil, &SkipMaskBinIn{LIDs: []seq.LID{1, 2, 3}})
	file := &countingFile{memFile: newMemFile("seq-db-test.skipmask", payload)}
	headersCache := cache.NewConcurrentCache[[]BlockHeader](nil, nil)

	_, err := NewLoader(file, storage.NewReadLimiter(1, nil), headersCache, newLIDsCache()).GetHeaders()
	require.NoError(t, err)
	reads := file.reads
	require.Positive(t, reads)

	_, err = NewLoader(file, storage.NewReadLimiter(1, nil), headersCache, newLIDsCache()).GetHeaders()
	require.NoError(t, err)
	require.Equal(t, reads, file.reads, "headers must be cached")
}

func TestLoaderGetHeadersCorruptFile(t *testing.T) {
	valid := MarshalSkipMask(nil, &SkipMaskBinIn{LIDs: []seq.LID{1}})

	tests := []struct {
		name string
		data []byte
	}{
		{
			name: "invalid_version",
			data: append([]byte{0xff}, valid[1:]...),
		},
		{
			name: "truncated_header",
			data: valid[:5],
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			filePath := filepath.Join(t.TempDir(), "corrupt.skipmask")
			require.NoError(t, os.WriteFile(filePath, tc.data, 0o644))

			loader := NewLoader(openMaskFile(t, filePath), storage.NewReadLimiter(1, nil), cache.NewConcurrentCache[[]BlockHeader](nil, nil), newLIDsCache())
			_, err := loader.GetHeaders()
			require.Error(t, err)
		})
	}
}
