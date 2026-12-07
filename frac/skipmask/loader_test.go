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
)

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

	loader := NewLoader(filePath, cache.NewConcurrentCache[[]BlockHeader](nil, nil))

	// test load to []uint32
	resLIDs := make([]uint32, 0, len(multipleBlocksLIDs))
	const numberOfBlocks = 4
	for i := range numberOfBlocks {
		err := loader.LoadBlock(i, func(lid uint32) {
			resLIDs = append(resLIDs, lid)
		})
		require.NoError(t, err)
	}
	require.Equal(t, lidsToUint32s(multipleBlocksLIDs), resLIDs)
	require.NoError(t, loader.Release())

	// test load to bitmap
	bitmap := roaring.New()
	err = loader.LoadToBitmap(bitmap, 0, math.MaxUint32)
	require.NoError(t, err)
	require.Equal(t, lidsToUint32s(multipleBlocksLIDs), bitmap.ToArray())
}

func TestLoaderReleasesFileOnHeadersError(t *testing.T) {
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

			loader := NewLoader(filePath, cache.NewConcurrentCache[[]BlockHeader](nil, nil))
			_, err := loader.GetHeaders()
			require.Error(t, err)
			require.Nil(t, loader.file)
		})
	}
}
