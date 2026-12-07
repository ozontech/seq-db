package skipmask

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/seq"
)

func TestMarshalUnMarshalSkipMask(t *testing.T) {
	test := func(df SkipMaskBinIn) {
		t.Helper()

		rawSkipMask := MarshalSkipMask(nil, &df)
		var out SkipMaskBinOut
		tail, err := UnmarshalSkipMask(&out, rawSkipMask)
		require.NoError(t, err)
		require.Equal(t, 0, len(tail))
		assert.Equal(t, lidsToUint32s(df.LIDs), out.LIDs)
	}

	test(SkipMaskBinIn{LIDs: []seq.LID{0, 1, 2, 3}})
	test(SkipMaskBinIn{LIDs: []seq.LID{10, 15, 22, 18, 105, 1010}})
	test(SkipMaskBinIn{LIDs: []seq.LID{11}})

	multipleBlocksSize := MaxLIDsBlockLen*3 + 15
	multipleBlocksLIDs := make([]seq.LID, 0, multipleBlocksSize)
	for i := range multipleBlocksSize {
		multipleBlocksLIDs = append(multipleBlocksLIDs, seq.LID(i))
	}
	test(SkipMaskBinIn{LIDs: multipleBlocksLIDs})
}

func TestMarshalUnmarshalEmptySkipMask(t *testing.T) {
	rawSkipMask := MarshalSkipMask(nil, &SkipMaskBinIn{})
	require.Len(t, rawSkipMask, 5)

	var out SkipMaskBinOut
	tail, err := UnmarshalSkipMask(&out, rawSkipMask)
	require.NoError(t, err)
	require.Empty(t, tail)
	require.Empty(t, out.LIDs)
}

func TestUnmarshalSkipMaskRejectsTruncatedInput(t *testing.T) {
	rawSkipMask := MarshalSkipMask(nil, &SkipMaskBinIn{})
	for length := range minSkipMaskBytesLen {
		var out SkipMaskBinOut
		_, err := UnmarshalSkipMask(&out, rawSkipMask[:length])
		require.Error(t, err, "length: %d", length)
	}
}

func lidsToUint32s(in []seq.LID) []uint32 {
	out := make([]uint32, 0, len(in))
	for _, i := range in {
		out = append(out, uint32(i))
	}
	return out
}
