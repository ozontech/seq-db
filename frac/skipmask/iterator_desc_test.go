package skipmask

import (
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/cache"
	"github.com/ozontech/seq-db/node"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
)

func TestIteratorDesc(t *testing.T) {
	multipleBlocksSize := MaxLIDsBlockLen*3 + 15
	multipleBlocksLIDs := make([]seq.LID, 0, multipleBlocksSize)
	for i := range multipleBlocksSize {
		multipleBlocksLIDs = append(multipleBlocksLIDs, seq.LID(i+1))
	}

	reversed := make([]uint32, len(multipleBlocksLIDs))
	copy(reversed, lidsToUint32s(multipleBlocksLIDs))
	slices.Reverse(reversed)

	type testCase struct {
		title          string
		minLID, maxLID uint32
		expected       []uint32
	}

	tests := []testCase{
		{
			title:    "ok_without_borders",
			minLID:   0,
			maxLID:   math.MaxUint32,
			expected: reversed,
		},
		{
			title:    "ok_with_borders",
			minLID:   MaxLIDsBlockLen + 11,
			maxLID:   uint32(len(multipleBlocksLIDs) - (MaxLIDsBlockLen + 11)),
			expected: reversed[MaxLIDsBlockLen+11 : len(multipleBlocksLIDs)-(MaxLIDsBlockLen+10)],
		},
		{
			title:    "ok_out_of_borders",
			minLID:   uint32(len(multipleBlocksLIDs) + 100),
			maxLID:   uint32(len(multipleBlocksLIDs) + 200),
			expected: []uint32{},
		},
	}

	for _, tc := range tests {
		t.Run(tc.title, func(t *testing.T) {
			rawSkipMask := MarshalSkipMask(nil, &SkipMaskBinIn{LIDs: multipleBlocksLIDs})
			filePath := filepath.Join(t.TempDir(), "some.skipmask")
			err := os.WriteFile(filePath, rawSkipMask, 0o644)
			require.NoError(t, err)

			loader := NewLoader(openMaskFile(t, filePath), storage.NewReadLimiter(1, nil), cache.NewConcurrentCache[[]BlockHeader](nil, nil), newLIDsCache())

			iterator := (*IteratorDesc)(NewIterator(loader, tc.minLID, tc.maxLID))
			resLIDs := make([]uint32, 0, len(tc.expected))
			for lid := iterator.Next(); !lid.IsNull(); lid = iterator.Next() {
				resLIDs = append(resLIDs, lid.Unpack())
			}
			require.Equal(t, tc.expected, resLIDs)
		})
	}
}

func TestIteratorDescEmpty(t *testing.T) {
	rawSkipMask := MarshalSkipMask(nil, &SkipMaskBinIn{})
	filePath := filepath.Join(t.TempDir(), "empty.skipmask")
	err := os.WriteFile(filePath, rawSkipMask, 0o644)
	require.NoError(t, err)

	loader := NewLoader(openMaskFile(t, filePath), storage.NewReadLimiter(1, nil), cache.NewConcurrentCache[[]BlockHeader](nil, nil), newLIDsCache())
	iterator := (*IteratorDesc)(NewIterator(loader, 0, math.MaxUint32))
	require.True(t, iterator.Next().IsNull())
	require.True(t, iterator.Next().IsNull())
	require.True(t, iterator.NextGeq(node.NewDescLID(1)).IsNull())
}

func TestIteratorDescNextGeq(t *testing.T) {
	type testCase struct {
		title          string
		lids           []seq.LID
		minLID, maxLID uint32
		steps          []iteratorStep
	}

	tests := []testCase{
		{
			title:  "without_borders",
			lids:   contiguousLIDs(),
			minLID: 0,
			maxLID: math.MaxUint32,
			steps: []iteratorStep{
				{read: geqDesc(math.MaxUint32), want: testLIDsCount},
				{read: geqDesc(testLIDsCount), want: testLIDsCount - 1},
				{read: next(), want: testLIDsCount - 2},
				{read: geqDesc(testLIDsCount - 3), want: testLIDsCount - 3},
				{read: geqDesc(MaxLIDsBlockLen*2 + 1), want: MaxLIDsBlockLen*2 + 1},
				{read: geqDesc(MaxLIDsBlockLen*2 + 50), want: MaxLIDsBlockLen * 2},
				{read: geqDesc(MaxLIDsBlockLen + 1), want: MaxLIDsBlockLen + 1},
				{read: geqDesc(1), want: 1},
				{read: geqDesc(0), isNil: true},
				{read: geqDesc(testLIDsCount), isNil: true},
			},
		},
		{
			title:  "with_borders",
			lids:   contiguousLIDs(),
			minLID: MaxLIDsBlockLen + 5,
			maxLID: MaxLIDsBlockLen*2 + 10,
			steps: []iteratorStep{
				{read: geqDesc(testLIDsCount), want: MaxLIDsBlockLen*2 + 10},
				{read: geqDesc(MaxLIDsBlockLen + 5), want: MaxLIDsBlockLen + 5},
				{read: geqDesc(MaxLIDsBlockLen + 4), isNil: true},
				{read: geqDesc(math.MaxUint32), isNil: true},
			},
		},
		{
			title:  "sparse_lids",
			lids:   sparseLIDs(),
			minLID: 0,
			maxLID: math.MaxUint32,
			steps: []iteratorStep{
				{read: geqDesc(math.MaxUint32), want: 3*testLIDsCount - 2},
				{read: geqDesc(3*testLIDsCount - 4), want: 3*testLIDsCount - 5},
				{read: geqDesc(3*MaxLIDsBlockLen + 1), want: 3*MaxLIDsBlockLen + 1},
				{read: geqDesc(3 * MaxLIDsBlockLen), want: 3*MaxLIDsBlockLen - 2},
				{read: geqDesc(0), isNil: true},
			},
		},
		{
			title:  "sparse_lids_jump_to_first_block",
			lids:   sparseLIDs(),
			minLID: 0,
			maxLID: math.MaxUint32,
			steps: []iteratorStep{
				{read: geqDesc(14), want: 13},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.title, func(t *testing.T) {
			loader := newTestLoader(t, tc.lids)
			it := (*IteratorDesc)(NewIterator(loader, tc.minLID, tc.maxLID))
			for i, s := range tc.steps {
				got := s.read(it)
				if s.isNil {
					require.True(t, got.IsNull(), "step %d: want null, got %d", i, got.Unpack())
					continue
				}
				require.False(t, got.IsNull(), "step %d: want %d, got null", i, s.want)
				require.Equal(t, s.want, got.Unpack(), "step %d", i)
			}
		})
	}
}

func geqDesc(target uint32) func(node.Node) node.LID {
	return func(it node.Node) node.LID { return it.NextGeq(node.NewDescLID(target)) }
}

func TestBatchedIteratorDesc(t *testing.T) {
	all := lidsToUint32s(contiguousLIDs())

	tests := []struct {
		title          string
		minLID, maxLID uint32
	}{
		{title: "without_borders", minLID: 0, maxLID: math.MaxUint32},
		{title: "with_borders", minLID: MaxLIDsBlockLen + 5, maxLID: MaxLIDsBlockLen*2 + 10},
		{title: "out_of_borders", minLID: testLIDsCount + 100, maxLID: testLIDsCount + 200},
	}

	for _, tc := range tests {
		t.Run(tc.title, func(t *testing.T) {
			it := NewBatchedIteratorDesc(newTestLoader(t, contiguousLIDs()), tc.minLID, tc.maxLID)

			var (
				got     []uint32
				batches int
			)
			for batch := it.NextBatch(); !batch.IsEmpty(); batch = it.NextBatch() {
				got = append(got, batchToLIDs(batch)...)
				batches++
			}

			expected := expectedBatchesDesc(all, tc.minLID, tc.maxLID)
			require.Equal(t, flattenBatches(expected), got)
			require.Equal(t, len(expected), batches)
			require.True(t, it.NextBatch().IsEmpty())
		})
	}
}

func TestBatchedIteratorDescEmpty(t *testing.T) {
	it := NewBatchedIteratorDesc(newTestLoader(t, nil), 0, math.MaxUint32)
	require.True(t, it.NextBatch().IsEmpty())
	require.True(t, it.NextBatch().IsEmpty())
	require.True(t, it.NextBatchGeq(node.NewDescLID(1)).IsEmpty())
}

func TestBatchedIteratorDescNextGeq(t *testing.T) {
	type testCase struct {
		title          string
		lids           []seq.LID
		minLID, maxLID uint32
		targets        []uint32
	}

	tests := []testCase{
		{
			title:   "without_borders",
			lids:    contiguousLIDs(),
			maxLID:  math.MaxUint32,
			targets: []uint32{math.MaxUint32, testLIDsCount, 2*MaxLIDsBlockLen + 50, MaxLIDsBlockLen + 1, 1, 0, math.MaxUint32},
		},
		{
			title:   "with_borders",
			lids:    contiguousLIDs(),
			minLID:  MaxLIDsBlockLen + 5,
			maxLID:  MaxLIDsBlockLen*2 + 10,
			targets: []uint32{testLIDsCount, MaxLIDsBlockLen + 5, MaxLIDsBlockLen + 4, math.MaxUint32},
		},
		{
			title:   "sparse_lids",
			lids:    sparseLIDs(),
			maxLID:  math.MaxUint32,
			targets: []uint32{math.MaxUint32, 3*testLIDsCount - 4, 3*MaxLIDsBlockLen + 1, 3 * MaxLIDsBlockLen, 0},
		},
	}

	for _, tc := range tests {
		t.Run(tc.title, func(t *testing.T) {
			all := lidsToUint32s(tc.lids)
			it := NewBatchedIteratorDesc(newTestLoader(t, tc.lids), tc.minLID, tc.maxLID)
			cursor := &descBlockCursor{all: all, next: (len(all) + MaxLIDsBlockLen - 1) / MaxLIDsBlockLen}

			for i, target := range tc.targets {
				expected := cursor.nextBatch(target, tc.minLID, tc.maxLID)
				batch := it.NextBatchGeq(node.NewDescLID(target))

				if expected == nil {
					require.True(t, batch.IsEmpty(), "step %d: target=%d, want empty batch", i, target)
					continue
				}
				require.Equal(t, expected, batchToLIDs(batch), "step %d: target=%d", i, target)
			}
		})
	}
}

type descBlockCursor struct {
	all  []uint32
	next int
}

func (c *descBlockCursor) nextBatch(target, minLID, maxLID uint32) []uint32 {
	for b := c.next - 1; b >= 0; b-- {
		block := blockOfLIDs(c.all, b)
		if block[0] > min(target, maxLID) {
			continue
		}
		c.next = b
		if block[len(block)-1] < minLID {
			return nil
		}

		expected := []uint32{}
		for _, lid := range block {
			if lid <= min(target, maxLID) && lid >= minLID {
				expected = append(expected, lid)
			}
		}
		return expected
	}
	return nil
}

func expectedBatchesDesc(all []uint32, minLID, maxLID uint32) (batches [][]uint32) {
	for b := (len(all) - 1) / MaxLIDsBlockLen; b >= 0; b-- {
		var expected []uint32
		for _, lid := range blockOfLIDs(all, b) {
			if lid >= minLID && lid <= maxLID {
				expected = append(expected, lid)
			}
		}
		if len(expected) > 0 {
			batches = append(batches, expected)
		}
	}
	return batches
}
