package skipmask

import (
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/cache"
	"github.com/ozontech/seq-db/node"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
)

func TestIteratorAsc(t *testing.T) {
	multipleBlocksSize := MaxLIDsBlockLen*3 + 15
	multipleBlocksLIDs := make([]seq.LID, 0, multipleBlocksSize)
	for i := range multipleBlocksSize {
		multipleBlocksLIDs = append(multipleBlocksLIDs, seq.LID(i+1))
	}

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
			expected: lidsToUint32s(multipleBlocksLIDs),
		},
		{
			title:    "ok_with_borders",
			minLID:   MaxLIDsBlockLen + 11,
			maxLID:   uint32(len(multipleBlocksLIDs) - (MaxLIDsBlockLen + 11)),
			expected: lidsToUint32s(multipleBlocksLIDs[MaxLIDsBlockLen+10 : len(multipleBlocksLIDs)-(MaxLIDsBlockLen+11)]),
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

			loader := NewLoader(
				openMaskFile(t, filePath),
				storage.NewReadLimiter(1, nil),
				cache.NewConcurrentCache[[]BlockHeader](nil, nil),
				newLIDsCache(),
			)

			iterator := (*IteratorAsc)(NewIterator(loader, tc.minLID, tc.maxLID))
			resLIDs := make([]uint32, 0, len(tc.expected))
			for lid := iterator.Next(); !lid.IsNull(); lid = iterator.Next() {
				resLIDs = append(resLIDs, lid.Unpack())
			}
			require.Equal(t, tc.expected, resLIDs)
		})
	}
}

func TestIteratorAscEmpty(t *testing.T) {
	rawSkipMask := MarshalSkipMask(nil, &SkipMaskBinIn{})
	filePath := filepath.Join(t.TempDir(), "empty.skipmask")
	err := os.WriteFile(filePath, rawSkipMask, 0o644)
	require.NoError(t, err)

	loader := NewLoader(
		openMaskFile(t, filePath),
		storage.NewReadLimiter(1, nil),
		cache.NewConcurrentCache[[]BlockHeader](nil, nil),
		newLIDsCache(),
	)
	iterator := (*IteratorAsc)(NewIterator(loader, 0, math.MaxUint32))
	require.True(t, iterator.Next().IsNull())
	require.True(t, iterator.Next().IsNull())
	require.True(t, iterator.NextGeq(node.NewAscLID(1)).IsNull())
}

func TestIteratorAscNextGeq(t *testing.T) {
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
				{read: geq(0), want: 1},
				{read: geq(1), want: 2},
				{read: next(), want: 3},
				{read: geq(3), want: 4},
				{read: geq(MaxLIDsBlockLen + 6), want: MaxLIDsBlockLen + 6},
				{read: geq(MaxLIDsBlockLen), want: MaxLIDsBlockLen + 7},
				{read: geq(MaxLIDsBlockLen*3 + 1), want: MaxLIDsBlockLen*3 + 1},
				{read: geq(testLIDsCount), want: testLIDsCount},
				{read: geq(testLIDsCount + 1), isNil: true},
				{read: geq(0), isNil: true},
			},
		},
		{
			title:  "with_borders",
			lids:   contiguousLIDs(),
			minLID: MaxLIDsBlockLen + 5,
			maxLID: MaxLIDsBlockLen*2 + 10,
			steps: []iteratorStep{
				{read: geq(5), want: MaxLIDsBlockLen + 5},
				{read: geq(MaxLIDsBlockLen + 5), want: MaxLIDsBlockLen + 6},
				{read: geq(MaxLIDsBlockLen*2 + 5), want: MaxLIDsBlockLen*2 + 5},
				{read: geq(MaxLIDsBlockLen*2 + 11), isNil: true},
				{read: geq(0), isNil: true},
			},
		},
		{
			title:  "sparse_lids",
			lids:   sparseLIDs(),
			minLID: 0,
			maxLID: math.MaxUint32,
			steps: []iteratorStep{
				{read: geq(2), want: 4},
				{read: geq(6), want: 7},
				{read: next(), want: 10},
				{read: geq(3 * MaxLIDsBlockLen), want: 3*MaxLIDsBlockLen + 1},
				{read: geq(3*testLIDsCount - 2), want: 3*testLIDsCount - 2},
				{read: geq(3 * testLIDsCount), isNil: true},
			},
		},
		{
			title:  "sparse_lids_jump_to_last_block",
			lids:   sparseLIDs(),
			minLID: 0,
			maxLID: math.MaxUint32,
			steps: []iteratorStep{
				{read: geq(3*testLIDsCount - 10), want: 3*testLIDsCount - 8},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.title, func(t *testing.T) {
			loader := newTestLoader(t, tc.lids)
			it := (*IteratorAsc)(NewIterator(loader, tc.minLID, tc.maxLID))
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

const testLIDsCount = MaxLIDsBlockLen*3 + 15

type iteratorStep struct {
	read  func(node.Node) node.LID
	want  uint32
	isNil bool
}

func geq(target uint32) func(node.Node) node.LID {
	return func(it node.Node) node.LID { return it.NextGeq(node.NewAscLID(target)) }
}

func next() func(node.Node) node.LID {
	return func(it node.Node) node.LID { return it.Next() }
}

func contiguousLIDs() []seq.LID {
	lids := make([]seq.LID, testLIDsCount)
	for i := range lids {
		lids[i] = seq.LID(i + 1)
	}
	return lids
}

func sparseLIDs() []seq.LID {
	lids := make([]seq.LID, testLIDsCount)
	for i := range lids {
		lids[i] = seq.LID(3*i + 1)
	}
	return lids
}

func newTestLoader(t *testing.T, lids []seq.LID) *Loader {
	t.Helper()

	rawSkipMask := MarshalSkipMask(nil, &SkipMaskBinIn{LIDs: lids})
	filePath := filepath.Join(t.TempDir(), "some.skipmask")
	require.NoError(t, os.WriteFile(filePath, rawSkipMask, 0o644))

	return NewLoader(
		openMaskFile(t, filePath),
		storage.NewReadLimiter(1, nil),
		cache.NewConcurrentCache[[]BlockHeader](nil, nil),
		newLIDsCache(),
	)
}

func TestBatchedIteratorAsc(t *testing.T) {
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
			it := NewBatchedIteratorAsc(newTestLoader(t, contiguousLIDs()), tc.minLID, tc.maxLID)

			var (
				got     []uint32
				batches int
			)
			for batch := it.NextBatch(); !batch.IsEmpty(); batch = it.NextBatch() {
				got = append(got, batchToLIDs(batch)...)
				batches++
			}

			expected := expectedBatchesAsc(all, tc.minLID, tc.maxLID)
			require.Equal(t, flattenBatches(expected), got)
			require.Equal(t, len(expected), batches)
			require.True(t, it.NextBatch().IsEmpty())
		})
	}
}

func TestBatchedIteratorAscEmpty(t *testing.T) {
	it := NewBatchedIteratorAsc(newTestLoader(t, nil), 0, math.MaxUint32)
	require.True(t, it.NextBatch().IsEmpty())
	require.True(t, it.NextBatch().IsEmpty())
	require.True(t, it.NextBatchGeq(node.NewAscLID(1)).IsEmpty())
}

func TestBatchedIteratorAscNextGeq(t *testing.T) {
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
			targets: []uint32{0, 1500, 2500, 3*MaxLIDsBlockLen + 1, testLIDsCount, testLIDsCount + 1, 0},
		},
		{
			title:   "with_borders",
			lids:    contiguousLIDs(),
			minLID:  MaxLIDsBlockLen + 5,
			maxLID:  MaxLIDsBlockLen*2 + 10,
			targets: []uint32{0, MaxLIDsBlockLen + 5, MaxLIDsBlockLen*2 + 5, MaxLIDsBlockLen*2 + 11, 0},
		},
		{
			title:   "sparse_lids",
			lids:    sparseLIDs(),
			maxLID:  math.MaxUint32,
			targets: []uint32{2, 6, 3 * MaxLIDsBlockLen, 3*testLIDsCount - 2, 3 * testLIDsCount},
		},
	}

	for _, tc := range tests {
		t.Run(tc.title, func(t *testing.T) {
			it := NewBatchedIteratorAsc(newTestLoader(t, tc.lids), tc.minLID, tc.maxLID)
			cursor := &ascBlockCursor{all: lidsToUint32s(tc.lids)}

			for i, target := range tc.targets {
				expected := cursor.nextBatch(target, tc.minLID, tc.maxLID)
				batch := it.NextBatchGeq(node.NewAscLID(target))

				if expected == nil {
					require.True(t, batch.IsEmpty(), "step %d: target=%d, want empty batch", i, target)
					continue
				}
				require.Equal(t, expected, batchToLIDs(batch), "step %d: target=%d", i, target)
			}
		})
	}
}

type ascBlockCursor struct {
	all  []uint32
	next int
}

func (c *ascBlockCursor) nextBatch(target, minLID, maxLID uint32) []uint32 {
	for b := c.next; b*MaxLIDsBlockLen < len(c.all); b++ {
		block := blockOfLIDs(c.all, b)
		if block[len(block)-1] < max(target, minLID) {
			continue
		}
		c.next = b + 1
		if block[0] > maxLID {
			return nil
		}

		expected := []uint32{}
		for _, lid := range block {
			if lid >= max(target, minLID) && lid <= maxLID {
				expected = append(expected, lid)
			}
		}
		return expected
	}
	return nil
}

func expectedBatchesAsc(all []uint32, minLID, maxLID uint32) (batches [][]uint32) {
	for b := 0; b*MaxLIDsBlockLen < len(all); b++ {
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

func blockOfLIDs(all []uint32, b int) []uint32 {
	return all[b*MaxLIDsBlockLen : min((b+1)*MaxLIDsBlockLen, len(all))]
}

func batchToLIDs(batch node.LIDBatch) []uint32 {
	lids := make([]uint32, 0, batch.Len())
	it := batch.Iter()
	for lid, ok := it.Next(); ok; lid, ok = it.Next() {
		lids = append(lids, lid)
	}
	return lids
}

func flattenBatches(batches [][]uint32) []uint32 {
	var lids []uint32
	for _, batch := range batches {
		lids = append(lids, batch...)
	}
	return lids
}
