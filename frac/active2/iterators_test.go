package active2

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/indexer"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/tokenizer"
)

func TestTwoWayMergeStream(t *testing.T) {
	s1 := newSliceStream(1, 3, 5)
	s2 := newSliceStream(2, 4, 6)
	merged := MergeSortedStreams[int]([]OrderedStream[int]{s1, s2}, func(a, b int) int { return a - b })
	var got []int
	for {
		v, ok := merged.Next()
		if !ok {
			break
		}
		got = append(got, v)
	}
	require.Equal(t, []int{1, 2, 3, 4, 5, 6}, got)
}

func TestMergeSortedStreamsSingleAndEmpty(t *testing.T) {
	s := newSliceStream(1, 2)
	require.Equal(t, s, MergeSortedStreams[int]([]OrderedStream[int]{s}, nil))

	empty := MergeSortedStreams[int]([]OrderedStream[int]{newSliceStream[int](), newSliceStream[int]()},
		func(a, b int) int { return a - b })
	_, ok := empty.Next()
	require.False(t, ok)
}

type sliceStream[T any] struct {
	data []T
	i    int
}

func (s *sliceStream[T]) Next() (T, bool) {
	var zero T
	if s.i >= len(s.data) {
		return zero, false
	}
	v := s.data[s.i]
	s.i++
	return v, true
}

func newSliceStream[T any](data ...T) *sliceStream[T] {
	return &sliceStream[T]{data: data}
}

func TestDocStreamAndTokenStream(t *testing.T) {
	metas := []indexer.MetaData{
		doc(seq.ID{MID: 200, RID: 2}, 10, tokenizer.MetaToken{Key: []byte("a"), Value: []byte("x")}),
		doc(seq.ID{MID: 100, RID: 1}, 10, tokenizer.MetaToken{Key: []byte("a"), Value: []byte("x")}),
	}
	idx, err := NewMemIndex(buildMetaBlock(t, metas), 0)
	require.NoError(t, err)
	defer idx.Release()

	var ids []seq.ID
	ds := DocStream{idx: idx}
	for {
		ref, ok := ds.Next()
		if !ok {
			break
		}
		ids = append(ids, ref.id)
	}
	require.Equal(t, []seq.ID{{MID: 200, RID: 2}, {MID: 100, RID: 1}}, ids)

	ts := NewTokenStream(idx, nil)
	var values [][]byte
	var lids [][]uint32
	for {
		ref, ok := ts.Next()
		if !ok {
			break
		}
		values = append(values, slices.Clone(ref.Value()))
		lids = append(lids, ref.LIDs())
	}
	require.Equal(t, [][]byte{{}, []byte("x")}, values)
	require.Equal(t, [][]uint32{{}, {1, 2}}, lids)
}
