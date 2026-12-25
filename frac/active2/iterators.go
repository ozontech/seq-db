package active2

import (
	"bytes"

	"github.com/ozontech/seq-db/seq"
)

// OrderedStream is an iterator over ordered elements.
type OrderedStream[T any] interface {
	Next() (T, bool)
}

// MergeSortedStreams k-way merges sorted streams.
func MergeSortedStreams[T any](src []OrderedStream[T], cmp func(T, T) int) OrderedStream[T] {
	n := len(src)
	if n == 1 {
		return src[0]
	}
	h := n / 2
	src1 := MergeSortedStreams(src[:h], cmp)
	src2 := MergeSortedStreams(src[h:], cmp)
	return NewTwoWayMergeStream(src1, src2, cmp)
}

// TwoWayMergeStream merges two sorted streams.
type TwoWayMergeStream[T any] struct {
	v1, v2     T
	has1, has2 bool
	src1, src2 OrderedStream[T]
	cmp        func(T, T) int
}

func NewTwoWayMergeStream[T any](src1, src2 OrderedStream[T], cmp func(T, T) int) *TwoWayMergeStream[T] {
	r := TwoWayMergeStream[T]{
		src1: src1,
		src2: src2,
		cmp:  cmp,
	}
	r.v1, r.has1 = r.src1.Next()
	r.v2, r.has2 = r.src2.Next()
	return &r
}

func (s *TwoWayMergeStream[T]) Next() (v T, has bool) {
	if s.has1 && s.has2 {
		if s.cmp(s.v1, s.v2) < 0 {
			v = s.v1
			s.v1, s.has1 = s.src1.Next()
		} else {
			v = s.v2
			s.v2, s.has2 = s.src2.Next()
		}
		return v, true
	}
	if s.has1 {
		v = s.v1
		s.v1, s.has1 = s.src1.Next()
		return v, true
	}
	if s.has2 {
		v = s.v2
		s.v2, s.has2 = s.src2.Next()
		return v, true
	}
	return v, false
}

type DocRef struct {
	i   int        // stream index
	id  seq.ID     // document id
	pos seq.DocPos // document position
}

// DocStream iterates over the ids array of a memIndex.
type DocStream struct {
	i      int
	offset int
	idx    *memIndex
}

func (it *DocStream) Next() (v DocRef, has bool) {
	if it.offset < len(it.idx.ids) {
		v.i = it.i
		v.id = it.idx.ids[it.offset]
		v.pos = it.idx.positions[it.offset]
		has = true
		it.offset++
	}
	return v, has
}

// TokenContext is the shared data of the token iterator.
type TokenContext struct {
	idx     *memIndex
	lidsMap []uint32 // old→new LID mapping of the index
}

type TokenRef struct {
	tid     uint32
	fid     uint32
	payload *TokenContext
}

func (i *TokenRef) Field() []byte {
	return i.payload.idx.fields[i.fid]
}

func (i *TokenRef) Value() []byte {
	return i.payload.idx.tokens[i.tid]
}

func (i *TokenRef) LIDs() []uint32 {
	return i.payload.idx.tokenLIDs[i.tid]
}

func (i *TokenRef) lidsMap() []uint32 {
	return i.payload.lidsMap
}

// isAlive reports whether the token has at least one live document after dedup.
func (i *TokenRef) isAlive() bool {
	m := i.lidsMap()
	for _, oldLID := range i.LIDs() {
		if m[oldLID] != 0 {
			return true
		}
	}
	// the reserved _all_ token has no LIDs of its own
	return bytes.Equal(i.Field(), []byte(seq.TokenAll))
}

// TokenStream iterates over the tokens of an index, tracking the field.
type TokenStream struct {
	tid          uint32
	fid          uint32
	fieldLastTID uint32
	payload      TokenContext
}

func NewTokenStream(idx *memIndex, lidsMap []uint32) *TokenStream {
	return &TokenStream{
		fieldLastTID: idx.fieldsTokens[string(idx.fields[0])].count - 1,
		payload: TokenContext{
			idx:     idx,
			lidsMap: lidsMap,
		},
	}
}

func (it *TokenStream) Next() (v TokenRef, has bool) {
	if int(it.tid) < len(it.payload.idx.tokens) {
		v.tid = uint32(it.tid)
		v.fid = uint32(it.fid)
		v.payload = &it.payload
		has = true
		it.tid++

		if it.tid > it.fieldLastTID {
			it.fid++
			if int(it.fid) < len(it.payload.idx.fields) {
				it.fieldLastTID += it.payload.idx.fieldsTokens[string(it.payload.idx.fields[it.fid])].count
			}
		}
	}
	return v, has
}
