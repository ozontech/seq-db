package fracmanager

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/processor"
	"github.com/ozontech/seq-db/parser"
	"github.com/ozontech/seq-db/seq"
)

type testSkipper struct {
	skip map[uint64]bool

	mu      sync.Mutex
	checked []uint64
}

func (s *testSkipper) Plan(*parser.ASTNode) SkipPlan {
	return s
}

func (s *testSkipper) Check(epoch uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.checked = append(s.checked, epoch)
	return s.skip[epoch]
}

func newFakeEpochFrac(epoch uint64, from, to seq.MID, qpr *seq.QPR) *testFakeFrac {
	f := newFakeFrac(from, to, qpr)
	f.info.Epoch = epoch
	return f
}

func TestSearcher_SkipIndex(t *testing.T) {
	skipper := &testSkipper{skip: map[uint64]bool{1: true}}
	searcher := NewSearcher(4, SearcherCfg{Skipper: skipper})

	frac1 := newFakeEpochFrac(1, 0, 10, newFakeQPR(5))
	frac2 := newFakeEpochFrac(2, 11, 20, newFakeQPR(15))

	params := processor.SearchParams{
		AST:   &parser.ASTNode{},
		AggQ:  []processor.AggQuery{{}},
		From:  0,
		To:    100,
		Limit: 10,
	}

	qpr, err := searcher.SearchDocs(context.Background(), []frac.Fraction{frac1, frac2}, params, nil)
	require.NoError(t, err)

	assertQPR(t, []int{15}, qpr.IDs)
	assert.Len(t, qpr.Aggs, 1)
	assert.Equal(t, 0, frac1.searchesCount)
	assert.Equal(t, 1, frac2.searchesCount)
}

func TestSearcher_SkipIndexChecksEpochOnce(t *testing.T) {
	skipper := &testSkipper{skip: map[uint64]bool{1: true}}
	searcher := NewSearcher(4, SearcherCfg{FractionsPerIteration: 1, Skipper: skipper})

	frac1 := newFakeEpochFrac(1, 0, 10, newFakeQPR(5))
	frac2 := newFakeEpochFrac(1, 11, 20, newFakeQPR(15))
	frac3 := newFakeEpochFrac(2, 21, 30, newFakeQPR(25))

	params := processor.SearchParams{AST: &parser.ASTNode{}, From: 0, To: 100, Limit: 10}

	qpr, err := searcher.SearchDocs(context.Background(), []frac.Fraction{frac1, frac2, frac3}, params, nil)
	require.NoError(t, err)

	assertQPR(t, []int{25}, qpr.IDs)
	assert.ElementsMatch(t, []uint64{1, 2}, skipper.checked)
}
