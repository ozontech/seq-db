package seq

import (
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/consts"
)

func assertAggsEqual(t *testing.T, actual, expected []AggregatableSamples) {
	t.Helper()
	require.Equal(t, len(expected), len(actual))
	for i := range actual {
		require.Equal(t, aggRows(expected[i]), aggRows(actual[i]), "agg %d rows", i)
		for slot := range expected[i].Values {
			require.Equal(t, expected[i].Values[slot].ValuesPoolSlice(), actual[i].Values[slot].ValuesPoolSlice(), "agg %d slot %d values pool", i, slot)
		}
		require.Equal(t, expected[i].NotExists, actual[i].NotExists, "agg %d not exists", i)
	}
}

func columnRows(col Column[int64]) int {
	if col == nil {
		return 0
	}
	return col.Len()
}

func totalsValues(col Column[int64]) []int64 {
	if col == nil {
		return nil
	}
	values := make([]int64, 0, col.Len())
	it := col.NewIter()
	for it.Next() {
		values = append(values, it.Value())
	}
	return values
}

func sumsValues(col Column[float64]) []float64 {
	values := make([]float64, 0, col.Len())
	it := col.NewIter()
	for it.Next() {
		values = append(values, it.Value())
	}
	return values
}

func quantilesValues(col Column[[]float64]) [][]float64 {
	values := make([][]float64, 0, col.Len())
	it := col.NewIter()
	for it.Next() {
		values = append(values, it.Value())
	}
	return values
}

func uniqueIDsValues(col Column[[]uint32]) [][]uint32 {
	values := make([][]uint32, 0, col.Len())
	it := col.NewIter()
	for it.Next() {
		values = append(values, it.Value())
	}
	return values
}

func bucketNames(buckets []AggregationBucket) []string {
	names := make([]string, len(buckets))
	for i := range buckets {
		names[i] = buckets[i].Name
	}
	return names
}

func bucketKeys(buckets []AggregationBucket) [][]string {
	keys := make([][]string, len(buckets))
	for i := range buckets {
		keys[i] = buckets[i].Keys
	}
	return keys
}

func midValues(col Column[int64]) []MID {
	if col == nil {
		return nil
	}
	values := make([]MID, 0, col.Len())
	it := col.NewIter()
	for it.Next() {
		values = append(values, MID(it.Value()))
	}
	return values
}

type testAggRow struct {
	tokens    []string
	mid       MID
	total     int64
	notExists int64
	sum       float64
	min       float64
	max       float64
	samples   []float64
	uniqueIDs []uint32
}

func testAgg(fn AggFunc, rows ...testAggRow) AggregatableSamples {
	tokenCnt := 0
	for _, row := range rows {
		tokenCnt = max(tokenCnt, len(row.tokens))
	}
	agg := NewAggregatableSamples(fn, tokenCnt, len(rows))
	for _, row := range rows {
		for i, token := range row.tokens {
			agg.Tokens[i].Append([]byte(token))
		}
		agg.appendMID(row.mid)
		switch fn {
		case AggFuncCount:
			agg.Values[0].Totals.Append(row.total)
		case AggFuncSum, AggFuncMin, AggFuncMax, AggFuncAvg:
			agg.Values[0].Totals.Append(row.total)
			agg.Values[0].NotExists.Append(row.notExists)
			agg.Values[0].Sums.Append(row.sum)
			agg.Values[0].Mins.Append(row.min)
			agg.Values[0].Maxs.Append(row.max)
		case AggFuncQuantile:
			agg.Values[0].Totals.Append(row.total)
			agg.Values[0].NotExists.Append(row.notExists)
			agg.Values[0].Sums.Append(row.sum)
			agg.Values[0].Mins.Append(row.min)
			agg.Values[0].Maxs.Append(row.max)
			agg.Values[0].Quantiles.Append(row.samples)
		case AggFuncUniqueCount:
			agg.Values[0].Totals.Append(row.total)
			agg.Values[0].NotExists.Append(row.notExists)
			agg.Values[0].UniqueIDs.Append(row.uniqueIDs)
		case AggFuncUnique:
		}
	}
	return *agg
}

func aggRows(agg AggregatableSamples) []testAggRow {
	rows := make([]testAggRow, 0, agg.Count())
	iters := make([]Iter[[]byte], len(agg.Tokens))
	for i := range iters {
		iters[i] = agg.Tokens[i].NewIter()
	}
	var mids Iter[int64]
	if agg.MIDs != nil {
		mids = agg.MIDs.NewIter()
		mids.Next()
	}
	bins := agg.Values[0].NewAggBinIter()
	bins.Next()
	for idx := 0; idx < agg.Count(); idx++ {
		next := true
		for i := range iters {
			next = iters[i].Next() && next
		}
		if !next {
			break
		}
		item := testAggRow{mid: MID(consts.DummyMID)}
		if mids != nil {
			item.mid = MID(mids.Value())
			mids.Next()
		}
		for i := range iters {
			item.tokens = append(item.tokens, string(iters[i].Value()))
		}
		row := bins.Row()
		item.total = row.Total
		item.notExists = row.NotExists
		item.sum = row.Sum
		item.min = row.Min
		item.max = row.Max
		item.samples = append([]float64(nil), row.Quantiles...)
		item.uniqueIDs = append([]uint32(nil), row.UniqueIDs...)
		bins.Next()
		rows = append(rows, item)
	}
	return rows
}

func TestMergeQPRs(t *testing.T) {
	testList := []struct {
		name         string
		qprs         []*QPR
		exp          *QPR
		limit        int
		histInterval MID
	}{
		{
			name:         "without repetition",
			limit:        10,
			histInterval: MID(1),
			qprs: []*QPR{
				{
					IDs: []IDSource{
						{ID: ID{MID: 91, RID: 1}},
						{ID: ID{MID: 92, RID: 2}},
						{ID: ID{MID: 93, RID: 3}},
						{ID: ID{MID: 94, RID: 4}},
					},
					Histogram: map[MID]uint64{91: 1, 92: 1, 93: 1, 94: 1},
					Aggs:      []AggregatableSamples{aggSamplesFromMap(map[string]uint64{"log1": 1, "log2": 2, "log3": 1})},
					Total:     4,
					Errors: []ErrorSource{{
						ErrStr: "problem with source 1001",
					},
					},
				},
				{
					IDs: []IDSource{
						{ID: ID{MID: 101, RID: 11}},
						{ID: ID{MID: 102, RID: 12}},
						{ID: ID{MID: 103, RID: 13}},
						{ID: ID{MID: 104, RID: 14}},
					},
					Histogram: map[MID]uint64{101: 1, 102: 1, 103: 1, 104: 1},
					Aggs:      []AggregatableSamples{aggSamplesFromMap(map[string]uint64{"log1": 2, "log2": 1, "log3": 1})},
					Total:     4,
					Errors: []ErrorSource{{
						ErrStr: "problem with source 2004",
					},
					},
				},
			},
			exp: &QPR{
				IDs: IDSources{
					{ID: ID{MID: 104, RID: 14}},
					{ID: ID{MID: 103, RID: 13}},
					{ID: ID{MID: 102, RID: 12}},
					{ID: ID{MID: 101, RID: 11}},
					{ID: ID{MID: 94, RID: 4}},
					{ID: ID{MID: 93, RID: 3}},
					{ID: ID{MID: 92, RID: 2}},
					{ID: ID{MID: 91, RID: 1}},
				},
				Histogram: map[MID]uint64{91: 1, 92: 1, 93: 1, 94: 1, 101: 1, 102: 1, 103: 1, 104: 1},
				Aggs:      []AggregatableSamples{aggSamplesFromMap(map[string]uint64{"log1": 3, "log2": 3, "log3": 2})},
				Total:     8,
				Errors: []ErrorSource{
					{
						ErrStr: "problem with source 1001",
					},
					{
						ErrStr: "problem with source 2004",
					},
				},
			},
		},
		{
			name:         "without repetition multiagg",
			limit:        10,
			histInterval: MID(1),
			qprs: []*QPR{
				{
					IDs: []IDSource{
						{ID: ID{MID: 91, RID: 1}},
						{ID: ID{MID: 92, RID: 2}},
						{ID: ID{MID: 93, RID: 3}},
						{ID: ID{MID: 94, RID: 4}},
					},
					Histogram: map[MID]uint64{91: 1, 92: 1, 93: 1, 94: 1},
					Aggs: []AggregatableSamples{
						aggSamplesFromMap(map[string]uint64{"log1": 1, "log2": 2, "log3": 1}),
						aggSamplesFromMap(map[string]uint64{"llog1": 1, "llog2": 1, "llog3": 2}),
					},
					Total: 4,
					Errors: []ErrorSource{{
						ErrStr: "problem with source 1001",
					},
					},
				},
				{
					IDs: []IDSource{
						{ID: ID{MID: 101, RID: 11}},
						{ID: ID{MID: 102, RID: 12}},
						{ID: ID{MID: 103, RID: 13}},
						{ID: ID{MID: 104, RID: 14}},
					},
					Histogram: map[MID]uint64{101: 1, 102: 1, 103: 1, 104: 1},
					Aggs: []AggregatableSamples{
						aggSamplesFromMap(map[string]uint64{"log1": 2, "log2": 1, "log3": 1}),
						aggSamplesFromMap(map[string]uint64{"llog1": 1, "llog2": 2, "llog3": 1}),
					},
					Total: 4,
					Errors: []ErrorSource{{
						ErrStr: "problem with source 2004",
					},
					},
				},
			},
			exp: &QPR{
				IDs: IDSources{
					{ID: ID{MID: 104, RID: 14}},
					{ID: ID{MID: 103, RID: 13}},
					{ID: ID{MID: 102, RID: 12}},
					{ID: ID{MID: 101, RID: 11}},
					{ID: ID{MID: 94, RID: 4}},
					{ID: ID{MID: 93, RID: 3}},
					{ID: ID{MID: 92, RID: 2}},
					{ID: ID{MID: 91, RID: 1}},
				},
				Histogram: map[MID]uint64{91: 1, 92: 1, 93: 1, 94: 1, 101: 1, 102: 1, 103: 1, 104: 1},
				Aggs: []AggregatableSamples{
					aggSamplesFromMap(map[string]uint64{"log1": 3, "log2": 3, "log3": 2}),
					aggSamplesFromMap(map[string]uint64{"llog1": 2, "llog2": 3, "llog3": 3}),
				},
				Total: 8,
				Errors: []ErrorSource{
					{
						ErrStr: "problem with source 1001",
					},
					{
						ErrStr: "problem with source 2004",
					},
				},
			},
		},
		{
			name:         "with repetition_1",
			limit:        10,
			histInterval: MID(1),
			qprs: []*QPR{
				{
					IDs: []IDSource{
						{ID: ID{MID: 91, RID: 1}},
						{ID: ID{MID: 92, RID: 2}},
						{ID: ID{MID: 93, RID: 3}},
						{ID: ID{MID: 94, RID: 4}},
					},
					Histogram: map[MID]uint64{91: 1, 92: 1, 93: 1, 94: 1},
					Aggs:      []AggregatableSamples{aggSamplesFromMap(map[string]uint64{"log1": 1, "log2": 2, "log3": 1})},
					Total:     4,
					Errors: []ErrorSource{{
						ErrStr: "problem with source 1001",
					},
					},
				},
				{
					IDs: []IDSource{
						{ID: ID{MID: 101, RID: 11}},
						{ID: ID{MID: 92, RID: 2}},
						{ID: ID{MID: 103, RID: 13}},
						{ID: ID{MID: 104, RID: 14}},
					},
					Histogram: map[MID]uint64{101: 1, 92: 1, 103: 1, 104: 1},
					Aggs:      []AggregatableSamples{aggSamplesFromMap(map[string]uint64{"log1": 2, "log2": 1, "log3": 1})},
					Total:     4,
					Errors: []ErrorSource{{
						ErrStr: "problem with source 2004",
					},
					},
				},
			},
			exp: &QPR{
				IDs: IDSources{
					{ID: ID{MID: 104, RID: 14}},
					{ID: ID{MID: 103, RID: 13}},
					{ID: ID{MID: 101, RID: 11}},
					{ID: ID{MID: 94, RID: 4}},
					{ID: ID{MID: 93, RID: 3}},
					{ID: ID{MID: 92, RID: 2}},
					{ID: ID{MID: 91, RID: 1}},
				},
				Histogram: map[MID]uint64{91: 1, 92: 1, 93: 1, 94: 1, 101: 1, 103: 1, 104: 1},
				Aggs:      []AggregatableSamples{aggSamplesFromMap(map[string]uint64{"log1": 3, "log2": 3, "log3": 2})},
				Total:     7,
				Errors: []ErrorSource{
					{
						ErrStr: "problem with source 1001",
					},
					{
						ErrStr: "problem with source 2004",
					},
				},
			},
		},
		{
			name:         "with repetition_2",
			limit:        10,
			histInterval: MID(1),
			qprs: []*QPR{
				{
					IDs: []IDSource{
						{ID: ID{MID: 92, RID: 2}},
						{ID: ID{MID: 102, RID: 12}},
						{ID: ID{MID: 93, RID: 3}},
						{ID: ID{MID: 91, RID: 1}},
					},
					Histogram: map[MID]uint64{91: 1, 92: 1, 93: 1, 102: 1},
					Aggs:      []AggregatableSamples{aggSamplesFromMap(map[string]uint64{"log1": 1, "log2": 2, "log3": 1})},
					Total:     4,
					Errors: []ErrorSource{{
						ErrStr: "problem with source 1001",
					},
					},
				},
				{
					IDs: []IDSource{
						{ID: ID{MID: 103, RID: 13}},
						{ID: ID{MID: 91, RID: 1}},
						{ID: ID{MID: 104, RID: 14}},
						{ID: ID{MID: 102, RID: 12}},
					},
					Histogram: map[MID]uint64{91: 1, 102: 1, 103: 1, 104: 1},
					Aggs:      []AggregatableSamples{aggSamplesFromMap(map[string]uint64{"log1": 2, "log2": 1, "log3": 1})},
					Total:     4,
					Errors: []ErrorSource{{
						ErrStr: "problem with source 2004",
					},
					},
				},
			},
			exp: &QPR{
				IDs: IDSources{
					{ID: ID{MID: 104, RID: 14}},
					{ID: ID{MID: 103, RID: 13}},
					{ID: ID{MID: 102, RID: 12}},
					{ID: ID{MID: 93, RID: 3}},
					{ID: ID{MID: 92, RID: 2}},
					{ID: ID{MID: 91, RID: 1}},
				},
				Histogram: map[MID]uint64{91: 1, 92: 1, 93: 1, 102: 1, 103: 1, 104: 1},
				Aggs:      []AggregatableSamples{aggSamplesFromMap(map[string]uint64{"log1": 3, "log2": 3, "log3": 2})},
				Total:     6,
				Errors: []ErrorSource{
					{
						ErrStr: "problem with source 1001",
					},
					{
						ErrStr: "problem with source 2004",
					},
				},
			},
		},
		{
			name:         "with repetition_2 + limit",
			limit:        5,
			histInterval: MID(1),
			qprs: []*QPR{
				{
					IDs: []IDSource{
						{ID: ID{MID: 92, RID: 2}},
						{ID: ID{MID: 102, RID: 12}},
						{ID: ID{MID: 93, RID: 3}},
						{ID: ID{MID: 91, RID: 1}},
					},
					Histogram: map[MID]uint64{91: 1, 92: 1, 93: 1, 102: 1},
					Aggs:      []AggregatableSamples{aggSamplesFromMap(map[string]uint64{"log1": 1, "log2": 2, "log3": 1})},
					Total:     4,
					Errors: []ErrorSource{{
						ErrStr: "problem with source 1001",
					},
					},
				},
				{
					IDs: []IDSource{
						{ID: ID{MID: 103, RID: 13}},
						{ID: ID{MID: 91, RID: 1}},
						{ID: ID{MID: 104, RID: 14}},
						{ID: ID{MID: 102, RID: 12}},
					},
					Histogram: map[MID]uint64{91: 1, 102: 1, 103: 1, 104: 1},
					Aggs:      []AggregatableSamples{aggSamplesFromMap(map[string]uint64{"log1": 2, "log2": 1, "log3": 1})},
					Total:     4,
					Errors: []ErrorSource{{
						ErrStr: "problem with source 2004",
					},
					},
				},
			},
			exp: &QPR{
				IDs: IDSources{
					{ID: ID{MID: 104, RID: 14}},
					{ID: ID{MID: 103, RID: 13}},
					{ID: ID{MID: 102, RID: 12}},
					{ID: ID{MID: 93, RID: 3}},
					{ID: ID{MID: 92, RID: 2}},
				},
				Histogram: map[MID]uint64{91: 1, 92: 1, 93: 1, 102: 1, 103: 1, 104: 1},
				Aggs:      []AggregatableSamples{aggSamplesFromMap(map[string]uint64{"log1": 3, "log2": 3, "log3": 2})},
				Total:     6,
				Errors: []ErrorSource{
					{
						ErrStr: "problem with source 1001",
					},
					{
						ErrStr: "problem with source 2004",
					},
				},
			},
		},
	}

	a := assert.New(t)

	for _, test := range testList {
		t.Run(fmt.Sprintf("SingleMerge_%s", test.name), func(t *testing.T) {
			t.Parallel()
			result := &QPR{
				Histogram: make(map[MID]uint64),
				Aggs:      make([]AggregatableSamples, len(test.exp.Aggs)),
			}
			MergeQPRs(result, test.qprs, test.limit, test.histInterval, DocsOrderDesc)

			a.Equal(result.Histogram, test.exp.Histogram)
			a.Equal(result.IDs, test.exp.IDs)
			a.Equal(result.Errors, test.exp.Errors)
			a.Equal(result.Total, test.exp.Total)
			assertAggsEqual(t, result.Aggs, test.exp.Aggs)
		})
	}

	for _, test := range testList {
		t.Run(fmt.Sprintf("IterativeMerge_%s", test.name), func(t *testing.T) {
			t.Parallel()
			result := &QPR{
				Histogram: make(map[MID]uint64),
				Aggs:      make([]AggregatableSamples, len(test.exp.Aggs)),
			}
			for _, qpr := range test.qprs {
				MergeQPRs(result, []*QPR{qpr}, test.limit, test.histInterval, DocsOrderDesc)
			}
			a.Equal(result.Histogram, test.exp.Histogram)
			a.Equal(result.IDs, test.exp.IDs)
			a.Equal(result.Errors, test.exp.Errors)
			a.Equal(result.Total, test.exp.Total)
			assertAggsEqual(t, result.Aggs, test.exp.Aggs)
		})
	}
}

func TestRemoveRepetitionsAdvancedForIds(t *testing.T) {
	testList := []struct {
		name                string
		ids                 IDSources
		expIDs              IDSources
		expRepetitionsCount uint64
	}{
		{
			name: "without_repetitions",
			ids: []IDSource{
				{ID: ID{MID: 91, RID: 1}},
				{ID: ID{MID: 92, RID: 2}},
				{ID: ID{MID: 93, RID: 3}},
				{ID: ID{MID: 94, RID: 4}},
			},
			expIDs: []IDSource{
				{ID: ID{MID: 91, RID: 1}},
				{ID: ID{MID: 92, RID: 2}},
				{ID: ID{MID: 93, RID: 3}},
				{ID: ID{MID: 94, RID: 4}},
			},
			expRepetitionsCount: 0,
		},
		{
			name: "with_repetitions_1",
			ids: []IDSource{
				{ID: ID{MID: 91, RID: 1}},
				{ID: ID{MID: 92, RID: 2}},
				{ID: ID{MID: 92, RID: 2}},
				{ID: ID{MID: 93, RID: 3}},
			},
			expIDs: []IDSource{
				{ID: ID{MID: 91, RID: 1}},
				{ID: ID{MID: 92, RID: 2}},
				{ID: ID{MID: 93, RID: 3}},
			},
			expRepetitionsCount: 1,
		},
		{
			name: "with_repetitions_2",
			ids: []IDSource{
				{ID: ID{MID: 91, RID: 1}},
				{ID: ID{MID: 91, RID: 1}},
				{ID: ID{MID: 91, RID: 1}},
				{ID: ID{MID: 92, RID: 2}},
				{ID: ID{MID: 92, RID: 2}},
				{ID: ID{MID: 92, RID: 2}},
				{ID: ID{MID: 92, RID: 2}},
				{ID: ID{MID: 93, RID: 3}},
				{ID: ID{MID: 94, RID: 4}},
				{ID: ID{MID: 94, RID: 4}},
				{ID: ID{MID: 94, RID: 4}},
			},
			expIDs: []IDSource{
				{ID: ID{MID: 91, RID: 1}},
				{ID: ID{MID: 92, RID: 2}},
				{ID: ID{MID: 93, RID: 3}},
				{ID: ID{MID: 94, RID: 4}},
			},
			expRepetitionsCount: 7,
		},
	}

	a := assert.New(t)

	for _, test := range testList {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			newIDs, repetitionsCount := removeRepetitionsAdvanced(test.ids, nil, MID(0))
			a.Equal(newIDs, test.expIDs)
			a.Equal(repetitionsCount, test.expRepetitionsCount)
		})
	}
}

func TestRemoveRepetitionsAdvancedCombined(t *testing.T) {
	testList := []struct {
		name         string
		ids          IDSources
		hist         map[MID]uint64
		expIDs       IDSources
		expHist      map[MID]uint64
		histInterval MID
	}{
		{
			name:         "without_repetitions",
			histInterval: MID(3),
			ids: []IDSource{
				{ID: ID{MID: 91, RID: 1}},
				{ID: ID{MID: 93, RID: 2}},
				{ID: ID{MID: 94, RID: 3}},
				{ID: ID{MID: 95, RID: 4}},
			},
			expIDs: []IDSource{
				{ID: ID{MID: 91, RID: 1}},
				{ID: ID{MID: 93, RID: 2}},
				{ID: ID{MID: 94, RID: 3}},
				{ID: ID{MID: 95, RID: 4}},
			},
			hist:    map[MID]uint64{90: 1, 93: 1, 96: 1, 99: 1},
			expHist: map[MID]uint64{90: 1, 93: 1, 96: 1, 99: 1},
		},
		{
			name:         "with_repetitions",
			histInterval: MID(3),
			ids: []IDSource{
				{ID: ID{MID: 90, RID: 1}},
				{ID: ID{MID: 91, RID: 1}},
				{ID: ID{MID: 91, RID: 1}},
				{ID: ID{MID: 93, RID: 2}},
				{ID: ID{MID: 93, RID: 2}},
				{ID: ID{MID: 94, RID: 3}},
				{ID: ID{MID: 94, RID: 3}},
				{ID: ID{MID: 95, RID: 4}},
				{ID: ID{MID: 95, RID: 4}},
			},
			expIDs: []IDSource{
				{ID: ID{MID: 90, RID: 1}},
				{ID: ID{MID: 91, RID: 1}},
				{ID: ID{MID: 93, RID: 2}},
				{ID: ID{MID: 94, RID: 3}},
				{ID: ID{MID: 95, RID: 4}},
			},
			hist:    map[MID]uint64{90: 1, 93: 4, 96: 1, 99: 1},
			expHist: map[MID]uint64{90: 0, 93: 1, 96: 1, 99: 1},
		},
	}

	a := assert.New(t)

	for _, test := range testList {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			ids, _ := removeRepetitionsAdvanced(test.ids, test.hist, test.histInterval)
			a.Equal(ids, test.expIDs)
			a.Equal(test.hist, test.expHist)
		})
	}
}

func aggSamplesFromMap(other map[string]uint64) AggregatableSamples {
	tokens := make([]string, 0, len(other))
	for token := range other {
		tokens = append(tokens, token)
	}
	slices.Sort(tokens)

	rows := make([]testAggRow, 0, len(other))
	for _, token := range tokens {
		rows = append(rows, testAggRow{
			tokens: []string{token},
			total:  int64(other[token]),
		})
	}
	result := testAgg(AggFuncCount, rows...)
	result.NotExists = int64(other["_not_exists"])
	return result
}

func pooledAgg(pool []string, rows ...testAggRow) AggregatableSamples {
	result := testAgg(AggFuncUniqueCount, rows...)
	result.Values[0].ValuesPool = NewValuesPool(pool)
	SortCompressValuePool(&result.Values[0])
	return result
}

func uniqueRow(token string, total int64, ids ...uint32) testAggRow {
	return testAggRow{tokens: []string{token}, total: total, uniqueIDs: ids}
}

func uniqueRowAt(token string, total int64, mid MID, ids ...uint32) testAggRow {
	return testAggRow{tokens: []string{token}, total: total, mid: mid, uniqueIDs: ids}
}

func testAggRowBin(row testAggRow) AggBin {
	return AggBin{Token: row.tokens[0], MID: row.mid}
}

func aggBins(agg AggregatableSamples) []AggBin {
	bins := make([]AggBin, 0, agg.Count())
	var it Iter[[]byte]
	var mids Iter[int64]
	if len(agg.Tokens) > 0 {
		it = agg.Tokens[0].NewIter()
	}
	if agg.MIDs != nil {
		mids = agg.MIDs.NewIter()
		mids.Next()
	}
	for it.Next() {
		mid := MID(consts.DummyMID)
		if mids != nil {
			mid = MID(mids.Value())
			mids.Next()
		}
		bins = append(bins, AggBin{Token: string(it.Value()), MID: mid})
	}
	return bins
}

func TestMergeQPRsWithValuesPool(t *testing.T) {
	testCases := []struct {
		name string
		qprs []*QPR
		exp  *QPR
	}{
		{
			name: "merge_with_values_pool_same_values",
			qprs: []*QPR{
				{
					IDs: []IDSource{
						{ID: ID{MID: 100, RID: 1}},
						{ID: ID{MID: 101, RID: 2}},
					},
					Aggs: []AggregatableSamples{
						pooledAgg([]string{"error", "info", "warn"},
							uniqueRow("pod1", 2, 0, 1),
							uniqueRow("pod2", 2, 1, 2),
						),
					},
					Total: 2,
				},
				{
					IDs: []IDSource{
						{ID: ID{MID: 200, RID: 3}},
						{ID: ID{MID: 201, RID: 4}},
					},
					Aggs: []AggregatableSamples{
						pooledAgg([]string{"info", "warn", "debug"},
							uniqueRow("pod1", 2, 0, 2),
							uniqueRow("pod3", 1, 1),
						),
					},
					Total: 2,
				},
			},
			exp: &QPR{
				IDs: IDSources{
					{ID: ID{MID: 201, RID: 4}},
					{ID: ID{MID: 200, RID: 3}},
					{ID: ID{MID: 101, RID: 2}},
					{ID: ID{MID: 100, RID: 1}},
				},
				Aggs: []AggregatableSamples{
					pooledAgg([]string{"error", "info", "warn", "debug"},
						uniqueRow("pod1", 4, 0, 1, 3),
						uniqueRow("pod2", 2, 1, 2),
						uniqueRow("pod3", 1, 2),
					),
				},
				Total: 4,
			},
		},
		{
			name: "merge_with_values_pool_different_values",
			qprs: []*QPR{
				{
					IDs: []IDSource{
						{ID: ID{MID: 100, RID: 1}},
					},
					Aggs: []AggregatableSamples{
						pooledAgg([]string{"error", "fatal"},
							uniqueRow("pod1", 2, 0, 1),
						),
					},
					Total: 1,
				},
				{
					IDs: []IDSource{
						{ID: ID{MID: 200, RID: 2}},
					},
					Aggs: []AggregatableSamples{
						pooledAgg([]string{"info", "debug"},
							uniqueRow("pod2", 2, 0, 1),
						),
					},
					Total: 1,
				},
			},
			exp: &QPR{
				IDs: IDSources{
					{ID: ID{MID: 200, RID: 2}},
					{ID: ID{MID: 100, RID: 1}},
				},
				Aggs: []AggregatableSamples{
					pooledAgg([]string{"error", "fatal", "info", "debug"},
						uniqueRow("pod1", 2, 0, 1),
						uniqueRow("pod2", 2, 2, 3),
					),
				},
				Total: 2,
			},
		},
	}

	a := assert.New(t)

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			result := &QPR{
				Histogram: make(map[MID]uint64),
				Aggs:      make([]AggregatableSamples, len(tc.exp.Aggs)),
			}

			MergeQPRs(result, tc.qprs, 100, 0, DocsOrderDesc)

			a.Equal(tc.exp.IDs, result.IDs, "IDs do not match")
			a.Equal(tc.exp.Total, result.Total, "total does not match")
			a.Equal(len(tc.exp.Aggs), len(result.Aggs), "aggs do not match")

			for i, expAgg := range tc.exp.Aggs {
				actualAgg := result.Aggs[i]

				a.Equal(expAgg.Values[0].ValuesPoolSlice(), actualAgg.Values[0].ValuesPoolSlice(), "value pools do not match")
				a.Equal(expAgg.NotExists, actualAgg.NotExists, "NotExists do not match")
				a.Equal(columnRows(expAgg.MIDs), columnRows(actualAgg.MIDs), "bins count does not match")
				a.True(slices.IsSortedFunc(aggRows(actualAgg), func(left, right testAggRow) int {
					return CompareAggBin(testAggRowBin(left), testAggRowBin(right))
				}), "bins are not sorted by (descending MID, token)")
				a.Equal(aggRows(expAgg), aggRows(actualAgg), "rows do not match")
			}
		})
	}
}

func TestToCompressedCompressesSortedValuesPool(t *testing.T) {
	qpr := &QPR{Aggs: []AggregatableSamples{
		pooledAgg([]string{"c", "a", "b"}, uniqueRow("pod", 3, 0, 1, 2)),
	}}

	qpr.ToCompressed()

	require.True(t, isCompressedValuesPool(qpr.Aggs[0].Values[0].ValuesPool))
	require.Equal(t, []string{"a", "b", "c"}, qpr.Aggs[0].Values[0].ValuesPoolSlice())
	require.Equal(t, [][]uint32{{0, 1, 2}}, uniqueIDsValues(qpr.Aggs[0].Values[0].UniqueIDs))
}

func TestCompressForMemoryLimitCompressesQPR(t *testing.T) {
	rows := make([]testAggRow, 1000)
	for i := range rows {
		rows[i] = testAggRow{tokens: []string{fmt.Sprintf("service-aaaaaaaaaaaaaaaaaaaaaaaa%04d", i)}, total: int64(i)}
	}
	qpr := &QPR{Aggs: []AggregatableSamples{testAgg(AggFuncCount, rows...)}}
	memUsage := qpr.MemUsage()

	memoryLimit := qpr.CompressForMemoryLimit(memUsage - 1)

	require.Less(t, qpr.MemUsage(), memUsage)
	require.Greater(t, memoryLimit, memUsage)
	require.IsType(t, &segmentedColumn[[]byte]{}, qpr.Aggs[0].Tokens[0])
	require.IsType(t, &segmentedColumn[int64]{}, qpr.Aggs[0].Values[0].Totals)
}

func TestToCompressedIsIdempotent(t *testing.T) {
	rows := make([]testAggRow, 100)
	for i := range rows {
		rows[i] = testAggRow{tokens: []string{fmt.Sprintf("service-%03d", i)}, total: int64(i)}
	}
	qpr := &QPR{Aggs: []AggregatableSamples{testAgg(AggFuncCount, rows...)}}
	qpr.ToCompressed()
	tokens := qpr.Aggs[0].Tokens[0]
	totals := qpr.Aggs[0].Values[0].Totals

	qpr.ToCompressed()

	require.Same(t, tokens, qpr.Aggs[0].Tokens[0])
	require.Same(t, totals, qpr.Aggs[0].Values[0].Totals)
	require.Equal(t, 100, qpr.Aggs[0].Count())
}

func TestMergeCompressedQPRWithRawQPR(t *testing.T) {
	left := &QPR{Aggs: []AggregatableSamples{
		testAgg(AggFuncCount,
			testAggRow{tokens: []string{"a"}, total: 2},
			testAggRow{tokens: []string{"c"}, total: 1},
		),
	}}
	right := &QPR{Aggs: []AggregatableSamples{
		testAgg(AggFuncCount,
			testAggRow{tokens: []string{"a"}, total: 3},
			testAggRow{tokens: []string{"b"}, total: 4},
		),
	}}
	left.ToCompressed()

	MergeQPRs(left, []*QPR{right}, 10, 0, DocsOrderDesc)

	require.IsType(t, &StringColumn{}, left.Aggs[0].Tokens[0])
	require.IsType(t, &Int64Column{}, left.Aggs[0].Values[0].Totals)
	result := left.Aggs[0].Aggregate(AggregateArgs{Func: AggFuncCount})
	require.Len(t, result.Buckets, 3)
	require.Equal(t, "a", result.Buckets[0].Name)
	require.Equal(t, 5.0, result.Buckets[0].Value)
	require.Equal(t, "b", result.Buckets[1].Name)
	require.Equal(t, 4.0, result.Buckets[1].Value)
	require.Equal(t, "c", result.Buckets[2].Name)
	require.Equal(t, 1.0, result.Buckets[2].Value)
}

func TestMergeCompressedValuesPools(t *testing.T) {
	left := pooledAgg([]string{"error", "info"}, uniqueRow("pod", 2, 0, 1))
	right := pooledAgg([]string{"debug", "info"}, uniqueRow("pod", 2, 0, 1))
	left.Values[0].ValuesPool = compressValuesPool(left.Values[0].ValuesPool)
	right.Values[0].ValuesPool = compressValuesPool(right.Values[0].ValuesPool)

	left.Merge([]AggregatableSamples{right}, AggregateArgs{Func: AggFuncUniqueCount})

	require.True(t, isCompressedValuesPool(left.Values[0].ValuesPool))
	require.Equal(t, []string{"debug", "error", "info"}, left.Values[0].ValuesPoolSlice())
	require.Equal(t, [][]uint32{{0, 1, 2}}, uniqueIDsValues(left.Values[0].UniqueIDs))
}

func TestKWayMergeCompressedValuesPools(t *testing.T) {
	newQPR := func(pool []string, ids ...uint32) *QPR {
		agg := pooledAgg(pool, uniqueRow("pod", int64(len(ids)), ids...))
		agg.Values[0].ValuesPool = compressValuesPool(agg.Values[0].ValuesPool)
		return &QPR{Aggs: []AggregatableSamples{agg}}
	}

	dst := &QPR{}
	MergeQPRs(dst, []*QPR{
		newQPR([]string{"error", "info"}, 0, 1),
		newQPR([]string{"debug", "info"}, 0, 1),
		newQPR([]string{"error", "warn"}, 0, 1),
	}, 10, 0, DocsOrderDesc)

	require.True(t, isCompressedValuesPool(dst.Aggs[0].Values[0].ValuesPool))
	require.Equal(t, []string{"debug", "error", "info", "warn"}, dst.Aggs[0].Values[0].ValuesPoolSlice())
	require.Equal(t, [][]uint32{{0, 1, 2, 3}}, uniqueIDsValues(dst.Aggs[0].Values[0].UniqueIDs))

	result := dst.Aggs[0].Aggregate(AggregateArgs{Func: AggFuncUniqueCount})
	require.Len(t, result.Buckets, 1)
	require.Equal(t, 4.0, result.Buckets[0].Value)
}

func TestTerminalMergeCompressedValuesPools(t *testing.T) {
	newQPR := func(pool []string, ids ...uint32) *QPR {
		agg := pooledAgg(pool, uniqueRow("pod", int64(len(ids)), ids...))
		agg.Values[0].ValuesPool = compressValuesPool(agg.Values[0].ValuesPool)
		return &QPR{Aggs: []AggregatableSamples{agg}}
	}

	qprs := []*QPR{
		newQPR([]string{"error", "info"}, 0, 1),
		newQPR([]string{"debug", "info"}, 0, 1),
		newQPR([]string{"error", "warn"}, 0, 1),
	}
	dst := &QPR{}

	MergeQPRsTerminal(dst, qprs, 10, 0, DocsOrderDesc, nil)

	require.True(t, dst.Aggs[0].IsTerminal())
	require.Nil(t, dst.Aggs[0].Values[0].ValuesPool)
	for _, qpr := range qprs {
		require.Nil(t, qpr.Aggs[0].Values[0].ValuesPool)
	}
	require.Equal(t, [][]uint32{{0, 1, 2, 3}}, uniqueIDsValues(dst.Aggs[0].Values[0].UniqueIDs))

	result := dst.Aggs[0].Aggregate(AggregateArgs{Func: AggFuncUniqueCount})
	require.Len(t, result.Buckets, 1)
	require.Equal(t, 4.0, result.Buckets[0].Value)
}

func TestTerminalMergeCannotBeReused(t *testing.T) {
	agg := pooledAgg([]string{"a"}, uniqueRow("pod", 1, 0))
	agg.mergeTerminal(nil, AggregateArgs{})

	require.Panics(t, func() {
		agg.Merge(nil, AggregateArgs{})
	})
	require.Panics(t, func() {
		(&QPR{Aggs: []AggregatableSamples{agg}}).ToCompressed()
	})
}

func TestNonTerminalMergeRejectsLimit(t *testing.T) {
	agg := testAgg(AggFuncCount, testAggRow{tokens: []string{"a"}, total: 1})

	require.Panics(t, func() {
		agg.Merge(nil, AggregateArgs{Limit: AggLimit{Limit: 1}})
	})
}

func TestMergeAggregatableSamplesOrder(t *testing.T) {
	left := testAgg(AggFuncSum,
		testAggRow{tokens: []string{"a"}, mid: 2, total: 1, sum: 1, min: 1, max: 1},
		testAggRow{tokens: []string{"b"}, mid: 2, total: 1, sum: 4, min: 4, max: 4},
	)
	right := testAgg(AggFuncSum,
		testAggRow{tokens: []string{"b"}, mid: 2, total: 2, sum: 6, min: 3, max: 3},
		testAggRow{tokens: []string{"a"}, mid: 1, total: 1, sum: 2, min: 2, max: 2},
	)
	left.NotExists = 1
	right.NotExists = 4

	left.Merge([]AggregatableSamples{right}, AggregateArgs{})

	assert.Equal(t, int64(5), left.NotExists)
	assert.Equal(t, []AggBin{
		{Token: "a", MID: 2},
		{Token: "b", MID: 2},
		{Token: "a", MID: 1},
	}, aggBins(left))

	assert.Equal(t, []testAggRow{
		{tokens: []string{"a"}, mid: 2, total: 1, sum: 1},
		{tokens: []string{"b"}, mid: 2, total: 3, sum: 10},
		{tokens: []string{"a"}, mid: 1, total: 1, sum: 2},
	}, aggRows(left))
}

func TestTwoWayMergeQuantileDoesNotAliasSourceSamples(t *testing.T) {
	left := testAgg(AggFuncQuantile,
		testAggRow{tokens: []string{"a"}, total: 1, samples: []float64{1}},
		testAggRow{tokens: []string{"b"}, total: 1, samples: []float64{10}},
	)
	right := testAgg(AggFuncQuantile,
		testAggRow{tokens: []string{"a"}, total: 1, samples: []float64{2}},
	)

	left.Merge([]AggregatableSamples{right}, AggregateArgs{})

	require.Equal(t, []testAggRow{
		{tokens: []string{"a"}, total: 2, samples: []float64{1, 2}},
		{tokens: []string{"b"}, total: 1, samples: []float64{10}},
	}, aggRows(left))
}

func TestMergeQPRsZeroRowAggregation(t *testing.T) {
	dst := &QPR{}
	src := &QPR{
		Aggs: []AggregatableSamples{
			*NewAggregatableSamples(AggFuncCount, 1, 0),
		},
	}
	src.Aggs[0].NotExists = 7

	MergeQPRs(dst, []*QPR{src}, 10, 0, DocsOrderDesc)

	require.Len(t, dst.Aggs, 1)
	require.Len(t, dst.Aggs[0].Tokens, 1)
	require.Zero(t, dst.Aggs[0].Count())
	require.Equal(t, AggValueColumns{Totals: true}, dst.Aggs[0].Values[0].Columns)
	require.NotNil(t, dst.Aggs[0].Values[0].Totals)
	require.Equal(t, int64(7), dst.Aggs[0].NotExists)
}

func TestQPREmptyWithZeroRowAggregation(t *testing.T) {
	qpr := &QPR{
		Aggs: []AggregatableSamples{
			*NewAggregatableSamples(AggFuncCount, 1, 0),
		},
	}
	require.True(t, qpr.Empty())

	qpr.Aggs[0].NotExists = 1
	require.False(t, qpr.Empty())

	qpr.Aggs[0] = testAgg(AggFuncCount, testAggRow{tokens: []string{"a"}, total: 1})
	require.False(t, qpr.Empty())
}

func TestOrdinaryAggregationKeepsMIDsNil(t *testing.T) {
	left := testAgg(AggFuncCount,
		testAggRow{tokens: []string{"a"}, total: 1},
		testAggRow{tokens: []string{"b"}, total: 2},
	)
	right := testAgg(AggFuncCount,
		testAggRow{tokens: []string{"a"}, total: 3},
	)

	left.Merge([]AggregatableSamples{right}, AggregateArgs{})

	require.Nil(t, left.MIDs)
	require.Equal(t, []int64{4, 2}, totalsValues(left.Values[0].Totals))
	require.Equal(t, []AggBin{
		{Token: "a"},
		{Token: "b"},
	}, aggBins(left))
}

func TestMergeWithLimitCountAgg(t *testing.T) {
	left := testAgg(AggFuncCount,
		testAggRow{tokens: []string{"a"}, total: 100},
		testAggRow{tokens: []string{"b"}, total: 1},
		testAggRow{tokens: []string{"c"}, total: 2},
	)
	right := testAgg(AggFuncCount,
		testAggRow{tokens: []string{"a"}, total: 1},
		testAggRow{tokens: []string{"b"}, total: 0},
		testAggRow{tokens: []string{"c"}, total: 0},
	)

	left.mergeTerminal([]AggregatableSamples{right}, AggregateArgs{Limit: AggLimit{Limit: 2, Order: AggOrderDesc}})

	require.Nil(t, left.MIDs)
	require.Equal(t, []AggBin{{Token: "a"}, {Token: "c"}}, aggBins(left))
	require.Equal(t, []int64{101, 2}, totalsValues(left.Values[0].Totals))
}

func TestMergeWithLimitEqualValues(t *testing.T) {
	agg := testAgg(AggFuncCount,
		testAggRow{tokens: []string{"a"}, total: 2},
		testAggRow{tokens: []string{"b"}, total: 2},
		testAggRow{tokens: []string{"c"}, total: 2},
	)

	agg.mergeTerminal([]AggregatableSamples{testAgg(AggFuncCount)}, AggregateArgs{Limit: AggLimit{Limit: 2}})

	require.Equal(t, []AggBin{{Token: "a"}, {Token: "b"}}, aggBins(agg))
}

func TestMergeWithExactLimitCountAgg(t *testing.T) {
	t.Run("desc", func(t *testing.T) {
		agg := testAgg(AggFuncCount,
			testAggRow{tokens: []string{"a"}, total: 1 << 53},
			testAggRow{tokens: []string{"z"}, total: 1<<53 + 1},
		)

		agg.mergeTerminal(
			[]AggregatableSamples{testAgg(AggFuncCount)},
			AggregateArgs{Limit: AggLimit{Limit: 1, Order: AggOrderDesc}},
		)

		require.Equal(t, []AggBin{{Token: "z"}}, aggBins(agg))
		require.Equal(t, []int64{1<<53 + 1}, totalsValues(agg.Values[0].Totals))
	})

	t.Run("asc", func(t *testing.T) {
		agg := testAgg(AggFuncCount,
			testAggRow{tokens: []string{"a"}, total: 1<<53 + 1},
			testAggRow{tokens: []string{"z"}, total: 1 << 53},
		)

		agg.mergeTerminal(
			[]AggregatableSamples{testAgg(AggFuncCount)},
			AggregateArgs{Limit: AggLimit{Limit: 1, Order: AggOrderAsc}},
		)

		require.Equal(t, []AggBin{{Token: "z"}}, aggBins(agg))
		require.Equal(t, []int64{1 << 53}, totalsValues(agg.Values[0].Totals))
	})
}

func TestMergeWithAscLimitAgg(t *testing.T) {
	left := testAgg(AggFuncSum,
		testAggRow{tokens: []string{"a"}, total: 1, sum: 10, min: 10, max: 10},
		testAggRow{tokens: []string{"b"}, total: 1, sum: 2, min: 2, max: 2},
		testAggRow{tokens: []string{"c"}, total: 1, sum: 1, min: 1, max: 1},
	)

	right := testAgg(AggFuncSum)
	left.mergeTerminal([]AggregatableSamples{right}, AggregateArgs{Func: AggFuncSum, Limit: AggLimit{Limit: 2, Order: AggOrderAsc}})

	require.Equal(t, []AggBin{{Token: "b"}, {Token: "c"}}, aggBins(left))
	require.Equal(t, []float64{2, 1}, sumsValues(left.Values[0].Sums))
}

func TestMergeWithLimitTsAgg(t *testing.T) {
	left := testAgg(AggFuncCount,
		testAggRow{tokens: []string{"a"}, mid: 2, total: 1},
		testAggRow{tokens: []string{"b"}, mid: 2, total: 3},
		testAggRow{tokens: []string{"a"}, mid: 1, total: 2},
		testAggRow{tokens: []string{"b"}, mid: 1, total: 4},
	)
	right := testAgg(AggFuncCount,
		testAggRow{tokens: []string{"b"}, mid: 2, total: 4},
		testAggRow{tokens: []string{"a"}, mid: 1, total: 3},
	)

	left.mergeTerminal([]AggregatableSamples{right}, AggregateArgs{Limit: AggLimit{Limit: 1, Order: AggOrderDesc}})

	require.Equal(t, []AggBin{
		{Token: "b", MID: 2},
		{Token: "a", MID: 1},
	}, aggBins(left))
	require.Equal(t, []int64{7, 5}, totalsValues(left.Values[0].Totals))
}

func TestLimitAggregationResultOrder(t *testing.T) {
	agg := testAgg(AggFuncCount,
		testAggRow{tokens: []string{"a"}, total: 3},
		testAggRow{tokens: []string{"b"}, total: 1},
		testAggRow{tokens: []string{"c"}, total: 2},
	)
	agg.mergeTerminal([]AggregatableSamples{testAgg(AggFuncCount)}, AggregateArgs{
		Limit: AggLimit{
			Limit: 2,
			Order: AggOrderAsc,
		},
	})

	result := agg.Aggregate(AggregateArgs{
		Func: AggFuncCount,
		Limit: AggLimit{
			Limit: 2,
			Order: AggOrderAsc,
		},
	})
	require.Equal(t, []string{"b", "c"}, bucketNames(result.Buckets))
}

func TestMergeLimitUniqueCountValuesPool(t *testing.T) {
	agg := pooledAgg([]string{"a", "b", "c"},
		uniqueRow("a", 2, 0, 1),
		uniqueRow("b", 1, 2),
	)
	agg.mergeTerminal([]AggregatableSamples{testAgg(AggFuncUniqueCount)}, AggregateArgs{Limit: AggLimit{Limit: 1}})

	require.Equal(t, []AggBin{{Token: "a"}}, aggBins(agg))
	require.Nil(t, agg.Values[0].ValuesPool)
	require.Equal(t, [][]uint32{{0, 1}}, uniqueIDsValues(agg.Values[0].UniqueIDs))
}

func TestMergeLimitTsUniqueCountValuesPool(t *testing.T) {
	agg := pooledAgg([]string{"a", "b", "c"},
		uniqueRowAt("a", 2, 2, 0, 1),
		uniqueRowAt("b", 1, 1, 2),
	)
	agg.mergeTerminal([]AggregatableSamples{testAgg(AggFuncUniqueCount)}, AggregateArgs{Limit: AggLimit{Limit: 1}})

	require.Equal(t, []AggBin{
		{Token: "a", MID: 2},
		{Token: "b", MID: 1},
	}, aggBins(agg))
	require.Nil(t, agg.Values[0].ValuesPool)
	require.Equal(t, [][]uint32{{0, 1}, {2}}, uniqueIDsValues(agg.Values[0].UniqueIDs))
}

func TestMergeWithLimitQuantileAgg(t *testing.T) {
	left := testAgg(AggFuncQuantile,
		testAggRow{tokens: []string{"a"}, total: 1, samples: []float64{1}},
		testAggRow{tokens: []string{"b"}, total: 1, samples: []float64{10}},
	)
	right := testAgg(AggFuncQuantile,
		testAggRow{tokens: []string{"a"}, total: 1, samples: []float64{2}},
	)

	left.mergeTerminal([]AggregatableSamples{right}, AggregateArgs{
		Func:      AggFuncQuantile,
		Quantiles: []float64{0.5},
		Limit: AggLimit{
			Limit: 1,
			Order: AggOrderAsc,
		},
	})

	require.Equal(t, []AggBin{{Token: "a"}}, aggBins(left))
	require.Equal(t, [][]float64{{1, 2}}, quantilesValues(left.Values[0].Quantiles))
}

func TestMergeLimitNaNValues(t *testing.T) {
	newAgg := func() AggregatableSamples {
		return testAgg(AggFuncMin,
			testAggRow{tokens: []string{"a"}, notExists: 2},
			testAggRow{tokens: []string{"b"}, total: 1, min: 10},
			testAggRow{tokens: []string{"c"}, total: 1, min: -5},
			testAggRow{tokens: []string{"d"}, notExists: 1},
		)
	}

	t.Run("asc_evicts_nan", func(t *testing.T) {
		agg := newAgg()
		args := AggregateArgs{
			Func:  AggFuncMin,
			Limit: AggLimit{Limit: 2, Order: AggOrderAsc},
		}
		agg.mergeTerminal([]AggregatableSamples{testAgg(AggFuncMin)}, args)
		result := agg.Aggregate(args)
		require.Equal(t, []string{"c", "b"}, bucketNames(result.Buckets))
	})

	t.Run("desc_evicts_nan", func(t *testing.T) {
		agg := newAgg()
		args := AggregateArgs{
			Func:  AggFuncMin,
			Limit: AggLimit{Limit: 2, Order: AggOrderDesc},
		}
		agg.mergeTerminal([]AggregatableSamples{testAgg(AggFuncMin)}, args)
		result := agg.Aggregate(args)
		require.Equal(t, []string{"b", "c"}, bucketNames(result.Buckets))
	})

	t.Run("asc_keeps_nan_last", func(t *testing.T) {
		agg := newAgg()
		args := AggregateArgs{
			Func:  AggFuncMin,
			Limit: AggLimit{Limit: 3, Order: AggOrderAsc},
		}
		agg.mergeTerminal([]AggregatableSamples{testAgg(AggFuncMin)}, args)
		result := agg.Aggregate(args)
		require.Equal(t, []string{"c", "b", "a"}, bucketNames(result.Buckets))
		require.True(t, math.IsNaN(result.Buckets[2].Value))
	})

	t.Run("desc_keeps_nan_last", func(t *testing.T) {
		agg := newAgg()
		args := AggregateArgs{
			Func:  AggFuncMin,
			Limit: AggLimit{Limit: 3, Order: AggOrderDesc},
		}
		agg.mergeTerminal([]AggregatableSamples{testAgg(AggFuncMin)}, args)
		result := agg.Aggregate(args)
		require.Equal(t, []string{"b", "c", "a"}, bucketNames(result.Buckets))
		require.True(t, math.IsNaN(result.Buckets[2].Value))
	})
}

func TestMultiColumnAggregatableSamplesOrder(t *testing.T) {
	agg := testAgg(AggFuncCount,
		testAggRow{tokens: []string{"a", "a"}, mid: 2, total: 2},
		testAggRow{tokens: []string{"a", "z"}, mid: 1, total: 4},
		testAggRow{tokens: []string{"b", "z"}, mid: 1, total: 1},
		testAggRow{tokens: []string{"c", "a"}, mid: consts.DummyMID, total: 3},
	)

	first := agg.Tokens[0].NewIter()
	second := agg.Tokens[1].NewIter()
	var tokens []string
	for first.Next() && second.Next() {
		tokens = append(tokens, string(first.Value()), string(second.Value()))
	}
	require.Equal(t, []MID{2, 1, 1, consts.DummyMID}, midValues(agg.MIDs))
	require.Equal(t, []string{"a", "a", "a", "z", "b", "z", "c", "a"}, tokens)
}

func TestMultiTokenAggregationKeys(t *testing.T) {
	agg := testAgg(AggFuncCount,
		testAggRow{tokens: []string{"a", "a"}, mid: 2, total: 2},
		testAggRow{tokens: []string{"a", "z"}, mid: 1, total: 4},
		testAggRow{tokens: []string{"b", "z"}, mid: 1, total: 1},
		testAggRow{tokens: []string{"c", "a"}, mid: consts.DummyMID, total: 3},
	)

	result := agg.Aggregate(AggregateArgs{Func: AggFuncCount})

	require.Equal(t, [][]string{
		{"c", "a"},
		{"a", "z"},
		{"b", "z"},
		{"a", "a"},
	}, bucketKeys(result.Buckets))
	require.Equal(t, []string{"c", "a", "b", "a"}, bucketNames(result.Buckets))
}

type multiAggRow struct {
	tokens []string
	mid    MID
	values []AggRow
}

func testMultiAgg(fields []AggFieldArg, rows ...multiAggRow) AggregatableSamples {
	slots, _ := PlanAggValueSlots(fields)
	tokenCnt := 1
	for _, row := range rows {
		tokenCnt = max(tokenCnt, len(row.tokens))
	}
	agg := NewAggregatableSamplesSlots(slots, tokenCnt, len(rows))
	for _, row := range rows {
		agg.AppendRows(row.tokens, row.mid, row.values)
	}
	return *agg
}

func multiFieldArgs(fields ...AggFieldArg) AggregateArgs {
	return AggregateArgs{Fields: FieldsArgs(fields)}
}

func TestMultiFieldAggregateValues(t *testing.T) {
	fields := []AggFieldArg{
		{Field: "v", Func: AggFuncMax},
		{Field: "rps", Func: AggFuncAvg},
	}
	agg := testMultiAgg(fields,
		multiAggRow{tokens: []string{"a"}, values: []AggRow{
			{Total: 1, Min: 2, Max: 5},
			{Total: 2, Sum: 30},
		}},
		multiAggRow{tokens: []string{"b"}, values: []AggRow{
			{NotExists: 1},
			{Total: 2, Sum: 10},
		}},
		multiAggRow{tokens: []string{"c"}, values: []AggRow{
			{Total: 1, Min: 1, Max: 1},
			{NotExists: 2},
		}},
	)

	result := agg.Aggregate(multiFieldArgs(fields...))

	require.Equal(t, []string{"a", "b", "c"}, bucketNames(result.Buckets))
	require.Equal(t, 5.0, result.Buckets[0].Values[0].Value)
	require.Equal(t, 15.0, result.Buckets[0].Values[1].Value)
	require.True(t, math.IsNaN(result.Buckets[1].Values[0].Value))
	require.Equal(t, int64(1), result.Buckets[1].Values[0].NotExists)
	require.Equal(t, 5.0, result.Buckets[1].Values[1].Value)
	require.Equal(t, 1.0, result.Buckets[2].Values[0].Value)
	require.True(t, math.IsNaN(result.Buckets[2].Values[1].Value))
	require.Equal(t, int64(2), result.Buckets[2].Values[1].NotExists)
}

func TestMultiFieldAggregateQuantileBounds(t *testing.T) {
	fields := []AggFieldArg{{Field: "v", Func: AggFuncQuantile, Quantiles: []float64{0, 1}}}
	agg := testMultiAgg(fields,
		multiAggRow{tokens: []string{"a"}, values: []AggRow{
			{Total: 3, Min: 1, Max: 3, Quantiles: []float64{3, 1, 2}},
		}},
		multiAggRow{tokens: []string{"b"}, values: []AggRow{
			{NotExists: 2},
		}},
	)

	result := agg.Aggregate(multiFieldArgs(fields...))

	require.Equal(t, []float64{1, 3}, result.Buckets[0].Values[0].Quantiles)
	require.Equal(t, 1.0, result.Buckets[0].Values[0].Value)
	require.True(t, math.IsNaN(result.Buckets[1].Values[0].Value))
	require.Len(t, result.Buckets[1].Values[0].Quantiles, 2)
	require.True(t, math.IsNaN(result.Buckets[1].Values[0].Quantiles[0]))
	require.True(t, math.IsNaN(result.Buckets[1].Values[0].Quantiles[1]))
}

func TestMultiFieldMergeSlots(t *testing.T) {
	fields := []AggFieldArg{
		{Field: "v", Func: AggFuncMax},
		{Field: "rps", Func: AggFuncAvg},
	}
	left := testMultiAgg(fields,
		multiAggRow{tokens: []string{"a"}, values: []AggRow{
			{Total: 1, Min: 2, Max: 5},
			{Total: 2, Sum: 30},
		}},
		multiAggRow{tokens: []string{"b"}, values: []AggRow{
			{NotExists: 1},
			{Total: 1, Sum: 10},
		}},
	)
	left.NotExists = 1
	right := testMultiAgg(fields,
		multiAggRow{tokens: []string{"a"}, values: []AggRow{
			{Total: 1, Min: 7, Max: 7},
			{Total: 1, Sum: 10},
		}},
	)
	right.NotExists = 2

	left.Merge([]AggregatableSamples{right}, multiFieldArgs(fields...))
	result := left.Aggregate(multiFieldArgs(fields...))

	require.Equal(t, int64(3), result.NotExists)
	require.Equal(t, []string{"a", "b"}, bucketNames(result.Buckets))
	require.Equal(t, 7.0, result.Buckets[0].Values[0].Value)
	require.Equal(t, 40.0/3.0, result.Buckets[0].Values[1].Value)
	require.True(t, math.IsNaN(result.Buckets[1].Values[0].Value))
	require.Equal(t, 10.0, result.Buckets[1].Values[1].Value)
}

func TestMultiFieldMergeZeroDstAdoptsSlots(t *testing.T) {
	fields := []AggFieldArg{
		{Field: "v", Func: AggFuncMax},
		{Field: "rps", Func: AggFuncAvg},
	}
	dst := AggregatableSamples{}
	input := testMultiAgg(fields)

	dst.Merge([]AggregatableSamples{input}, multiFieldArgs(fields...))

	require.Zero(t, dst.Count())
	require.Len(t, dst.Values, 2)
	require.Equal(t, fields[0].Func.RequiredValueColumns(), dst.Values[0].Columns)
	require.Equal(t, fields[1].Func.RequiredValueColumns(), dst.Values[1].Columns)

	result := dst.Aggregate(multiFieldArgs(fields...))
	require.Empty(t, result.Buckets)
}

func TestMultiFieldMergeLimitOrderBy(t *testing.T) {
	fields := []AggFieldArg{
		{Field: "v", Func: AggFuncMax},
		{Field: "rps", Func: AggFuncAvg},
	}
	newAgg := func() AggregatableSamples {
		return testMultiAgg(fields,
			multiAggRow{tokens: []string{"a"}, values: []AggRow{
				{Total: 1, Min: 10, Max: 10},
				{Total: 2, Sum: 30},
			}},
			multiAggRow{tokens: []string{"b"}, values: []AggRow{
				{Total: 1, Min: 20, Max: 20},
				{Total: 2, Sum: 80},
			}},
			multiAggRow{tokens: []string{"c"}, values: []AggRow{
				{Total: 1, Min: 30, Max: 30},
				{Total: 2, Sum: 10},
			}},
		)
	}

	t.Run("desc by field 1", func(t *testing.T) {
		agg := newAgg()
		args := multiFieldArgs(fields...)
		args.Limit = AggLimit{Limit: 2, Order: AggOrderDesc, OrderBy: 1}
		agg.mergeTerminal([]AggregatableSamples{testMultiAgg(fields)}, args)
		result := agg.Aggregate(args)

		require.Equal(t, []string{"b", "a"}, bucketNames(result.Buckets))
		require.Equal(t, 20.0, result.Buckets[0].Values[0].Value)
		require.Equal(t, 40.0, result.Buckets[0].Values[1].Value)
	})

	t.Run("asc by field 0", func(t *testing.T) {
		agg := newAgg()
		args := multiFieldArgs(fields...)
		args.Limit = AggLimit{Limit: 2, Order: AggOrderAsc, OrderBy: 0}
		agg.mergeTerminal([]AggregatableSamples{testMultiAgg(fields)}, args)
		result := agg.Aggregate(args)

		require.Equal(t, []string{"a", "b"}, bucketNames(result.Buckets))
		require.Equal(t, 15.0, result.Buckets[0].Values[1].Value)
	})
}

func TestMultiFieldMergeLimitSameFieldSlot(t *testing.T) {
	fields := []AggFieldArg{
		{Field: "v", Func: AggFuncMin},
		{Field: "v", Func: AggFuncMax},
		{Field: "v", Func: AggFuncAvg},
		{Field: "v", Func: AggFuncQuantile, Quantiles: []float64{0.5}},
		{Field: "v", Func: AggFuncUniqueCount},
	}
	agg := testMultiAgg(fields,
		multiAggRow{tokens: []string{"a"}, values: []AggRow{{
			Total: 2, Min: 1, Max: 2, Sum: 3, Quantiles: []float64{1, 2},
			UniqueIDs: []uint32{0},
		}}},
		multiAggRow{tokens: []string{"b"}, values: []AggRow{{
			Total: 2, Min: 8, Max: 9, Sum: 17, Quantiles: []float64{8, 9},
			UniqueIDs: []uint32{1},
		}}},
		multiAggRow{tokens: []string{"c"}, values: []AggRow{{
			Total: 2, Min: 4, Max: 5, Sum: 9, Quantiles: []float64{4, 5},
			UniqueIDs: []uint32{2},
		}}},
	)
	agg.Values[0].ValuesPool = NewValuesPool([]string{"va", "vb", "vc"})

	args := multiFieldArgs(fields...)
	args.Limit = AggLimit{Limit: 2, Order: AggOrderDesc, OrderBy: 2}
	agg.mergeTerminal([]AggregatableSamples{testMultiAgg(fields)}, args)
	result := agg.Aggregate(args)

	require.Equal(t, []string{"b", "c"}, bucketNames(result.Buckets))
	require.Equal(t, 8.0, result.Buckets[0].Values[0].Value)
	require.Equal(t, 9.0, result.Buckets[0].Values[1].Value)
	require.Equal(t, 8.5, result.Buckets[0].Values[2].Value)
	require.Equal(t, 9.0, result.Buckets[0].Values[3].Value)
	require.Equal(t, 1.0, result.Buckets[0].Values[4].Value)
	require.Nil(t, agg.Values[0].ValuesPool)
}

func TestMultiFieldMergePerSlotValuesPool(t *testing.T) {
	fields := []AggFieldArg{
		{Field: "v", Func: AggFuncMax},
		{Field: "pod", Func: AggFuncUniqueCount},
	}
	left := testMultiAgg(fields, multiAggRow{
		tokens: []string{"svc"},
		values: []AggRow{
			{Total: 1, Min: 1, Max: 1},
			{Total: 2, UniqueIDs: []uint32{0, 1}},
		},
	})
	right := testMultiAgg(fields, multiAggRow{
		tokens: []string{"svc"},
		values: []AggRow{
			{Total: 1, Min: 2, Max: 2},
			{Total: 2, UniqueIDs: []uint32{0, 1}},
		},
	})
	left.Values[1].ValuesPool = NewValuesPool([]string{"pod-a", "pod-b"})
	right.Values[1].ValuesPool = NewValuesPool([]string{"host-a", "host-b"})

	left.Merge([]AggregatableSamples{right}, multiFieldArgs(fields...))

	maxs := left.Values[0].Maxs.NewIter()
	require.True(t, maxs.Next())
	require.Equal(t, 2.0, maxs.Value())
	require.Equal(t, []string{"host-a", "host-b", "pod-a", "pod-b"}, left.Values[1].ValuesPoolSlice())
	require.Equal(t, [][]uint32{{0, 1, 2, 3}}, uniqueIDsValues(left.Values[1].UniqueIDs))
}

func TestMultiFieldMergeLimitNaNRankedColumn(t *testing.T) {
	fields := []AggFieldArg{
		{Field: "v", Func: AggFuncMax},
		{Field: "rps", Func: AggFuncAvg},
	}
	agg := testMultiAgg(fields,
		multiAggRow{tokens: []string{"a"}, values: []AggRow{
			{NotExists: 1},
			{Total: 1, Sum: 100},
		}},
		multiAggRow{tokens: []string{"b"}, values: []AggRow{
			{Total: 1, Min: 1, Max: 1},
			{NotExists: 1},
		}},
		multiAggRow{tokens: []string{"c"}, values: []AggRow{
			{Total: 1, Min: 2, Max: 2},
			{NotExists: 1},
		}},
	)

	args := multiFieldArgs(fields...)
	args.Limit = AggLimit{Limit: 2, Order: AggOrderAsc, OrderBy: 0}
	agg.mergeTerminal([]AggregatableSamples{testMultiAgg(fields)}, args)
	result := agg.Aggregate(args)

	// a has NaN max(v) and loses even in asc order, but NaN avg(rps) of b and c is kept.
	require.Equal(t, []string{"b", "c"}, bucketNames(result.Buckets))
	require.True(t, math.IsNaN(result.Buckets[0].Values[1].Value))
}

func TestMultiFieldAggregateNoLimitKeepsColumnarOrder(t *testing.T) {
	fields := []AggFieldArg{
		{Field: "v", Func: AggFuncMax},
		{Field: "rps", Func: AggFuncAvg},
	}
	agg := testMultiAgg(fields,
		multiAggRow{tokens: []string{"a"}, values: []AggRow{
			{Total: 1, Min: 1, Max: 1},
			{Total: 1, Sum: 10},
		}},
		multiAggRow{tokens: []string{"b"}, values: []AggRow{
			{Total: 1, Min: 2, Max: 2},
			{Total: 1, Sum: 30},
		}},
		multiAggRow{tokens: []string{"c"}, values: []AggRow{
			{Total: 1, Min: 3, Max: 3},
			{Total: 1, Sum: 20},
		}},
	)

	args := multiFieldArgs(fields...)
	args.Limit.Order = AggOrderDesc
	args.Limit.OrderBy = 1
	result := agg.Aggregate(args)
	require.Equal(t, []string{"a", "b", "c"}, bucketNames(result.Buckets))

	args.Limit = AggLimit{Limit: 3, Order: AggOrderDesc, OrderBy: 1}
	agg.mergeTerminal([]AggregatableSamples{testMultiAgg(fields)}, args)
	result = agg.Aggregate(args)
	require.Equal(t, []string{"b", "c", "a"}, bucketNames(result.Buckets))
}

func TestMultiFieldToCompressedSlots(t *testing.T) {
	fields := []AggFieldArg{
		{Field: "v", Func: AggFuncMax},
		{Field: "rps", Func: AggFuncAvg},
	}
	agg := testMultiAgg(fields,
		multiAggRow{tokens: []string{"a"}, values: []AggRow{
			{Total: 1, Min: 2, Max: 5},
			{Total: 2, Sum: 30},
		}},
		multiAggRow{tokens: []string{"b"}, values: []AggRow{
			{Total: 1, Min: 1, Max: 7},
			{Total: 1, Sum: 10},
		}},
	)

	agg.Tokens[0] = agg.Tokens[0].Compress(frontCoding{}, zstdCodec[[]byte]{})
	agg.Values[0].Totals = agg.Values[0].Totals.Compress(deltaBitpack{})
	agg.Values[1].Sums = agg.Values[1].Sums.Compress(zstdCodec[float64]{})

	result := agg.Aggregate(multiFieldArgs(fields...))
	require.Equal(t, []string{"a", "b"}, bucketNames(result.Buckets))
	require.Equal(t, 5.0, result.Buckets[0].Values[0].Value)
	require.Equal(t, 15.0, result.Buckets[0].Values[1].Value)
	require.Equal(t, 7.0, result.Buckets[1].Values[0].Value)
	require.Equal(t, 10.0, result.Buckets[1].Values[1].Value)
}

func TestMergeCompressedColumns(t *testing.T) {
	newQPR := func(rows ...testAggRow) *QPR {
		qpr := &QPR{Aggs: []AggregatableSamples{testAgg(AggFuncCount, rows...)}}
		agg := &qpr.Aggs[0]
		agg.Tokens[0] = agg.Tokens[0].Compress(frontCoding{}, zstdCodec[[]byte]{})
		agg.Values[0].Totals = agg.Values[0].Totals.Compress(deltaBitpack{})
		return qpr
	}

	left := newQPR(
		testAggRow{tokens: []string{"a"}, total: 2},
		testAggRow{tokens: []string{"c"}, total: 1},
	)
	right := newQPR(
		testAggRow{tokens: []string{"a"}, total: 3},
		testAggRow{tokens: []string{"b"}, total: 4},
	)

	dst := &QPR{}
	MergeQPRs(dst, []*QPR{left, right}, 10, 0, DocsOrderDesc)
	require.IsType(t, &compressedColumn[[]byte]{}, left.Aggs[0].Tokens[0])
	require.IsType(t, &compressedColumn[int64]{}, left.Aggs[0].Values[0].Totals)
	require.IsType(t, &StringColumn{}, dst.Aggs[0].Tokens[0])
	require.IsType(t, &Int64Column{}, dst.Aggs[0].Values[0].Totals)

	result := dst.Aggs[0].Aggregate(AggregateArgs{Func: AggFuncCount})
	require.Len(t, result.Buckets, 3)
	require.Equal(t, "a", result.Buckets[0].Name)
	require.Equal(t, float64(5), result.Buckets[0].Value)
	require.Equal(t, "b", result.Buckets[1].Name)
	require.Equal(t, float64(4), result.Buckets[1].Value)
	require.Equal(t, "c", result.Buckets[2].Name)
	require.Equal(t, float64(1), result.Buckets[2].Value)
}

func TestKWayMergeCompressedColumns(t *testing.T) {
	newQPR := func(token string, total int64) *QPR {
		agg := testAgg(AggFuncCount, testAggRow{tokens: []string{token}, total: total})
		agg.Tokens[0] = agg.Tokens[0].Compress(zstdCodec[[]byte]{})
		agg.Values[0].Totals = agg.Values[0].Totals.Compress(deltaBitpack{})
		return &QPR{Aggs: []AggregatableSamples{agg}}
	}

	dst := &QPR{}
	MergeQPRs(dst, []*QPR{
		newQPR("a", 1),
		newQPR("a", 2),
		newQPR("b", 3),
	}, 10, 0, DocsOrderDesc)

	require.Equal(t, []int64{3, 3}, totalsValues(dst.Aggs[0].Values[0].Totals))
	require.Equal(t, []AggBin{{Token: "a"}, {Token: "b"}}, aggBins(dst.Aggs[0]))
}

func TestMergeQPRsKWay(t *testing.T) {
	dstAgg := pooledAgg([]string{"error"},
		uniqueRowAt("a", 1, 2),
		uniqueRowAt("c", 1, 2),
	)
	dstAgg.NotExists = 1
	dst := &QPR{Aggs: []AggregatableSamples{dstAgg}}
	qprs := []*QPR{
		{Aggs: []AggregatableSamples{pooledAgg([]string{"info"},
			uniqueRow("b", 1, 0),
		)}},
		{Aggs: []AggregatableSamples{pooledAgg([]string{"error", "debug"},
			uniqueRowAt("c", 2, 2, 0),
			uniqueRow("b", 1, 1),
		)}},
		{Aggs: []AggregatableSamples{pooledAgg([]string{"error"},
			uniqueRow("a", 1, 0),
		)}},
	}
	qprs[0].Aggs[0].NotExists = 2
	qprs[1].Aggs[0].NotExists = 4

	MergeQPRs(dst, qprs, 10, 0, DocsOrderDesc)

	agg := dst.Aggs[0]
	assert.Equal(t, []string{"debug", "error", "info"}, agg.Values[0].ValuesPoolSlice())
	assert.Equal(t, int64(7), agg.NotExists)
	assert.Equal(t, []AggBin{
		{Token: "a", MID: 2},
		{Token: "c", MID: 2},
		{Token: "a"},
		{Token: "b"},
	}, aggBins(agg))

	assert.Equal(t, []testAggRow{
		{tokens: []string{"a"}, mid: 2, total: 1},
		uniqueRowAt("c", 3, 2, 1),
		uniqueRow("a", 1, 1),
		uniqueRow("b", 2, 0, 2),
	}, aggRows(agg))
}

func BenchmarkMergeQPRs_ReusingQPR(b *testing.B) {
	totalQPRs := uint64(100)
	qprSize := uint64(100)

	aggQpr := QPR{
		Histogram: make(map[MID]uint64),
		Aggs:      make([]AggregatableSamples, int(totalQPRs)),
	}

	for b.Loop() {
		b.StopTimer()
		qprs := make([]*QPR, totalQPRs)
		for i := range totalQPRs {
			qpr := getRandomQPR(qprSize)
			qprs[i] = &qpr
		}
		b.StartTimer()

		MergeQPRs(&aggQpr, qprs, 1000, 5, DocsOrderDesc)

		aggQpr.IDs = aggQpr.IDs[:0]
		aggQpr.Errors = aggQpr.Errors[:0]
		aggQpr.Total = 0

		clear(aggQpr.Histogram)

		for i := range aggQpr.Aggs {
			aggQpr.Aggs[i].Tokens = nil
			aggQpr.Aggs[i].MIDs = nil
			aggQpr.Aggs[i].Values = nil
			aggQpr.Aggs[i].NotExists = 0
		}
		aggQpr.Aggs = aggQpr.Aggs[:0]
	}
}

func getRandomQPR(size uint64) QPR {
	ids := make(IDSources, size)
	hists := make(map[MID]uint64)
	aggs := make([]AggregatableSamples, size)
	errs := make([]ErrorSource, 0)

	curTime := time.Now()

	getTime := func() time.Time {
		curTime = curTime.Add(500 * time.Microsecond)
		return curTime
	}

	for i := uint64(0); i < size; i++ {
		ids[i] = IDSource{ID: NewID(getTime(), i%10), Source: i}
	}

	for i := uint64(0); i < size; i++ {
		aggs[i] = aggSamplesFromMap(map[string]uint64{"_not_exists": 1})
	}

	for i := uint64(0); i < size; i++ {
		hists[NewID(getTime(), i%10).MID]++
	}

	for i := uint64(0); i < size; i++ {
		errs = append(errs, ErrorSource{ErrStr: "error", Source: i})
	}

	return QPR{
		IDs:       ids,
		Histogram: hists,
		Aggs:      aggs,
		Total:     size,
		Errors:    errs,
	}
}
