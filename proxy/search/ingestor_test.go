package search

import (
	"context"
	"errors"
	"sort"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/pkg/storeapi"
	"github.com/ozontech/seq-db/proxy/search/mock"
	"github.com/ozontech/seq-db/proxy/stores"
	"github.com/ozontech/seq-db/querytracer"
	"github.com/ozontech/seq-db/seq"
)

func aggValuesFromRows(fn seq.AggFunc, rows ...seq.AggRow) seq.AggValues {
	agg := seq.NewAggregatableSamples(fn, 1, len(rows))
	for _, row := range rows {
		agg.AppendRows([]string{""}, consts.DummyMID, []seq.AggRow{row})
	}
	return agg.Values[0]
}

func TestAggMin(t *testing.T) {
	searchIngestor := NewIngestor(Config{}, map[string]storeapi.StoreApiClient{})
	now, _ := time.Parse(time.RFC3339, "2050-01-01T10:00:00.000Z")

	ids := []seq.ID{
		seq.NewID(now.Add(time.Minute*15), 0),
		seq.NewID(now.Add(time.Minute*14), 0),
		seq.NewID(now.Add(time.Minute*10), 1),
		seq.NewID(now.Add(time.Minute*10), 0),
		seq.NewID(now.Add(time.Minute*5), 0),
		seq.NewID(now.Add(time.Minute*0), 0),
	}

	times, docs, _ := searchIngestor.aggregate(nil, nil, seq.TimeToMID(now.Add(time.Minute*15)), seq.DurationToMID(time.Minute*5), ids)
	assert.Equal(t, 4, len(docs), "wrong bucket count")
	assert.Equal(t, 3, docs[1], "wrong doc count")
	assert.Equal(t, 4, len(times), "wrong bucket count")
}

func TestAggHour(t *testing.T) {
	searchIngestor := NewIngestor(Config{}, map[string]storeapi.StoreApiClient{})
	now, _ := time.Parse(time.RFC3339, "2050-01-01T10:00:00.000Z")

	ids := []seq.ID{
		seq.NewID(now.Add(time.Minute+2), 0),
		seq.NewID(now.Add(time.Minute+1), 0),
		seq.NewID(now.Add(time.Minute-1), 0),
		seq.NewID(now.Add(time.Minute-2), 0),
	}

	times, docs, _ := searchIngestor.aggregate(nil, nil, seq.TimeToMID(now.Add(time.Hour)), seq.DurationToMID(time.Hour), ids)
	assert.Equal(t, 2, len(docs), "wrong bucket count")
	assert.Equal(t, 2, len(times), "wrong bucket count")
}

func TestAggValuesToQPR(t *testing.T) {
	values := []string{"a", "b"}

	t.Run("columns", func(t *testing.T) {
		tokens := seq.NewStringColumn(len(values))
		for _, v := range values {
			tokens.Append([]byte(v))
		}
		totals := seq.NewInt64Column(len(values))
		totals.Append(2)
		totals.Append(1)
		notExists := seq.NewInt64Column(len(values))
		notExists.Append(7)
		notExists.Append(8)
		sums := seq.NewFloat64Column(len(values))
		sums.Append(4)
		sums.Append(1)
		mins := seq.NewFloat64Column(len(values))
		mins.Append(1)
		mins.Append(1)
		maxs := seq.NewFloat64Column(len(values))
		maxs.Append(3)
		maxs.Append(1)
		encoded := &storeapi.SearchResponse_AggValues{
			Tokens: [][]byte{tokens.Pack()},
			Fields: []*storeapi.SearchResponse_AggFieldValues{{
				ColumnsMask: seq.AggFunc(seq.AggFuncSum).RequiredValueColumns().Mask(),
				Totals:      totals.Pack(),
				NotExists:   notExists.Pack(),
				Sums:        sums.Pack(),
				Mins:        mins.Pack(),
				Maxs:        maxs.Pack(),
				Quantiles:   (&seq.ArraysColumn[float64]{}).Pack(),
				UniqueIds:   (&seq.ArraysColumn[uint32]{}).Pack(),
			}},
		}

		agg, err := aggValuesToQPR(encoded)
		assert.NoError(t, err)
		requireAggTokens(t, &agg, values...)
	})

	t.Run("unused array columns are optional", func(t *testing.T) {
		tokens := seq.NewStringColumn(len(values))
		for _, v := range values {
			tokens.Append([]byte(v))
		}
		totals := seq.NewInt64Column(len(values))
		totals.Append(2)
		totals.Append(1)
		notExists := seq.NewInt64Column(len(values))
		notExists.Append(7)
		notExists.Append(8)
		sums := seq.NewFloat64Column(len(values))
		sums.Append(4)
		sums.Append(1)
		mins := seq.NewFloat64Column(len(values))
		mins.Append(1)
		mins.Append(1)
		maxs := seq.NewFloat64Column(len(values))
		maxs.Append(3)
		maxs.Append(1)
		encoded := &storeapi.SearchResponse_AggValues{
			Tokens: [][]byte{tokens.Pack()},
			Fields: []*storeapi.SearchResponse_AggFieldValues{{
				ColumnsMask: seq.AggFunc(seq.AggFuncSum).RequiredValueColumns().Mask(),
				Totals:      totals.Pack(),
				NotExists:   notExists.Pack(),
				Sums:        sums.Pack(),
			}},
		}

		_, err := aggValuesToQPR(encoded)
		assert.NoError(t, err)
	})

	t.Run("mids", func(t *testing.T) {
		tokens := seq.NewStringColumn(len(values))
		for _, v := range values {
			tokens.Append([]byte(v))
		}
		mids := seq.NewInt64Column(len(values))
		mids.Append(2)
		mids.Append(1)
		totals := seq.NewInt64Column(len(values))
		totals.Append(2)
		totals.Append(1)
		encoded := &storeapi.SearchResponse_AggValues{
			Tokens: [][]byte{tokens.Pack()},
			Mids:   mids.Pack(),
			Fields: []*storeapi.SearchResponse_AggFieldValues{{
				ColumnsMask: seq.AggFunc(seq.AggFuncCount).RequiredValueColumns().Mask(),
				Totals:      totals.Pack(),
				NotExists:   seq.NewInt64Column(0).Pack(),
				Sums:        seq.NewFloat64Column(0).Pack(),
				Mins:        seq.NewFloat64Column(0).Pack(),
				Maxs:        seq.NewFloat64Column(0).Pack(),
				Quantiles:   (&seq.ArraysColumn[float64]{}).Pack(),
				UniqueIds:   (&seq.ArraysColumn[uint32]{}).Pack(),
			}},
		}

		agg, err := aggValuesToQPR(encoded)
		assert.NoError(t, err)
		var got []seq.MID
		it := agg.MIDs.NewIter()
		for it.Next() {
			got = append(got, seq.MID(it.Value()))
		}
		assert.Equal(t, []seq.MID{2, 1}, got)
	})

	t.Run("multiple token columns", func(t *testing.T) {
		firstTokens := seq.NewStringColumn(len(values))
		firstTokens.Append([]byte("a"))
		firstTokens.Append([]byte("b"))
		secondTokens := seq.NewStringColumn(len(values))
		secondTokens.Append([]byte("z"))
		secondTokens.Append([]byte("a"))
		totals := seq.NewInt64Column(len(values))
		totals.Append(2)
		totals.Append(1)
		encoded := &storeapi.SearchResponse_AggValues{
			Tokens: [][]byte{
				firstTokens.Pack(),
				secondTokens.Pack(),
			},
			Fields: []*storeapi.SearchResponse_AggFieldValues{{
				ColumnsMask: seq.AggFunc(seq.AggFuncCount).RequiredValueColumns().Mask(),
				Totals:      totals.Pack(),
				NotExists:   seq.NewEmptyInt64Column().Pack(),
				Sums:        seq.NewFloat64Column(0).Pack(),
				Mins:        seq.NewFloat64Column(0).Pack(),
				Maxs:        seq.NewFloat64Column(0).Pack(),
				Quantiles:   (&seq.ArraysColumn[float64]{}).Pack(),
				UniqueIds:   (&seq.ArraysColumn[uint32]{}).Pack(),
			}},
		}

		agg, err := aggValuesToQPR(encoded)
		assert.NoError(t, err)
		require.Len(t, agg.Tokens, 2)
		require.Equal(t, 2, agg.Count())
		require.Equal(t, []string{"a", "b"}, stringColumnRows(t, agg.Tokens[0]))
		require.Equal(t, []string{"z", "a"}, stringColumnRows(t, agg.Tokens[1]))
	})

	t.Run("invalid token column is rejected", func(t *testing.T) {
		encoded := &storeapi.SearchResponse_AggValues{
			Tokens: [][]byte{[]byte("ab")},
			Fields: []*storeapi.SearchResponse_AggFieldValues{{
				ColumnsMask: seq.AggFunc(seq.AggFuncSum).RequiredValueColumns().Mask(),
			}},
		}
		_, err := aggValuesToQPR(encoded)
		assert.ErrorContains(t, err, "not enough data")
	})

	t.Run("mismatched mids are rejected", func(t *testing.T) {
		tokens := seq.NewStringColumn(len(values))
		for _, v := range values {
			tokens.Append([]byte(v))
		}
		mids := seq.NewInt64Column(1)
		mids.Append(1)
		slotValues := aggValuesFromRows(seq.AggFuncSum, seq.AggRow{})
		encoded := &storeapi.SearchResponse_AggValues{
			Tokens: [][]byte{tokens.Pack()},
			Mids:   mids.Pack(),
			Fields: []*storeapi.SearchResponse_AggFieldValues{{
				ColumnsMask: seq.AggFunc(seq.AggFuncSum).RequiredValueColumns().Mask(),
				Totals:      slotValues.Totals.Pack(),
				NotExists:   slotValues.NotExists.Pack(),
				Sums:        slotValues.Sums.Pack(),
				Mins:        slotValues.Mins.Pack(),
				Maxs:        slotValues.Maxs.Pack(),
				Quantiles:   slotValues.Quantiles.Pack(),
				UniqueIds:   slotValues.UniqueIDs.Pack(),
			}},
		}

		_, err := aggValuesToQPR(encoded)
		assert.ErrorContains(t, err, "invalid mids column length")
	})
}

func TestAggValuesToQPRAllColumns(t *testing.T) {
	funcs := []seq.AggFunc{
		seq.AggFuncCount,
		seq.AggFuncSum,
		seq.AggFuncMin,
		seq.AggFuncMax,
		seq.AggFuncAvg,
		seq.AggFuncQuantile,
		seq.AggFuncUnique,
		seq.AggFuncUniqueCount,
	}

	for _, fn := range funcs {
		t.Run(fn.String(), func(t *testing.T) {
			tokens := seq.NewStringColumn(1)
			tokens.Append([]byte("a"))
			values := aggValuesFromRows(fn, seq.AggRow{
				Total:     1,
				NotExists: 2,
				Sum:       3,
				Min:       4,
				Max:       5,
				Quantiles: []float64{6},
				UniqueIDs: []uint32{7},
			})
			encoded := &storeapi.SearchResponse_AggValues{
				Tokens: [][]byte{tokens.Pack()},
				Fields: []*storeapi.SearchResponse_AggFieldValues{{
					ColumnsMask: fn.RequiredValueColumns().Mask(),
					Totals:      values.Totals.Pack(),
					NotExists:   values.NotExists.Pack(),
					Sums:        values.Sums.Pack(),
					Mins:        values.Mins.Pack(),
					Maxs:        values.Maxs.Pack(),
					Quantiles:   values.Quantiles.Pack(),
					UniqueIds:   values.UniqueIDs.Pack(),
				}},
			}
			if fn == seq.AggFuncUniqueCount {
				encoded.Fields[0].ValuesPoolColumn = seq.NewValuesPool([]string{"value"}).Pack()
			}

			agg, err := aggValuesToQPR(encoded)
			require.NoError(t, err)
			require.Equal(t, 1, agg.Count())
			require.Equal(t, fn.RequiredValueColumns(), agg.Values[0].Columns)
			require.Equal(t, values.Totals.Len(), agg.Values[0].Totals.Len())
			require.Equal(t, values.NotExists.Len(), agg.Values[0].NotExists.Len())
			require.Equal(t, values.Sums.Len(), agg.Values[0].Sums.Len())
			require.Equal(t, values.Mins.Len(), agg.Values[0].Mins.Len())
			require.Equal(t, values.Maxs.Len(), agg.Values[0].Maxs.Len())
			require.Equal(t, values.Quantiles.Len(), agg.Values[0].Quantiles.Len())
			require.Equal(t, values.UniqueIDs.Len(), agg.Values[0].UniqueIDs.Len())
			if fn == seq.AggFuncUniqueCount {
				require.Equal(t, []string{"value"}, agg.Values[0].ValuesPoolSlice())
			} else {
				require.Nil(t, agg.Values[0].ValuesPoolSlice())
			}
		})
	}
}

func TestAggValuesToQPRPerSlotValuesPool(t *testing.T) {
	tokens := seq.NewStringColumn(1)
	tokens.Append([]byte("svc"))
	slots := []seq.AggValueColumns{
		seq.AggFunc(seq.AggFuncUniqueCount).RequiredValueColumns(),
		seq.AggFunc(seq.AggFuncUniqueCount).RequiredValueColumns(),
	}
	first := seq.NewAggValues(slots[0], 1)
	first.Totals.Append(1)
	first.NotExists.Append(0)
	first.UniqueIDs.Append([]uint32{0})
	second := seq.NewAggValues(slots[1], 1)
	second.Totals.Append(1)
	second.NotExists.Append(0)
	second.UniqueIDs.Append([]uint32{0})

	encoded := &storeapi.SearchResponse_AggValues{
		Tokens: [][]byte{tokens.Pack()},
		Fields: []*storeapi.SearchResponse_AggFieldValues{
			{
				ColumnsMask:      slots[0].Mask(),
				Totals:           first.Totals.Pack(),
				NotExists:        first.NotExists.Pack(),
				UniqueIds:        first.UniqueIDs.Pack(),
				ValuesPoolColumn: seq.NewValuesPool([]string{"pod-a"}).Pack(),
			},
			{
				ColumnsMask:      slots[1].Mask(),
				Totals:           second.Totals.Pack(),
				NotExists:        second.NotExists.Pack(),
				UniqueIds:        second.UniqueIDs.Pack(),
				ValuesPoolColumn: seq.NewValuesPool([]string{"host-a"}).Pack(),
			},
		},
	}

	agg, err := aggValuesToQPR(encoded)
	require.NoError(t, err)
	require.Len(t, agg.Values, 2)
	require.Equal(t, []string{"pod-a"}, agg.Values[0].ValuesPoolSlice())
	require.Equal(t, []string{"host-a"}, agg.Values[1].ValuesPoolSlice())
}

func TestAggValuesToQPRCompressedValuesPool(t *testing.T) {
	tokens := seq.NewStringColumn(1)
	tokens.Append([]byte("svc"))
	agg := seq.NewAggregatableSamples(seq.AggFuncUniqueCount, 1, 1)
	agg.AppendRows([]string{"svc"}, consts.DummyMID, []seq.AggRow{{
		Total:     2,
		UniqueIDs: []uint32{0, 1},
	}})
	agg.Values[0].ValuesPool = seq.NewValuesPool([]string{"pod-a", "pod-b"})
	qpr := &seq.QPR{Aggs: []seq.AggregatableSamples{*agg}}
	qpr.ToCompressed()

	encoded := &storeapi.SearchResponse_AggValues{
		Tokens: [][]byte{tokens.Pack()},
		Fields: []*storeapi.SearchResponse_AggFieldValues{{
			ColumnsMask:      seq.AggFunc(seq.AggFuncUniqueCount).RequiredValueColumns().Mask(),
			Totals:           qpr.Aggs[0].Values[0].Totals.Pack(),
			NotExists:        qpr.Aggs[0].Values[0].NotExists.Pack(),
			UniqueIds:        qpr.Aggs[0].Values[0].UniqueIDs.Pack(),
			ValuesPoolColumn: qpr.Aggs[0].Values[0].ValuesPool.Pack(),
		}},
	}

	actual, err := aggValuesToQPR(encoded)
	require.NoError(t, err)
	require.Equal(t, []string{"pod-a", "pod-b"}, actual.Values[0].ValuesPoolSlice())
	require.Equal(t, [][]uint32{{0, 1}}, uniqueIDsColumnValues(actual.Values[0].UniqueIDs))
}

func uniqueIDsColumnValues(col seq.Column[[]uint32]) [][]uint32 {
	values := make([][]uint32, 0, col.Len())
	it := col.NewIter()
	for it.Next() {
		values = append(values, it.Value())
	}
	return values
}

func TestAggValuesToQPRRejectsMissingValuesPool(t *testing.T) {
	tokens := seq.NewStringColumn(1)
	tokens.Append([]byte("a"))
	totals := seq.NewInt64Column(1)
	totals.Append(1)
	notExists := seq.NewInt64Column(1)
	uniqueIDs := seq.NewArraysColumn[uint32](1)
	uniqueIDs.Append([]uint32{0})
	encoded := &storeapi.SearchResponse_AggValues{
		Tokens: [][]byte{tokens.Pack()},
		Fields: []*storeapi.SearchResponse_AggFieldValues{{
			ColumnsMask: seq.AggFunc(seq.AggFuncUniqueCount).RequiredValueColumns().Mask(),
			Totals:      totals.Pack(),
			NotExists:   notExists.Pack(),
			UniqueIds:   uniqueIDs.Pack(),
		}},
	}

	_, err := aggValuesToQPR(encoded)
	require.ErrorContains(t, err, "decode slot 0 values pool: column is missing")
}

func TestResponseToQPRLegacyAggregation(t *testing.T) {
	now := time.Unix(1000000, 0)
	resp := &storeapi.SearchResponse{
		Aggs: []*storeapi.SearchResponse_Agg{{
			Timeseries: []*storeapi.SearchResponse_Bin{
				{
					Label: "b",
					Ts:    timestamppb.New(now),
					Hist: &storeapi.SearchResponse_Histogram{
						Total:  2,
						Values: []uint32{3, 3},
					},
				},
				{
					Label: "a",
					Ts:    timestamppb.New(now),
					Hist: &storeapi.SearchResponse_Histogram{
						Total:  1,
						Values: []uint32{3},
					},
				},
				{
					Label: "z",
					Ts:    timestamppb.New(now.Add(-time.Minute)),
					Hist: &storeapi.SearchResponse_Histogram{
						Total: 4,
					},
				},
			},
			NotExists: 7,
			ValuesPool: []string{
				"value",
			},
		}},
	}

	qpr, err := responseToQPR(resp, 11, false, []AggQuery{{Func: seq.AggFuncUniqueCount}})
	require.NoError(t, err)
	require.Len(t, qpr.Aggs, 1)

	agg := qpr.Aggs[0]
	require.Equal(t, seq.AggFunc(seq.AggFuncUniqueCount).RequiredValueColumns(), agg.Values[0].Columns)
	require.Equal(t, int64(7), agg.NotExists)
	require.Equal(t, []string{"value"}, agg.Values[0].ValuesPoolSlice())

	var tokens []string
	it := agg.Tokens[0].NewIter()
	for it.Next() {
		tokens = append(tokens, string(it.Value()))
	}
	require.Equal(t, []string{"a", "b", "z"}, tokens)

	mids := agg.MIDs.NewIter()
	rows := agg.Values[0].NewAggBinIter()
	rows.Next()
	mids.Next()
	require.Equal(t, seq.MID(now.UnixNano()), seq.MID(mids.Value()))
	require.Equal(t, []uint32{3}, rows.Row().UniqueIDs)
	mids.Next()
	mids.Next()
	require.Equal(t, seq.MID(now.Add(-time.Minute).UnixNano()), seq.MID(mids.Value()))
}

func TestResponseToQPRLegacyWithoutAggFuncs(t *testing.T) {
	now := time.Unix(1000000, 0)
	resp := &storeapi.SearchResponse{
		Aggs: []*storeapi.SearchResponse_Agg{{
			Timeseries: []*storeapi.SearchResponse_Bin{{
				Label: "zero",
				Ts:    timestamppb.New(now),
				Hist: &storeapi.SearchResponse_Histogram{
					Total: 1,
				},
			}},
		}},
	}

	qpr, err := responseToQPR(resp, 11, false, nil)
	require.Nil(t, qpr)
	require.ErrorContains(t, err, "legacy format")
}

func TestResponseToQPRLegacyRequestedNumericAggregation(t *testing.T) {
	now := time.Unix(1000000, 0)
	resp := &storeapi.SearchResponse{
		Aggs: []*storeapi.SearchResponse_Agg{{
			Timeseries: []*storeapi.SearchResponse_Bin{{
				Label: "zero",
				Ts:    timestamppb.New(now),
				Hist: &storeapi.SearchResponse_Histogram{
					Total: 1,
				},
			}},
		}},
	}
	sr := &SearchRequest{
		AggQ: []AggQuery{{Func: seq.AggFuncMin}},
	}

	qpr, err := responseToQPR(resp, 11, false, sr.AggQ)
	require.NoError(t, err)
	require.Len(t, qpr.Aggs, 1)

	agg := qpr.Aggs[0]
	require.Equal(t, seq.AggFunc(seq.AggFuncMin).RequiredValueColumns(), agg.Values[0].Columns)

	result := agg.Aggregate(seq.AggregateArgs{Func: seq.AggFuncMin})
	require.Len(t, result.Buckets, 1)
	require.Equal(t, 0.0, result.Buckets[0].Value)
}

func TestMixedLegacyColumnarUniqueCountMerge(t *testing.T) {
	legacyResp := &storeapi.SearchResponse{
		Aggs: []*storeapi.SearchResponse_Agg{{
			Timeseries: []*storeapi.SearchResponse_Bin{{
				Label: "svc",
				Ts:    timestamppb.New(time.Unix(0, 0)),
				Hist: &storeapi.SearchResponse_Histogram{
					Total:  2,
					Values: []uint32{0, 1},
				},
			}},
			ValuesPool: []string{"pod-a", "pod-b"},
		}},
	}
	legacyQPR, err := responseToQPR(legacyResp, 1, false, []AggQuery{{Func: seq.AggFuncUniqueCount}})
	require.NoError(t, err)

	tokens := seq.NewStringColumn(1)
	tokens.Append([]byte("svc"))
	totals := seq.NewInt64Column(1)
	totals.Append(2)
	notExists := seq.NewInt64Column(1)
	notExists.Append(0)
	uniqueIds := seq.NewArraysColumn[uint32](0)
	uniqueIds.Append([]uint32{0, 1})
	columnarResp := &storeapi.SearchResponse{
		Aggs: []*storeapi.SearchResponse_Agg{{
			Values: &storeapi.SearchResponse_AggValues{
				Tokens: [][]byte{tokens.Pack()},
				Fields: []*storeapi.SearchResponse_AggFieldValues{{
					ColumnsMask:      seq.AggFunc(seq.AggFuncUniqueCount).RequiredValueColumns().Mask(),
					Totals:           totals.Pack(),
					NotExists:        notExists.Pack(),
					UniqueIds:        uniqueIds.Pack(),
					ValuesPoolColumn: seq.NewValuesPool([]string{"pod-c", "pod-d"}).Pack(),
				}},
			},
		}},
	}
	columnarQPR, err := responseToQPR(columnarResp, 2, false, []AggQuery{{Func: seq.AggFuncUniqueCount}})
	require.NoError(t, err)

	mergeAndAggregate := func(qprs []*seq.QPR) []seq.AggregationResult {
		dst := &seq.QPR{}
		for _, qpr := range qprs {
			seq.MergeQPRs(dst, []*seq.QPR{qpr}, 0, 0, 0)
		}
		return dst.Aggregate([]seq.AggregateArgs{{Func: seq.AggFuncUniqueCount}})
	}

	for _, tc := range []struct {
		name string
		qprs []*seq.QPR
	}{
		{"legacy first", []*seq.QPR{legacyQPR, columnarQPR}},
		{"columnar first", []*seq.QPR{columnarQPR, legacyQPR}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := mergeAndAggregate(tc.qprs)
			require.Len(t, result, 1)
			require.Len(t, result[0].Buckets, 1)
			require.Equal(t, "svc", result[0].Buckets[0].Name)
			require.Equal(t, float64(4), result[0].Buckets[0].Value)
		})
	}
}

func TestResponseToQPRReturnsAggregationDecodeError(t *testing.T) {
	resp := &storeapi.SearchResponse{
		Aggs: []*storeapi.SearchResponse_Agg{{
			Values: &storeapi.SearchResponse_AggValues{
				Tokens: [][]byte{[]byte("invalid")},
			},
		}},
	}

	qpr, err := responseToQPR(resp, 11, false, nil)
	require.Nil(t, qpr)
	require.ErrorContains(t, err, "decode aggregation 0")
	require.ErrorContains(t, err, "decode token column 0")
}

func TestResponseToQPRRejectsLegacyMultiFieldAggregation(t *testing.T) {
	now := time.Unix(1000000, 0)
	resp := &storeapi.SearchResponse{
		Aggs: []*storeapi.SearchResponse_Agg{{
			Timeseries: []*storeapi.SearchResponse_Bin{{
				Label: "svc",
				Ts:    timestamppb.New(now),
				Hist:  &storeapi.SearchResponse_Histogram{Total: 1},
			}},
		}},
	}
	reqAggs := []AggQuery{{
		GroupBy: "service",
		Fields: []AggField{
			{Field: "v", Func: seq.AggFuncMax},
			{Func: seq.AggFuncCount},
		},
	}}

	qpr, err := responseToQPR(resp, 11, false, reqAggs)
	require.Nil(t, qpr)
	require.ErrorContains(t, err, "answered in the legacy format by a store that does not support multi-field aggregations")
}

func TestAggValuesToQPRZeroRows(t *testing.T) {
	encoded := &storeapi.SearchResponse_AggValues{
		Tokens: [][]byte{seq.NewStringColumn(0).Pack()},
		Fields: []*storeapi.SearchResponse_AggFieldValues{{
			ColumnsMask: seq.AggFunc(seq.AggFuncQuantile).RequiredValueColumns().Mask(),
			Totals:      seq.NewEmptyInt64Column().Pack(),
			NotExists:   seq.NewEmptyInt64Column().Pack(),
			Sums:        seq.NewFloat64Column(0).Pack(),
			Mins:        seq.NewFloat64Column(0).Pack(),
			Maxs:        seq.NewFloat64Column(0).Pack(),
			Quantiles:   (&seq.ArraysColumn[float64]{}).Pack(),
			UniqueIds:   (&seq.ArraysColumn[uint32]{}).Pack(),
		}},
	}

	agg, err := aggValuesToQPR(encoded)
	require.NoError(t, err)
	require.Zero(t, agg.Count())

	result := agg.Aggregate(seq.AggregateArgs{
		Func:      seq.AggFuncQuantile,
		Quantiles: []float64{0.5},
	})
	require.Empty(t, result.Buckets)
	require.Zero(t, result.NotExists)
}

func TestAggValuesToQPRZeroRowsUniqueCount(t *testing.T) {
	encoded := &storeapi.SearchResponse_AggValues{
		Tokens: [][]byte{seq.NewStringColumn(0).Pack()},
		Fields: []*storeapi.SearchResponse_AggFieldValues{{
			ColumnsMask: seq.AggFunc(seq.AggFuncUniqueCount).RequiredValueColumns().Mask(),
			Totals:      seq.NewEmptyInt64Column().Pack(),
			NotExists:   seq.NewEmptyInt64Column().Pack(),
			UniqueIds:   (&seq.ArraysColumn[uint32]{}).Pack(),
		}},
	}

	agg, err := aggValuesToQPR(encoded)
	require.NoError(t, err)
	require.Zero(t, agg.Count())

	result := agg.Aggregate(seq.AggregateArgs{Func: seq.AggFuncUniqueCount})
	require.Empty(t, result.Buckets)
	require.Zero(t, result.NotExists)
}

func stringColumnRows(t *testing.T, column seq.Column[[]byte]) []string {
	t.Helper()
	var rows []string
	it := column.NewIter()
	for it.Next() {
		rows = append(rows, string(it.Value()))
	}
	return rows
}

func requireAggTokens(t *testing.T, agg *seq.AggregatableSamples, want ...string) {
	t.Helper()
	assert.Equal(t, seq.AggFunc(seq.AggFuncSum).RequiredValueColumns(), agg.Values[0].Columns)
	assert.Nil(t, agg.MIDs)
	totals := []int64{}
	totalsIt := agg.Values[0].Totals.NewIter()
	for totalsIt.Next() {
		totals = append(totals, totalsIt.Value())
	}
	assert.Equal(t, []int64{2, 1}, totals)
	notExists := []int64{}
	notExistsIt := agg.Values[0].NotExists.NewIter()
	for notExistsIt.Next() {
		notExists = append(notExists, notExistsIt.Value())
	}
	assert.Equal(t, []int64{7, 8}, notExists)
	require.Equal(t, []float64{4, 1}, sumsFromColumn(agg.Values[0].Sums))

	var got []string
	it := agg.Tokens[0].NewIter()
	for it.Next() {
		got = append(got, string(it.Value()))
	}
	assert.Equal(t, want, got)
}

func sumsFromColumn(column seq.Column[float64]) []float64 {
	var got []float64
	it := column.NewIter()
	for it.Next() {
		got = append(got, it.Value())
	}
	return got
}

func TestSearchHostProxyProtocol(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	client := mock.NewMockStoreApiClient(ctrl)
	si := NewIngestor(Config{}, map[string]storeapi.StoreApiClient{"store-1": client})

	var seenVersions []string
	resp := &storeapi.SearchResponse{Total: 1}
	call := func(ctx context.Context, _ *storeapi.SearchRequest, _ ...grpc.CallOption) (*storeapi.SearchResponse, error) {
		md, _ := metadata.FromOutgoingContext(ctx)
		seenVersions = append(seenVersions, md.Get(consts.ProxyProtocolVersionHeader)[0])
		return resp, nil
	}
	client.EXPECT().Search(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(call).Times(1)

	got, _, err := si.searchHost(context.Background(), &storeapi.SearchRequest{}, "store-1")
	require.NoError(t, err)
	require.Equal(t, resp, got)
	require.Equal(t, []string{"2"}, seenVersions)
}

func TestStatus(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	store1Mock := newStoreMock(ctx, ctrl, time.UnixMilli(999))
	store2Mock := newStoreMock(ctx, ctrl, time.UnixMilli(888))
	store3Mock := newStoreMock(ctx, ctrl, time.UnixMilli(777))
	store4Mock := newErrorStoreMock(ctx, ctrl)

	searchIngestor := NewIngestor(
		Config{
			HotReadStores: &stores.Stores{Shards: [][]string{{"store1"}, {"store2"}}},
			ReadStores:    &stores.Stores{Shards: [][]string{{"store3"}}},
			HotStores:     &stores.Stores{Shards: [][]string{{"store2"}}},
			WriteStores:   &stores.Stores{Shards: [][]string{{"store4"}, {"store5"}}},
		},
		map[string]storeapi.StoreApiClient{
			"store1": store1Mock,
			"store2": store2Mock,
			"store3": store3Mock,
			"store4": store4Mock,
		},
	)

	res := searchIngestor.Status(ctx)

	// we need to sort stores slice because requests are async an can be in any order
	sort.Slice(res.Stores, func(i, j int) bool {
		return res.Stores[i].Host < res.Stores[j].Host
	})

	oldestStorageTime := time.UnixMilli(777).UTC()

	assert.Equal(t, &IngestorStatus{
		NumberOfStores:    5,
		OldestStorageTime: &oldestStorageTime,
		Stores: []StoreStatus{
			{Host: "store1", OldestTime: time.UnixMilli(999).UTC()},
			{Host: "store2", OldestTime: time.UnixMilli(888).UTC()},
			{Host: "store3", OldestTime: time.UnixMilli(777).UTC()},
			{Host: "store4", OldestTime: time.Time{}, Error: "some error"},
			{Host: "store5", OldestTime: time.Time{}, Error: "no client for host: store5"},
		},
	}, res)
}

func TestStatusError(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	errorMock1 := newErrorStoreMock(ctx, ctrl)
	errorMock2 := newErrorStoreMock(ctx, ctrl)

	searchIngestor := NewIngestor(
		Config{
			HotReadStores: &stores.Stores{Shards: [][]string{{"store1"}}},
			ReadStores:    &stores.Stores{Shards: [][]string{{"store2"}}},
			HotStores:     &stores.Stores{Shards: [][]string{}},
			WriteStores:   &stores.Stores{Shards: [][]string{}},
		},
		map[string]storeapi.StoreApiClient{
			"store1": errorMock1,
			"store2": errorMock2,
		},
	)

	res := searchIngestor.Status(ctx)

	// we need to sort stores slice because requests are async an can be in any order
	sort.Slice(res.Stores, func(i, j int) bool {
		return res.Stores[i].Host < res.Stores[j].Host
	})

	assert.Equal(t, &IngestorStatus{
		NumberOfStores:    2,
		OldestStorageTime: nil,
		Stores: []StoreStatus{
			{Host: "store1", OldestTime: time.Time{}, Error: "some error"},
			{Host: "store2", OldestTime: time.Time{}, Error: "some error"},
		},
	}, res)
}

func newStoreMock(
	ctx context.Context,
	ctrl *gomock.Controller,
	oldestTime time.Time,
) *mock.MockStoreApiClient {
	m := mock.NewMockStoreApiClient(ctrl)
	m.EXPECT().
		Status(ctx, &storeapi.StatusRequest{}).
		Return(&storeapi.StatusResponse{OldestTime: timestamppb.New(oldestTime)}, nil).Times(1)
	return m
}

func newErrorStoreMock(
	ctx context.Context,
	ctrl *gomock.Controller,
) *mock.MockStoreApiClient {
	m := mock.NewMockStoreApiClient(ctrl)
	m.EXPECT().
		Status(ctx, &storeapi.StatusRequest{}).
		Return(nil, errors.New("some error")).Times(1)
	return m
}

func TestSearchTracer(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)

	store1Mock := mock.NewMockStoreApiClient(ctrl)
	store1Mock.EXPECT().Search(gomock.Any(), gomock.Any(), gomock.Any()).Return(&storeapi.SearchResponse{
		Explain: &storeapi.ExplainEntry{
			Message: "store/Search 1",
		},
	}, nil).Times(1)

	store2Mock := mock.NewMockStoreApiClient(ctrl)
	store2Mock.EXPECT().Search(gomock.Any(), gomock.Any(), gomock.Any()).Return(&storeapi.SearchResponse{
		Explain: &storeapi.ExplainEntry{
			Message: "store/Search 2",
		},
	}, nil).Times(1)

	store3Mock := mock.NewMockStoreApiClient(ctrl)
	store3Mock.EXPECT().Search(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, errors.New("some error")).Times(1)

	searchIngestor := NewIngestor(
		Config{
			HotReadStores: &stores.Stores{Shards: [][]string{{"store1"}, {"store2"}, {"store3"}}},
			ReadStores:    &stores.Stores{Shards: [][]string{}},
			HotStores:     &stores.Stores{Shards: [][]string{}},
			WriteStores:   &stores.Stores{Shards: [][]string{}},
		},
		map[string]storeapi.StoreApiClient{
			"store1": store1Mock,
			"store2": store2Mock,
			"store3": store3Mock,
		},
	)

	tr := querytracer.New(true, "test")
	_, _, _, _ = searchIngestor.Search(ctx, &SearchRequest{Q: []byte("*"), Explain: true, Size: 10}, tr)
	tr.Done()

	expected := &querytracer.Span{
		Message: "test",
		Children: []*querytracer.Span{
			{
				Message: "proxy/searchShard",
				Children: []*querytracer.Span{
					{Message: "Making search request to store1"},
					{Message: "store/Search 1"},
				},
			},
			{
				Message: "proxy/searchShard",
				Children: []*querytracer.Span{
					{Message: "Making search request to store2"},
					{Message: "store/Search 2"},
				},
			},
			{
				Message: "proxy/searchShard",
				Children: []*querytracer.Span{
					{Message: "Making search request to store3"},
					{Message: "Got error from store3: some error"},
				},
			},
		},
	}

	assert.Equal(t, expected, zeroDurationsInSpan(tr.ToSpan()))
}

func zeroDurationsInSpan(s *querytracer.Span) *querytracer.Span {
	s.Duration = 0
	for _, c := range s.Children {
		zeroDurationsInSpan(c)
	}
	return s
}
