package proxyapi

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/pkg/seqproxyapi/v1"
	"github.com/ozontech/seq-db/seq"
)

func TestValidateAggMultiField(t *testing.T) {
	field := func(field string, fn seq.AggFunc, quantiles ...float64) *seqproxyapi.AggField {
		return &seqproxyapi.AggField{
			Field:     field,
			Func:      seqproxyapi.AggFunc(fn),
			Quantiles: quantiles,
		}
	}

	tests := []struct {
		name    string
		agg     *seqproxyapi.AggQuery
		wantErr string
	}{
		{
			name: "multi-field with group_by",
			agg: &seqproxyapi.AggQuery{
				GroupBy: "service",
				Fields: []*seqproxyapi.AggField{
					field("ts", seq.AggFuncMax),
					field("rps", seq.AggFuncAvg),
				},
			},
		},
		{
			name: "multi-field without group_by",
			agg: &seqproxyapi.AggQuery{
				Fields: []*seqproxyapi.AggField{field("ts", seq.AggFuncMax)},
			},
			wantErr: "'groupBy' must be set for multi-field aggregation",
		},
		{
			name: "fields mixed with deprecated field",
			agg: &seqproxyapi.AggQuery{
				GroupBy: "service",
				Field:   "ts",
				Fields:  []*seqproxyapi.AggField{field("rps", seq.AggFuncAvg)},
			},
			wantErr: "deprecated 'field', 'func' and 'quantiles' must not be mixed with 'fields'",
		},
		{
			name: "fields mixed with deprecated quantiles",
			agg: &seqproxyapi.AggQuery{
				GroupBy:   "service",
				Quantiles: []float64{0.5},
				Fields:    []*seqproxyapi.AggField{field("rps", seq.AggFuncAvg)},
			},
			wantErr: "deprecated 'field', 'func' and 'quantiles' must not be mixed with 'fields'",
		},
		{
			name: "count field with a field name",
			agg: &seqproxyapi.AggQuery{
				GroupBy: "service",
				Fields:  []*seqproxyapi.AggField{field("ts", seq.AggFuncCount)},
			},
			wantErr: "'field' must not be set for the count function",
		},
		{
			name: "unique is rejected",
			agg: &seqproxyapi.AggQuery{
				GroupBy: "service",
				Fields:  []*seqproxyapi.AggField{field("ts", seq.AggFuncUnique)},
			},
			wantErr: "'unique' function is not supported in multi-field aggregation",
		},
		{
			name: "numeric field without a name",
			agg: &seqproxyapi.AggQuery{
				GroupBy: "service",
				Fields:  []*seqproxyapi.AggField{field("", seq.AggFuncAvg)},
			},
			wantErr: "'field' must be set",
		},
		{
			name: "quantile field without quantiles",
			agg: &seqproxyapi.AggQuery{
				GroupBy: "service",
				Fields:  []*seqproxyapi.AggField{field("ts", seq.AggFuncQuantile)},
			},
			wantErr: "aggregation field with QUANTILE function must contain at least one quantile",
		},
		{
			name: "quantile field with out-of-range quantile",
			agg: &seqproxyapi.AggQuery{
				GroupBy: "service",
				Fields:  []*seqproxyapi.AggField{field("ts", seq.AggFuncQuantile, 1.5)},
			},
			wantErr: "quantile must be between 0 and 1",
		},
		{
			name: "order_by within fields range",
			agg: &seqproxyapi.AggQuery{
				GroupBy: "service",
				OrderBy: 1,
				Fields: []*seqproxyapi.AggField{
					field("ts", seq.AggFuncMax),
					field("rps", seq.AggFuncAvg),
				},
			},
		},
		{
			name: "order_by out of fields range",
			agg: &seqproxyapi.AggQuery{
				GroupBy: "service",
				OrderBy: 2,
				Fields: []*seqproxyapi.AggField{
					field("ts", seq.AggFuncMax),
					field("rps", seq.AggFuncAvg),
				},
			},
			wantErr: "'order_by' (2) must be less than the number of 'fields' (2)",
		},
		{
			name:    "legacy single-field agg is unchanged",
			agg:     &seqproxyapi.AggQuery{Field: "ts", GroupBy: "service", Func: seqproxyapi.AggFunc_AGG_FUNC_MAX},
			wantErr: "",
		},
		{
			name: "multi-group with group_by_fields",
			agg: &seqproxyapi.AggQuery{
				GroupByFields: []string{"service", "pod"},
				Field:         "ts",
				Func:          seqproxyapi.AggFunc_AGG_FUNC_MAX,
			},
		},
		{
			name: "too many group_by_fields",
			agg: &seqproxyapi.AggQuery{
				GroupByFields: []string{"a", "b", "c", "d", "e", "f"},
				Field:         "ts",
				Func:          seqproxyapi.AggFunc_AGG_FUNC_MAX,
			},
			wantErr: "at most 5 group by fields are allowed",
		},
		{
			name: "one group_by_fields entry",
			agg: &seqproxyapi.AggQuery{
				GroupByFields: []string{"service"},
				Field:         "ts",
				Func:          seqproxyapi.AggFunc_AGG_FUNC_MAX,
			},
			wantErr: "'group_by_fields' must contain at least 2 fields",
		},
		{
			name: "group_by and group_by_fields together",
			agg: &seqproxyapi.AggQuery{
				GroupBy:       "service",
				GroupByFields: []string{"pod"},
				Field:         "ts",
				Func:          seqproxyapi.AggFunc_AGG_FUNC_MAX,
			},
			wantErr: "'group_by' and 'group_by_fields' must not be set together",
		},
		{
			name: "empty group_by_fields entry",
			agg: &seqproxyapi.AggQuery{
				GroupByFields: []string{"service", ""},
				Field:         "ts",
				Func:          seqproxyapi.AggFunc_AGG_FUNC_MAX,
			},
			wantErr: "'group_by_fields' must not contain empty fields",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateAgg(tt.agg)
			if tt.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.wantErr)
			}
		})
	}
}

func TestConvertAggsQueryMultiGroup(t *testing.T) {
	aggs, err := convertAggsQuery([]*seqproxyapi.AggQuery{{
		GroupByFields: []string{"service", "pod"},
		Field:         "ts",
		Func:          seqproxyapi.AggFunc_AGG_FUNC_MAX,
	}})
	require.NoError(t, err)
	require.Len(t, aggs, 1)
	require.Equal(t, []string{"service", "pod"}, aggs[0].GroupByFields)
}

func TestMakeProtoAggregationMultiGroupKeys(t *testing.T) {
	aggregations := makeProtoAggregation([]seq.AggregationResult{{
		Buckets: []seq.AggregationBucket{{
			Name:  "service",
			Keys:  []string{"service", "pod"},
			Value: 1,
		}},
	}})

	require.Len(t, aggregations, 1)
	require.Len(t, aggregations[0].Buckets, 1)
	require.Equal(t, "service", aggregations[0].Buckets[0].Key)
	require.Equal(t, []string{"service", "pod"}, aggregations[0].Buckets[0].Keys)
}

func TestConvertAggsQueryMultiField(t *testing.T) {
	aggs, err := convertAggsQuery([]*seqproxyapi.AggQuery{{
		GroupBy: "service",
		Limit:   10,
		Order:   seqproxyapi.Order_ORDER_DESC,
		OrderBy: 1,
		Fields: []*seqproxyapi.AggField{
			{Field: "ts", Func: seqproxyapi.AggFunc_AGG_FUNC_MAX},
			{Field: "rps", Func: seqproxyapi.AggFunc_AGG_FUNC_AVG},
		},
	}})
	require.NoError(t, err)
	require.Len(t, aggs, 1)

	agg := aggs[0]
	require.Equal(t, "service", agg.GroupBy)
	require.Equal(t, uint32(10), agg.Limit)
	require.Equal(t, seq.AggOrderDesc, agg.Order)
	require.Equal(t, uint32(1), agg.OrderBy)
	require.Len(t, agg.Fields, 2)
	require.Equal(t, "ts", agg.Fields[0].Field)
	require.Equal(t, seq.AggFunc(seq.AggFuncMax), agg.Fields[0].Func)
	require.Equal(t, "rps", agg.Fields[1].Field)
	require.Equal(t, seq.AggFunc(seq.AggFuncAvg), agg.Fields[1].Func)

	require.Equal(t, []seq.AggFieldArg{
		{Field: "ts", Func: seq.AggFuncMax},
		{Field: "rps", Func: seq.AggFuncAvg},
	}, agg.FieldArgs())
}
