package seq

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNewAggValuesFromSamplesStoresRequiredColumns(t *testing.T) {
	samples := []SamplesContainer{{
		Total:     1,
		NotExists: 2,
		Sum:       3,
		Min:       4,
		Max:       5,
		Samples:   []float64{6},
		Values:    map[uint32]struct{}{7: {}},
	}}

	for _, fn := range []AggFunc{
		AggFuncCount, AggFuncSum, AggFuncMin, AggFuncMax,
		AggFuncAvg, AggFuncQuantile, AggFuncUnique, AggFuncUniqueCount,
	} {
		t.Run(fn.String(), func(t *testing.T) {
			values := NewAggValuesFromSamples(fn, samples)
			columns := fn.RequiredValueColumns()
			require.Equal(t, columns.Totals, values.Totals.Len() == 1)
			require.Equal(t, columns.NotExists, values.NotExists.Len() == 1)
			require.Equal(t, columns.Sums, values.Sums.Len() == 1)
			require.Equal(t, columns.Mins, values.Mins.Len() == 1)
			require.Equal(t, columns.Maxs, values.Maxs.Len() == 1)
			require.Equal(t, columns.Quantiles, values.Quantiles.Len() == 1)
			require.Equal(t, columns.UniqueIDs, values.UniqueIDs.Len() == 1)
		})
	}
}

func TestMergeMinUsesMinColumnOnly(t *testing.T) {
	left := NewAggregatableSamples(AggFuncMin, 1, 1)
	left.AppendSamples([]string{"a"}, 1, []SamplesContainer{{Total: 1, Min: 4}})
	right := NewAggregatableSamples(AggFuncMin, 1, 1)
	right.AppendSamples([]string{"a"}, 1, []SamplesContainer{{Total: 2, Min: 2}})

	left.Merge([]AggregatableSamples{*right}, AggregateArgs{Func: AggFuncMin})

	require.Equal(t, 1, left.Count())
	samples := left.Values[0].NewSamplesIter()
	samples.Next()
	require.Equal(t, int64(3), samples.Samples().Total)
	require.Equal(t, float64(2), samples.Samples().Min)
	require.Zero(t, left.Values[0].Sums.Len())
	require.Zero(t, left.Values[0].Maxs.Len())
}
