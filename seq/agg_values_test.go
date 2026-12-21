package seq

import (
	"testing"

	"github.com/ozontech/seq-db/consts"
	"github.com/stretchr/testify/require"
)

func TestNewAggregatableSamplesStoresRequiredColumns(t *testing.T) {
	row := AggRow{
		Total:     1,
		NotExists: 2,
		Sum:       3,
		Min:       4,
		Max:       5,
		Quantiles: []float64{6},
		UniqueIDs: []uint32{7},
	}

	for _, fn := range []AggFunc{
		AggFuncCount, AggFuncSum, AggFuncMin, AggFuncMax,
		AggFuncAvg, AggFuncQuantile, AggFuncUnique, AggFuncUniqueCount,
	} {
		t.Run(fn.String(), func(t *testing.T) {
			agg := NewAggregatableSamples(fn, 1, 1)
			agg.AppendRows([]string{"a"}, consts.DummyMID, []AggRow{row})
			values := agg.Values[0]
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
	left.AppendRows([]string{"a"}, 1, []AggRow{{Total: 1, Min: 4}})
	right := NewAggregatableSamples(AggFuncMin, 1, 1)
	right.AppendRows([]string{"a"}, 1, []AggRow{{Total: 2, Min: 2}})

	left.Merge([]AggregatableSamples{*right}, AggregateArgs{Func: AggFuncMin})

	require.Equal(t, 1, left.Count())
	rows := left.Values[0].NewAggBinIter()
	rows.Next()
	require.Equal(t, int64(3), rows.Row().Total)
	require.Equal(t, float64(2), rows.Row().Min)
	require.Zero(t, left.Values[0].Sums.Len())
	require.Zero(t, left.Values[0].Maxs.Len())
}
