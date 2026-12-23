package seq

import (
	"fmt"
	"math"
	"slices"
)

// AggValues contains aggregation result columns. Only the columns required for
// Func are populated; AggFunc.RequiredValueColumns defines them.
type AggValues struct {
	Func      AggFunc
	Totals    Int64Column
	NotExists Int64Column
	Sums      Float64Column
	Mins      Float64Column
	Maxs      Float64Column
	Quantiles ArraysColumn[float64]
	UniqueIDs ArraysColumn[uint32]
}

func newAggValues(fn AggFunc, capacity int) AggValues {
	values := AggValues{
		Func:      fn,
		Totals:    NewEmptyInt64Column(),
		NotExists: NewEmptyInt64Column(),
	}
	columns := fn.RequiredValueColumns()
	if columns.Totals {
		values.Totals = NewInt64Column(capacity)
	}
	if columns.NotExists {
		values.NotExists = NewInt64Column(capacity)
	}
	if columns.Sums {
		values.Sums = NewFloat64Column(capacity)
	}
	if columns.Mins {
		values.Mins = NewFloat64Column(capacity)
	}
	if columns.Maxs {
		values.Maxs = NewFloat64Column(capacity)
	}
	if columns.Quantiles {
		values.Quantiles = newArraysColumn[float64](capacity)
	}
	if columns.UniqueIDs {
		values.UniqueIDs = newArraysColumn[uint32](capacity)
	}
	return values
}

func (v *AggValues) appendRow(samples *SamplesContainer) {
	columns := v.Func.RequiredValueColumns()
	if columns.Totals {
		v.Totals.Append(samples.Total)
	}
	if columns.NotExists {
		v.NotExists.Append(samples.NotExists)
	}
	if columns.Sums {
		v.Sums.Append(samples.Sum)
	}
	if columns.Mins {
		v.Mins.Append(samples.Min)
	}
	if columns.Maxs {
		v.Maxs.Append(samples.Max)
	}
	if columns.Quantiles {
		v.Quantiles.Append(samples.Samples)
	}
	if columns.UniqueIDs {
		ids := make([]uint32, 0, len(samples.Values))
		for id := range samples.Values {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		v.UniqueIDs.Append(ids)
	}
}

func (v *AggValues) rowSamples(row int) *SamplesContainer {
	columns := v.Func.RequiredValueColumns()
	samples := &SamplesContainer{}
	if columns.Totals {
		samples.Total = v.Totals.At(row)
	}
	if columns.NotExists {
		samples.NotExists = v.NotExists.At(row)
	}
	if columns.Sums {
		samples.Sum = v.Sums.At(row)
	}
	if columns.Mins {
		samples.Min = v.Mins.At(row)
	}
	if columns.Maxs {
		samples.Max = v.Maxs.At(row)
	}
	if columns.Quantiles {
		samples.Samples = v.Quantiles.At(row)
	}
	if columns.UniqueIDs {
		samples.Values = make(map[uint32]struct{}, len(v.UniqueIDs.At(row)))
		for _, id := range v.UniqueIDs.At(row) {
			samples.Values[id] = struct{}{}
		}
	}
	return samples
}

func NewAggValuesFromSamples(fn AggFunc, samples []SamplesContainer) AggValues {
	values := newAggValues(fn, len(samples))
	for i := range samples {
		values.appendRow(&samples[i])
	}
	return values
}

func (v *AggValues) quantile(row int, quantile float64) float64 {
	if quantile < 0 || quantile > 1 {
		panic("BUG: invalid quantile")
	}
	samples := v.Quantiles.At(row)
	if len(samples) == 0 {
		return math.NaN()
	}
	if quantile == 0 {
		return v.Mins.At(row)
	}
	if quantile == 1 {
		return v.Maxs.At(row)
	}
	samples = slices.Clone(samples)
	slices.Sort(samples)
	index := int(float64(len(samples)-1)*quantile + 0.5)
	return samples[index]
}

func (v *AggValues) uniqueCount(row int) int {
	return len(v.UniqueIDs.At(row))
}

func (v *AggValues) memUsage() int {
	return v.Totals.MemUsage() +
		v.NotExists.MemUsage() +
		v.Sums.MemUsage() +
		v.Mins.MemUsage() +
		v.Maxs.MemUsage() +
		v.Quantiles.MemUsage() +
		v.UniqueIDs.MemUsage()
}

// AggValueColumns defines which columns are required by each func.
type AggValueColumns struct {
	Totals    bool
	NotExists bool
	Sums      bool
	Mins      bool
	Maxs      bool
	Quantiles bool
	UniqueIDs bool
}

func (fn AggFunc) RequiredValueColumns() AggValueColumns {
	switch fn {
	case AggFuncCount:
		return AggValueColumns{Totals: true}
	case AggFuncSum, AggFuncAvg:
		return AggValueColumns{Totals: true, NotExists: true, Sums: true}
	case AggFuncMin:
		return AggValueColumns{Totals: true, NotExists: true, Mins: true}
	case AggFuncMax:
		return AggValueColumns{Totals: true, NotExists: true, Maxs: true}
	case AggFuncQuantile:
		return AggValueColumns{Totals: true, NotExists: true, Mins: true, Maxs: true, Quantiles: true}
	case AggFuncUniqueCount:
		return AggValueColumns{Totals: true, NotExists: true, UniqueIDs: true}
	case AggFuncUnique:
		return AggValueColumns{}
	default:
		panic(fmt.Errorf("unsupported aggregation func %s", fn))
	}
}
