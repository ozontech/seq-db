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
	Totals    Column[int64]
	NotExists Column[int64]
	Sums      Column[float64]
	Mins      Column[float64]
	Maxs      Column[float64]
	Quantiles Column[[]float64]
	UniqueIDs Column[[]uint32]
}

func newAggValues(fn AggFunc, capacity int) AggValues {
	values := AggValues{
		Func:      fn,
		Totals:    NewInt64Column(0),
		NotExists: NewInt64Column(0),
		Sums:      NewFloat64Column(0),
		Mins:      NewFloat64Column(0),
		Maxs:      NewFloat64Column(0),
		Quantiles: NewArraysColumn[float64](0),
		UniqueIDs: NewArraysColumn[uint32](0),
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
		values.Quantiles = NewArraysColumn[float64](capacity)
	}
	if columns.UniqueIDs {
		values.UniqueIDs = NewArraysColumn[uint32](capacity)
	}
	return values
}

func NewAggValuesFromSamples(fn AggFunc, samples []SamplesContainer) AggValues {
	values := newAggValues(fn, len(samples))
	for i := range samples {
		values.appendRow(&samples[i])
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

// NewSamplesIter walks the values row by row. The returned container is reused
// between Next calls and must be consumed before the next one.
func (v *AggValues) NewSamplesIter() *samplesIter {
	it := &samplesIter{values: v}
	columns := v.Func.RequiredValueColumns()
	if columns.Totals {
		it.totals = v.Totals.NewIter()
	}
	if columns.NotExists {
		it.notExists = v.NotExists.NewIter()
	}
	if columns.Sums {
		it.sums = v.Sums.NewIter()
	}
	if columns.Mins {
		it.mins = v.Mins.NewIter()
	}
	if columns.Maxs {
		it.maxs = v.Maxs.NewIter()
	}
	if columns.Quantiles {
		it.quantiles = v.Quantiles.NewIter()
	}
	if columns.UniqueIDs {
		it.uniqueIDs = v.UniqueIDs.NewIter()
	}
	return it
}

type samplesIter struct {
	values    *AggValues
	totals    Iter[int64]
	notExists Iter[int64]
	sums      Iter[float64]
	mins      Iter[float64]
	maxs      Iter[float64]
	quantiles Iter[[]float64]
	uniqueIDs Iter[[]uint32]
	samples   SamplesContainer
}

func (it *samplesIter) Next() bool {
	s := &it.samples
	s.Total = 0
	s.NotExists = 0
	s.Sum = 0
	s.Min = 0
	s.Max = 0
	s.Samples = s.Samples[:0]
	if s.Values != nil {
		clear(s.Values)
	}
	if it.totals != nil && it.totals.Next() {
		s.Total = it.totals.Value()
	}
	if it.notExists != nil && it.notExists.Next() {
		s.NotExists = it.notExists.Value()
	}
	if it.sums != nil && it.sums.Next() {
		s.Sum = it.sums.Value()
	}
	if it.mins != nil && it.mins.Next() {
		s.Min = it.mins.Value()
	}
	if it.maxs != nil && it.maxs.Next() {
		s.Max = it.maxs.Value()
	}
	if it.quantiles != nil && it.quantiles.Next() {
		s.Samples = append(s.Samples, it.quantiles.Value()...)
	}
	if it.uniqueIDs != nil && it.uniqueIDs.Next() {
		if s.Values == nil {
			s.Values = make(map[uint32]struct{})
		}
		for _, id := range it.uniqueIDs.Value() {
			s.Values[id] = struct{}{}
		}
	}
	return true
}

func (it *samplesIter) Samples() *SamplesContainer {
	return &it.samples
}

func quantile(samples *SamplesContainer, q float64) float64 {
	if q < 0 || q > 1 {
		panic("BUG: invalid quantile")
	}
	values := samples.Samples
	if len(values) == 0 {
		return math.NaN()
	}
	if q == 0 {
		return samples.Min
	}
	if q == 1 {
		return samples.Max
	}
	values = slices.Clone(values)
	slices.Sort(values)
	index := int(float64(len(values)-1)*q + 0.5)
	return values[index]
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
