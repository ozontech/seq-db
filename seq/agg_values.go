package seq

import (
	"fmt"
	"math"
	"slices"

	"github.com/valyala/fastrand"
)

// AggValues contains aggregation result columns. Columns defines which columns
// are populated. For multi-field aggregation (like max(rps), min(rps), ... by service) there is only a single
// AggValues object for each field.
type AggValues struct {
	Columns    AggValueColumns
	Totals     Column[int64]
	NotExists  Column[int64]
	Sums       Column[float64]
	Mins       Column[float64]
	Maxs       Column[float64]
	Quantiles  Column[[]float64]
	UniqueIDs  Column[[]uint32] // unique count values indices into the pool, each column entry has sorted ids
	ValuesPool Column[[]byte]   // unique count pool of values, sorted asc
}

func newAggValues(fn AggFunc, capacity int) AggValues {
	return NewAggValues(fn.RequiredValueColumns(), capacity)
}

func NewAggValues(columns AggValueColumns, capacity int) AggValues {
	values := AggValues{
		Columns:   columns,
		Totals:    NewInt64Column(0),
		NotExists: NewInt64Column(0),
		Sums:      NewFloat64Column(0),
		Mins:      NewFloat64Column(0),
		Maxs:      NewFloat64Column(0),
		Quantiles: NewArraysColumn[float64](0),
		UniqueIDs: NewArraysColumn[uint32](0),
	}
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
		values.ValuesPool = NewStringColumn(capacity)
	}
	return values
}

func NewValuesPool(values []string) Column[[]byte] {
	pool := NewStringColumn(len(values))
	for _, value := range values {
		pool.AppendString(value)
	}
	return pool
}

func (v *AggValues) appendRow(row *AggRow) {
	columns := v.Columns
	if columns.Totals {
		v.Totals.Append(row.Total)
	}
	if columns.NotExists {
		v.NotExists.Append(row.NotExists)
	}
	if columns.Sums {
		v.Sums.Append(row.Sum)
	}
	if columns.Mins {
		v.Mins.Append(row.Min)
	}
	if columns.Maxs {
		v.Maxs.Append(row.Max)
	}
	if columns.Quantiles {
		v.Quantiles.Append(row.Quantiles)
	}
	if columns.UniqueIDs {
		v.UniqueIDs.Append(row.UniqueIDs)
	}
}

// ValuesPoolSlice converts value pool to slice of strings, used for legacy QPR
func (v *AggValues) ValuesPoolSlice() []string {
	if v.ValuesPool == nil {
		return nil
	}
	values := make([]string, 0, v.ValuesPool.Len())
	it := v.ValuesPool.NewIter()
	for it.Next() {
		values = append(values, string(it.Value()))
	}
	return values
}

func (v *AggValues) NewAggBinIter() *AggRowIter {
	it := &AggRowIter{}
	columns := v.Columns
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

type AggRow struct {
	Total     int64
	NotExists int64
	Sum       float64
	Min       float64
	Max       float64
	Quantiles []float64
	UniqueIDs []uint32
}

type AggRowIter struct {
	totals    Iter[int64]
	notExists Iter[int64]
	sums      Iter[float64]
	mins      Iter[float64]
	maxs      Iter[float64]
	quantiles Iter[[]float64]
	uniqueIDs Iter[[]uint32]
	row       AggRow
}

func (it *AggRowIter) Next() bool {
	row := &it.row
	row.Total = 0
	row.NotExists = 0
	row.Sum = 0
	row.Min = 0
	row.Max = 0
	row.Quantiles = nil
	row.UniqueIDs = nil
	if it.totals != nil && it.totals.Next() {
		row.Total = it.totals.Value()
	}
	if it.notExists != nil && it.notExists.Next() {
		row.NotExists = it.notExists.Value()
	}
	if it.sums != nil && it.sums.Next() {
		row.Sum = it.sums.Value()
	}
	if it.mins != nil && it.mins.Next() {
		row.Min = it.mins.Value()
	}
	if it.maxs != nil && it.maxs.Next() {
		row.Max = it.maxs.Value()
	}
	if it.quantiles != nil && it.quantiles.Next() {
		row.Quantiles = it.quantiles.Value()
	}
	if it.uniqueIDs != nil && it.uniqueIDs.Next() {
		row.UniqueIDs = it.uniqueIDs.Value()
	}
	return true
}

func (it *AggRowIter) Row() *AggRow {
	return &it.row
}

func (row *AggRow) value(fn AggFunc, quantileValue float64) float64 {
	switch fn {
	case AggFuncCount:
		return float64(row.Total)
	case AggFuncUnique:
		return 0
	case AggFuncSum:
		if row.Total == 0 {
			return math.NaN()
		}
		return row.Sum
	case AggFuncMin:
		if row.Total == 0 {
			return math.NaN()
		}
		return row.Min
	case AggFuncMax:
		if row.Total == 0 {
			return math.NaN()
		}
		return row.Max
	case AggFuncAvg:
		if row.Total == 0 {
			return math.NaN()
		}
		return row.Sum / float64(row.Total)
	case AggFuncQuantile:
		return quantileValues(row.Quantiles, row.Min, row.Max, quantileValue)
	case AggFuncUniqueCount:
		if row.Total == 0 {
			return math.NaN()
		}
		return float64(len(row.UniqueIDs))
	default:
		panic(fmt.Errorf("unimplemented aggregation func"))
	}
}

type uniqueIDsMerger struct {
	ids      []uint32
	remapped []uint32
	merged   []uint32
}

func (m *uniqueIDsMerger) set(ids, remap []uint32) {
	m.ids = append(m.ids[:0], ids...)
	if len(remap) == 0 {
		return
	}
	for i, id := range m.ids {
		m.ids[i] = remap[id]
	}
}

func (m *uniqueIDsMerger) merge(ids, remap []uint32) {
	incoming := ids
	if len(remap) != 0 {
		m.remapped = append(m.remapped[:0], ids...)
		for i, id := range m.remapped {
			m.remapped[i] = remap[id]
		}
		incoming = m.remapped
	}

	m.merged = slices.Grow(m.merged[:0], len(m.ids)+len(incoming))
	left, right := m.ids, incoming
	for len(left) != 0 && len(right) != 0 {
		if left[0] < right[0] {
			m.merged = append(m.merged, left[0])
			left = left[1:]
			continue
		}
		if right[0] < left[0] {
			m.merged = append(m.merged, right[0])
			right = right[1:]
			continue
		}
		m.merged = append(m.merged, left[0])
		left = left[1:]
		right = right[1:]
	}
	m.merged = append(m.merged, left...)
	m.merged = append(m.merged, right...)
	m.ids, m.merged = m.merged, m.ids
}

func (m *uniqueIDsMerger) clone() uniqueIDsMerger {
	return uniqueIDsMerger{ids: slices.Clone(m.ids)}
}

type aggRowMerger struct {
	total     int64
	notExists int64
	sum       float64
	min       float64
	max       float64
	quantiles []float64
	uniqueIDs uniqueIDsMerger
	rng       fastrand.RNG
}

func (m *aggRowMerger) set(row *AggRow, remap []uint32) {
	m.total = row.Total
	m.notExists = row.NotExists
	m.sum = row.Sum
	m.min = row.Min
	m.max = row.Max
	m.quantiles = slices.Clone(row.Quantiles)
	m.uniqueIDs.set(row.UniqueIDs, remap)
	m.rng.Seed(73)
}

func (m *aggRowMerger) merge(row *AggRow, remap []uint32) {
	m.notExists += row.NotExists
	if row.Total == 0 {
		return
	}

	if m.total == 0 {
		m.min = row.Min
		m.max = row.Max
	} else {
		m.min = min(m.min, row.Min)
		m.max = max(m.max, row.Max)
	}
	m.sum += row.Sum
	m.total += row.Total
	for _, value := range row.Quantiles {
		m.insertSample(value)
	}
	m.uniqueIDs.merge(row.UniqueIDs, remap)
}

func (m *aggRowMerger) appendTo(values *AggValues) {
	values.appendRow(&AggRow{
		Total:     m.total,
		NotExists: m.notExists,
		Sum:       m.sum,
		Min:       m.min,
		Max:       m.max,
		Quantiles: m.quantiles,
		UniqueIDs: m.uniqueIDs.ids,
	})
}

func (m *aggRowMerger) clone() aggRowMerger {
	dst := *m
	dst.quantiles = slices.Clone(m.quantiles)
	dst.uniqueIDs = m.uniqueIDs.clone()
	return dst
}

func (m *aggRowMerger) getValue(fn AggFunc, quantileValue float64) float64 {
	row := AggRow{
		Total:     m.total,
		Sum:       m.sum,
		Min:       m.min,
		Max:       m.max,
		Quantiles: m.quantiles,
		UniqueIDs: m.uniqueIDs.ids,
	}
	return row.value(fn, quantileValue)
}

func (m *aggRowMerger) insertSample(value float64) {
	if len(m.quantiles) < maxHistogramSamples {
		m.quantiles = append(m.quantiles, value)
		return
	}
	m.quantiles[m.rng.Uint32()%maxHistogramSamples] = value
}

func quantileValues(values []float64, minValue, maxValue, q float64) float64 {
	if q < 0 || q > 1 {
		panic("BUG: invalid quantile")
	}
	if len(values) == 0 {
		return math.NaN()
	}
	if q == 0 {
		return minValue
	}
	if q == 1 {
		return maxValue
	}
	values = slices.Clone(values)
	slices.Sort(values)
	index := int(float64(len(values)-1)*q + 0.5)
	return values[index]
}

func (v *AggValues) memUsage() int {
	total := 0
	if v.ValuesPool != nil {
		total += v.ValuesPool.MemUsage()
	}

	return total +
		v.Totals.MemUsage() +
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

// Union returns the field-wise OR of two column sets. Used to combine the
// columns of several funcs targeting the same multi-field slot.
func (c AggValueColumns) Union(other AggValueColumns) AggValueColumns {
	return AggValueColumns{
		Totals:    c.Totals || other.Totals,
		NotExists: c.NotExists || other.NotExists,
		Sums:      c.Sums || other.Sums,
		Mins:      c.Mins || other.Mins,
		Maxs:      c.Maxs || other.Maxs,
		Quantiles: c.Quantiles || other.Quantiles,
		UniqueIDs: c.UniqueIDs || other.UniqueIDs,
	}
}

const (
	aggColumnTotals    uint32 = 1 << 0
	aggColumnNotExists uint32 = 1 << 1
	aggColumnSums      uint32 = 1 << 2
	aggColumnMins      uint32 = 1 << 3
	aggColumnMaxs      uint32 = 1 << 4
	aggColumnQuantiles uint32 = 1 << 5
	aggColumnUniqueIDs uint32 = 1 << 6
)

func (c AggValueColumns) Mask() uint32 {
	var mask uint32
	if c.Totals {
		mask |= aggColumnTotals
	}
	if c.NotExists {
		mask |= aggColumnNotExists
	}
	if c.Sums {
		mask |= aggColumnSums
	}
	if c.Mins {
		mask |= aggColumnMins
	}
	if c.Maxs {
		mask |= aggColumnMaxs
	}
	if c.Quantiles {
		mask |= aggColumnQuantiles
	}
	if c.UniqueIDs {
		mask |= aggColumnUniqueIDs
	}
	return mask
}

func AggValueColumnsFromMask(mask uint32) AggValueColumns {
	return AggValueColumns{
		Totals:    mask&aggColumnTotals != 0,
		NotExists: mask&aggColumnNotExists != 0,
		Sums:      mask&aggColumnSums != 0,
		Mins:      mask&aggColumnMins != 0,
		Maxs:      mask&aggColumnMaxs != 0,
		Quantiles: mask&aggColumnQuantiles != 0,
		UniqueIDs: mask&aggColumnUniqueIDs != 0,
	}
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
