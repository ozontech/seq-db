package processor

import (
	"cmp"
	"fmt"
	"iter"
	"math"
	"slices"
	"strconv"

	"github.com/bits-and-blooms/bitset"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/metric/stopwatch"
	"github.com/ozontech/seq-db/node"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/util"
)

// AggBin is a container for documents which were written in the same time interval.
// When dealing with aggregation (without need in building time series) [AggBin.MID] is equal to [DummyMID].
type AggBin[T comparable] struct {
	MID    seq.MID
	Source T
}

type aggBinTokens[T comparable] struct {
	bin    AggBin[T]
	tokens []string
}

func compareAggBinTokens[T comparable](left, right aggBinTokens[T]) int {
	if c := cmp.Compare(right.bin.MID, left.bin.MID); c != 0 {
		return c
	}
	return slices.Compare(left.tokens, right.tokens)
}

// ExtractMIDFunc is necessary since in aggregators we do not have [idsIndex] interface,
// we need a way to extract timestamps of documents to build time series.
// Must return nil slice for ordinary aggs.
type ExtractMIDFunc func(lids []node.LID, dst []seq.MID) []seq.MID

type fieldSources[T comparable] struct {
	Group T
	Field uint32
}

// TwoSourceAggregator implements Aggregator interface
// and can iterate over groupBy and field node.Sourced to collect a histogram.
// TODO(cheb0) probably need to rename to ManySourceAggregator.
type TwoSourceAggregator struct {
	groupBy *TokenCachingSourcedNodeIterator
	fields  []FieldAggregator[uint32]
	// groupNotExists is the counter for non-existent groups.
	groupNotExists int64
	// legacyNotExists calculates top-level not_exists same as TwoSourceAggregator did for single-field agg - docs which do not have both group and field are not counted in not_exists
	legacyNotExists bool
	// extractMID will be used for building time series.
	extractMID  ExtractMIDFunc
	midsBuf     []seq.MID
	groupValues []uint32
	groupExists []bool
}

func NewGroupAndFieldAggregator(
	fieldIterator, groupByIterator *SourcedNodeIterator, aggFunc seq.AggFunc,
	fn ExtractMIDFunc, collectSamples bool, collectValues bool,
	limits AggLimits,
) *TwoSourceAggregator {
	fieldAgg := newValueFieldAggregator[uint32](
		aggFunc.RequiredValueColumns(), fieldIterator, true, collectSamples, collectValues, limits,
	)
	return NewMultiFieldAggregator(groupByIterator, []FieldAggregator[uint32]{fieldAgg}, fn, true)
}

func NewMultiFieldAggregator(
	groupByIterator *SourcedNodeIterator, fields []FieldAggregator[uint32],
	fn ExtractMIDFunc, legacyNotExists bool,
) *TwoSourceAggregator {
	return &TwoSourceAggregator{
		groupBy:         NewTokenCachingSourcedNodeIterator(groupByIterator),
		fields:          fields,
		legacyNotExists: legacyNotExists,
		extractMID:      fn,
	}
}

// Next iterates over groupBy and field iterators (actually trees) to count occurrence.
func (n *TwoSourceAggregator) Next(lids []node.LID) error {
	groupSources, err := n.groupBy.ConsumeTokenSource(lids)
	if err != nil {
		return err
	}

	mids := n.extractMID(lids, n.midsBuf)
	n.midsBuf = mids[:0]

	n.groupValues = slices.Grow(n.groupValues[:0], len(lids))[:len(lids)]
	n.groupExists = slices.Grow(n.groupExists[:0], len(lids))[:len(lids)]
	groupValues := n.groupValues
	groupExists := n.groupExists
	for i, source := range groupSources {
		if source < 0 {
			continue
		}
		groupValues[i] = uint32(source)
		groupExists[i] = true
	}

	var groupNotExists int64
	if !n.legacyNotExists {
		// Every matching document without a group counts once, regardless of the fields.
		for i := range groupSources {
			if groupSources[i] < 0 {
				groupNotExists++
			}
		}
	}

	for _, f := range n.fields {
		legacyCnt, err := f.next(lids, groupValues, groupExists, mids)
		if err != nil {
			return err
		}
		groupNotExists += legacyCnt
	}
	n.groupNotExists += groupNotExists
	return nil
}

// Aggregate processes and returns the final aggregation result.
func (n *TwoSourceAggregator) Aggregate() (seq.AggregatableSamples, error) {
	n.groupBy.prefetchTokenValues()
	for _, f := range n.fields {
		f.prefetchTokenValues()
	}

	slotCnt := len(n.fields)
	bins := make(map[AggBin[uint32]][]*seq.SamplesContainer, n.groupBy.UniqueSources())
	pool := newValuePoolBuilder(slotCnt)

	for slot, f := range n.fields {
		getContainers := func(bin AggBin[uint32]) *seq.SamplesContainer {
			containers, ok := bins[bin]
			if !ok {
				containers = make([]*seq.SamplesContainer, slotCnt)
				for i := range containers {
					containers[i] = seq.NewSamplesContainers()
				}
				bins[bin] = containers
			}
			return containers[slot]
		}
		err := f.populate([]*TokenCachingSourcedNodeIterator{n.groupBy}, getContainers, pool.forSlot(slot))
		if err != nil {
			return seq.AggregatableSamples{}, err
		}
	}

	sortedBins := make([]aggBinTokens[uint32], 0, len(bins))
	for bin := range bins {
		sortedBins = append(sortedBins, aggBinTokens[uint32]{
			bin:    bin,
			tokens: []string{n.groupBy.ValueBySource(bin.Source)},
		})
	}
	slices.SortFunc(sortedBins, compareAggBinTokens[uint32])

	columns := make([]seq.AggValueColumns, slotCnt)
	for i, f := range n.fields {
		columns[i] = f.valueColumns()
	}
	result := seq.NewAggregatableSamplesSlots(columns, 1, len(sortedBins))
	for i := range result.Values {
		result.Values[i].ValuesPool = seq.NewValuesPool(pool.values[i])
	}
	rows := make([]seq.AggRow, slotCnt)
	for i := range sortedBins {
		for k := range rows {
			rows[k] = aggRowFromSamples(bins[sortedBins[i].bin][k])
		}
		result.AppendRows(sortedBins[i].tokens, sortedBins[i].bin.MID, rows)
	}
	for i := range result.Values {
		seq.SortCompressValuePool(&result.Values[i])
	}
	result.NotExists = n.groupNotExists
	return *result, nil
}

func aggRowFromSamples(samples *seq.SamplesContainer) seq.AggRow {
	row := seq.AggRow{
		Total:     samples.Total,
		NotExists: samples.NotExists,
		Sum:       samples.Sum,
		Min:       samples.Min,
		Max:       samples.Max,
		Quantiles: samples.Samples,
	}
	if samples.Values == nil {
		return row
	}

	row.UniqueIDs = make([]uint32, 0, len(samples.Values))
	for id := range samples.Values {
		row.UniqueIDs = append(row.UniqueIDs, id)
	}
	slices.Sort(row.UniqueIDs)
	return row
}

func (n *TwoSourceAggregator) Release() {
	for _, f := range n.fields {
		f.release()
	}
	n.groupBy.Release()
}

// FieldAggregator is used multi-field aggregations in TwoSourceAggregator. Each field slot has a single field aggregator.
// For example, consider the query max(rps), avg(request_ms), min(rps), count() by service. We will create 3 FieldAggregator
// structs: ValueFieldAggregator for rps, ValueFieldAggregator for request_ms and CountFieldAggregator.
type FieldAggregator[T comparable] interface {
	next(lids []node.LID, groups []T, groupExists []bool, mids []seq.MID) (int64, error)
	populate(
		groups []*TokenCachingSourcedNodeIterator,
		getContainer func(AggBin[T]) *seq.SamplesContainer,
		pool *slotValuePool,
	) error
	prefetchTokenValues()
	valueColumns() seq.AggValueColumns
	release()
}

// ValueFieldAggregator computes the aggregation state of a single field slot. If we compute a few aggregates for a single field,
// then a single ValueFieldAggregator is created for both computes, i.e. a single ValueFieldAggregator can compute both
// avg(f) and min(f).
type ValueFieldAggregator[T comparable] struct {
	columns        seq.AggValueColumns
	field          *TokenCachingSourcedNodeIterator
	limits         AggLimits
	collectNumeric bool
	collectSamples bool
	collectValues  bool
	// legacyNotExists calculates top-level not_exists same as TwoSourceAggregator did for single-field agg - docs which do not have both group and field are not counted in not_exists
	legacyNotExists bool
	// groupByNotExists is the map to count non-existent groups by source.
	groupByNotExists map[T]int64
	// countBySource map to count occurrences by histogram source.
	countBySource map[AggBin[fieldSources[T]]]int64
}

func newValueFieldAggregator[T comparable](
	columns seq.AggValueColumns, fieldIterator *SourcedNodeIterator,
	legacy bool, collectSamples bool, collectValues bool, limits AggLimits,
) *ValueFieldAggregator[T] {
	return &ValueFieldAggregator[T]{
		columns:          columns,
		field:            NewTokenCachingSourcedNodeIterator(fieldIterator),
		limits:           limits,
		legacyNotExists:  legacy,
		collectNumeric:   columns.Sums || columns.Mins || columns.Maxs,
		collectSamples:   collectSamples,
		collectValues:    collectValues,
		groupByNotExists: make(map[T]int64),
		countBySource:    make(map[AggBin[fieldSources[T]]]int64),
	}
}

// next consumes a batch of lids. It returns the number of documents without a
// group which have the field present; the value is used only if legacyNotExists is enabled.
func (f *ValueFieldAggregator[T]) next(
	lids []node.LID, groups []T, groupExists []bool, mids []seq.MID,
) (int64, error) {
	fieldSourceValues, err := f.field.ConsumeTokenSource(lids)
	if err != nil {
		return 0, err
	}

	var legacyGroupNotExists int64
	for i := range lids {
		fieldSource := fieldSourceValues[i]

		if !groupExists[i] {
			// Group does not exist. The fields flavor counts such documents
			// at the group level; the legacy flavor counts only those with the field.
			if f.legacyNotExists && fieldSource >= 0 {
				legacyGroupNotExists++
			}
			continue
		}

		if fieldSource < 0 {
			// Field does not exist, but group exists.
			f.groupByNotExists[groups[i]]++
			continue
		}

		mid := seq.MID(consts.DummyMID)
		if mids != nil {
			mid = mids[i]
		}

		// Both group and field exist, increment the count for the combined sources.
		source := AggBin[fieldSources[T]]{
			MID: mid,
			Source: fieldSources[T]{
				Group: groups[i],
				Field: uint32(fieldSource),
			},
		}

		f.countBySource[source]++
	}
	return legacyGroupNotExists, nil
}

func (f *ValueFieldAggregator[T]) prefetchTokenValues() {
	f.field.prefetchTokenValues()
}

func (f *ValueFieldAggregator[T]) populate(
	groups []*TokenCachingSourcedNodeIterator,
	getContainer func(AggBin[T]) *seq.SamplesContainer,
	pool *slotValuePool,
) error {
	for group, cnt := range f.groupByNotExists {
		container := getContainer(AggBin[T]{Source: group})
		container.NotExists += cnt
	}

	for bin, cnt := range f.countBySource {
		container := getContainer(AggBin[T]{MID: bin.MID, Source: bin.Source.Group})

		// For example, for a value named "request_duration" it can be "42.13"
		value := f.field.ValueBySource(bin.Source.Field)

		if f.collectNumeric {
			num, err := parseNum(value)
			if err != nil {
				return err
			}

			// The same token can appear multiple times,
			// so we need to insert the num cnt times.
			container.InsertNTimes(num, cnt)
			if f.collectSamples {
				container.InsertSampleNTimes(num, cnt)
			}
		}

		if f.collectValues {
			poolIdx, err := pool.intern(value, f.limits.MaxFieldValues)
			if err != nil {
				return err
			}
			if f.collectNumeric {
				// The numeric part owns Total, record the value without contributing to it.
				container.AddValueIndex(poolIdx)
			} else {
				container.InsertValueIndex(poolIdx, cnt)
			}
		}
	}
	return nil
}

func (f *ValueFieldAggregator[T]) valueColumns() seq.AggValueColumns {
	return f.columns
}

func (f *ValueFieldAggregator[T]) release() {
	f.field.Release()
}

// CountFieldAggregator used as a FieldAggregator in multi-field aggs if the corresponding field slot is count func.
// Example: max(rps), count() by service. We create a CountFieldAggregator for count() expression.
type CountFieldAggregator[T comparable] struct {
	columns seq.AggValueColumns
	// counts keeps per group source (and time bin) document counts for the count slot.
	counts map[AggBin[T]]int64
}

func newCountFieldAggregator[T comparable](columns seq.AggValueColumns) *CountFieldAggregator[T] {
	return &CountFieldAggregator[T]{
		columns: columns,
		counts:  make(map[AggBin[T]]int64),
	}
}

func (f *CountFieldAggregator[T]) next(
	lids []node.LID, groups []T, groupExists []bool, mids []seq.MID,
) (int64, error) {
	for i := range lids {
		if !groupExists[i] {
			continue
		}
		mid := seq.MID(consts.DummyMID)
		if mids != nil {
			mid = mids[i]
		}
		f.counts[AggBin[T]{MID: mid, Source: groups[i]}]++
	}
	return 0, nil
}

func (f *CountFieldAggregator[T]) prefetchTokenValues() {}

func (f *CountFieldAggregator[T]) populate(
	groups []*TokenCachingSourcedNodeIterator,
	getContainer func(AggBin[T]) *seq.SamplesContainer,
	_ *slotValuePool,
) error {
	for bin, cnt := range f.counts {
		container := getContainer(bin)
		container.Total += cnt
	}
	return nil
}

func (f *CountFieldAggregator[T]) valueColumns() seq.AggValueColumns {
	return f.columns
}

func (f *CountFieldAggregator[T]) release() {}

type UniqueFieldAggregator[T comparable] struct {
	columns seq.AggValueColumns
	groups  map[AggBin[T]]struct{}
}

func newUniqueFieldAggregator[T comparable](columns seq.AggValueColumns) *UniqueFieldAggregator[T] {
	return &UniqueFieldAggregator[T]{
		columns: columns,
		groups:  make(map[AggBin[T]]struct{}),
	}
}

func (f *UniqueFieldAggregator[T]) next(
	lids []node.LID, groups []T, groupExists []bool, mids []seq.MID,
) (int64, error) {
	for i := range lids {
		if !groupExists[i] {
			continue
		}
		mid := seq.MID(consts.DummyMID)
		if mids != nil {
			mid = mids[i]
		}
		f.groups[AggBin[T]{MID: mid, Source: groups[i]}] = struct{}{}
	}
	return 0, nil
}

func (f *UniqueFieldAggregator[T]) prefetchTokenValues() {}

func (f *UniqueFieldAggregator[T]) populate(
	groups []*TokenCachingSourcedNodeIterator,
	getContainer func(AggBin[T]) *seq.SamplesContainer,
	_ *slotValuePool,
) error {
	for bin := range f.groups {
		getContainer(bin)
	}
	return nil
}

func (f *UniqueFieldAggregator[T]) valueColumns() seq.AggValueColumns {
	return f.columns
}

func (f *UniqueFieldAggregator[T]) release() {}

const missingGroupSource = ^uint32(0)

type groupBuffer [5]uint32

type groupTuple interface {
	[2]uint32 | [3]uint32 | [4]uint32 | [5]uint32
}

type KSourceAggregator[T groupTuple] struct {
	groups         []*TokenCachingSourcedNodeIterator
	fields         []FieldAggregator[T]
	groupNotExists int64
	extractMID     ExtractMIDFunc
	midsBuf        []seq.MID
	groupSources   [][]int
	groupValues    []T
	groupExists    []bool
	seenBins       map[AggBin[T]]struct{}
	limits         AggLimits
	narrow         func(groupBuffer) T
	widen          func(T) groupBuffer
	wide           groupBuffer
}

func newKSourceAggregator(
	fieldIterators []*SourcedNodeIterator,
	groupIterators []*SourcedNodeIterator,
	aggFunc seq.AggFunc,
	columns []seq.AggValueColumns,
	collectSamples []bool,
	collectValues []bool,
	fn ExtractMIDFunc,
	limits AggLimits,
) (Aggregator, error) {
	switch len(groupIterators) {
	case 2:
		return newTypedKSourceAggregator[[2]uint32](
			fieldIterators, groupIterators, aggFunc, columns, collectSamples, collectValues, fn, limits,
			func(wide groupBuffer) [2]uint32 { return [2]uint32{wide[0], wide[1]} },
			func(group [2]uint32) groupBuffer { return groupBuffer{group[0], group[1]} },
		), nil
	case 3:
		return newTypedKSourceAggregator[[3]uint32](
			fieldIterators, groupIterators, aggFunc, columns, collectSamples, collectValues, fn, limits,
			func(wide groupBuffer) [3]uint32 { return [3]uint32{wide[0], wide[1], wide[2]} },
			func(group [3]uint32) groupBuffer { return groupBuffer{group[0], group[1], group[2]} },
		), nil
	case 4:
		return newTypedKSourceAggregator[[4]uint32](
			fieldIterators, groupIterators, aggFunc, columns, collectSamples, collectValues, fn, limits,
			func(wide groupBuffer) [4]uint32 { return [4]uint32{wide[0], wide[1], wide[2], wide[3]} },
			func(group [4]uint32) groupBuffer { return groupBuffer{group[0], group[1], group[2], group[3]} },
		), nil
	case 5:
		return newTypedKSourceAggregator[[5]uint32](
			fieldIterators, groupIterators, aggFunc, columns, collectSamples, collectValues, fn, limits,
			func(wide groupBuffer) [5]uint32 { return wide },
			func(group [5]uint32) groupBuffer { return group },
		), nil
	default:
		return nil, fmt.Errorf(
			"%w: unsupported number of group by fields: %d",
			consts.ErrInvalidAggQuery, len(groupIterators),
		)
	}
}

func newTypedKSourceAggregator[T groupTuple](
	fieldIterators []*SourcedNodeIterator,
	groupIterators []*SourcedNodeIterator,
	aggFunc seq.AggFunc,
	columns []seq.AggValueColumns,
	collectSamples []bool,
	collectValues []bool,
	fn ExtractMIDFunc,
	limits AggLimits,
	narrow func(groupBuffer) T,
	widen func(T) groupBuffer,
) *KSourceAggregator[T] {
	groups := make([]*TokenCachingSourcedNodeIterator, len(groupIterators))
	for i := range groupIterators {
		groups[i] = NewTokenCachingSourcedNodeIterator(groupIterators[i])
	}

	var fields []FieldAggregator[T]
	if len(fieldIterators) == 0 {
		if aggFunc == seq.AggFuncUnique {
			fields = append(fields, newUniqueFieldAggregator[T](columns[0]))
		} else {
			fields = append(fields, newCountFieldAggregator[T](columns[0]))
		}
	} else {
		fields = make([]FieldAggregator[T], len(fieldIterators))
		for i := range fieldIterators {
			if fieldIterators[i] == nil {
				fields[i] = newCountFieldAggregator[T](columns[i])
				continue
			}
			fields[i] = newValueFieldAggregator[T](
				columns[i], fieldIterators[i], false, collectSamples[i], collectValues[i], limits,
			)
		}
	}

	aggregator := &KSourceAggregator[T]{
		groups:       groups,
		fields:       fields,
		extractMID:   fn,
		groupSources: make([][]int, len(groups)),
		limits:       limits,
		narrow:       narrow,
		widen:        widen,
	}
	if limits.MaxGroupTokens > 0 {
		aggregator.seenBins = make(map[AggBin[T]]struct{}, limits.MaxGroupTokens+1)
	}
	return aggregator
}

func (n *KSourceAggregator[T]) Next(lids []node.LID) error {
	for i, group := range n.groups {
		sources, err := group.ConsumeTokenSource(lids)
		if err != nil {
			return err
		}
		n.groupSources[i] = sources
	}

	mids := n.extractMID(lids, n.midsBuf)
	n.midsBuf = mids[:0]

	n.groupValues = slices.Grow(n.groupValues[:0], len(lids))[:len(lids)]
	n.groupExists = slices.Grow(n.groupExists[:0], len(lids))[:len(lids)]

	for i := range lids {
		allMissing := true
		for j, sources := range n.groupSources {
			if sources[i] < 0 {
				n.wide[j] = missingGroupSource
				continue
			}
			n.wide[j] = uint32(sources[i])
			allMissing = false
		}

		if allMissing {
			n.groupNotExists++
			n.groupExists[i] = false
			continue
		}

		group := n.narrow(n.wide)
		n.groupValues[i] = group
		n.groupExists[i] = true

		if n.limits.MaxGroupTokens == 0 {
			continue
		}
		mid := seq.MID(consts.DummyMID)
		if mids != nil {
			mid = mids[i]
		}
		bin := AggBin[T]{MID: mid, Source: group}
		if _, ok := n.seenBins[bin]; ok {
			continue
		}
		if len(n.seenBins) >= n.limits.MaxGroupTokens {
			return consts.ErrTooManyGroupTokens
		}
		n.seenBins[bin] = struct{}{}
	}

	for _, field := range n.fields {
		_, err := field.next(lids, n.groupValues, n.groupExists, mids)
		if err != nil {
			return err
		}
	}
	return nil
}

func (n *KSourceAggregator[T]) Aggregate() (seq.AggregatableSamples, error) {
	for _, group := range n.groups {
		group.prefetchTokenValues()
	}
	for _, field := range n.fields {
		field.prefetchTokenValues()
	}

	bins := make(map[AggBin[T]][]*seq.SamplesContainer)
	pool := newValuePoolBuilder(len(n.fields))
	for slot, field := range n.fields {
		getContainers := func(bin AggBin[T]) *seq.SamplesContainer {
			containers, ok := bins[bin]
			if !ok {
				containers = make([]*seq.SamplesContainer, len(n.fields))
				for i := range containers {
					containers[i] = seq.NewSamplesContainers()
				}
				bins[bin] = containers
			}
			return containers[slot]
		}
		err := field.populate(n.groups, getContainers, pool.forSlot(slot))
		if err != nil {
			return seq.AggregatableSamples{}, err
		}
	}

	sortedBins := make([]aggBinTokens[T], 0, len(bins))
	for bin := range bins {
		sortedBins = append(sortedBins, aggBinTokens[T]{
			bin:    bin,
			tokens: n.groupTokens(bin.Source),
		})
	}
	slices.SortFunc(sortedBins, compareAggBinTokens[T])

	columns := make([]seq.AggValueColumns, len(n.fields))
	for i, field := range n.fields {
		columns[i] = field.valueColumns()
	}
	result := seq.NewAggregatableSamplesSlots(columns, len(n.groups), len(sortedBins))
	for i := range result.Values {
		result.Values[i].ValuesPool = seq.NewValuesPool(pool.values[i])
	}
	rows := make([]seq.AggRow, len(n.fields))
	for i := range sortedBins {
		for k := range rows {
			rows[k] = aggRowFromSamples(bins[sortedBins[i].bin][k])
		}
		result.AppendRows(sortedBins[i].tokens, sortedBins[i].bin.MID, rows)
	}
	for i := range result.Values {
		seq.SortCompressValuePool(&result.Values[i])
	}
	result.NotExists = n.groupNotExists
	return *result, nil
}

func (n *KSourceAggregator[T]) groupTokens(group T) []string {
	wide := n.widen(group)
	tokens := make([]string, len(n.groups))
	for i := range n.groups {
		source := wide[i]
		if source == missingGroupSource {
			tokens[i] = "_not_exists"
			continue
		}
		tokens[i] = n.groups[i].ValueBySource(source)
	}
	return tokens
}

func (n *KSourceAggregator[T]) Release() {
	for _, field := range n.fields {
		field.release()
	}
	for _, group := range n.groups {
		group.Release()
	}
}

// valuePoolBuilder builds per-slot value pools with unique value indexes,
// so the max values limit counts unique values of each field.
type valuePoolBuilder struct {
	values  [][]string
	indexes []map[string]uint32
}

func newValuePoolBuilder(slots int) valuePoolBuilder {
	return valuePoolBuilder{
		values:  make([][]string, slots),
		indexes: make([]map[string]uint32, slots),
	}
}

func (b *valuePoolBuilder) forSlot(slot int) *slotValuePool {
	return &slotValuePool{builder: b, slot: slot}
}

type slotValuePool struct {
	builder *valuePoolBuilder
	slot    int
}

func (p *slotValuePool) intern(value string, maxValues int) (uint32, error) {
	slot := p.slot
	builder := p.builder
	index := builder.indexes[slot]
	if index == nil {
		index = make(map[string]uint32)
		builder.indexes[slot] = index
	}
	if poolIdx, exists := index[value]; exists {
		return poolIdx, nil
	}
	poolIdx := uint32(len(builder.values[slot]))
	builder.values[slot] = append(builder.values[slot], value)
	index[value] = poolIdx
	if maxValues > 0 && len(index) > maxValues {
		return 0, consts.ErrTooManyFieldValues
	}
	return poolIdx, nil
}

func parseNum(str string) (float64, error) {
	// TODO: allow time.Duration and data units (kb, mb, gb, etc) parsing.
	num, err := strconv.ParseFloat(str, 64)
	if err != nil || math.IsNaN(num) || math.IsInf(num, 0) {
		return 0, fmt.Errorf("parse errors reached, last_value=%q", str)
	}
	return num, nil
}

// sourceCounter stores per-source totals for a single count aggregation.
type sourceCounter interface {
	update(sources []int, mids []seq.MID)
	get(group SourcedIterator) []aggBinCount
	notExists() int64
}

type aggBinCount struct {
	seq.AggBin
	count int64
}

func sortAggBinCounts(rows []aggBinCount) {
	slices.SortFunc(rows, func(left, right aggBinCount) int {
		return seq.CompareAggBin(left.AggBin, right.AggBin)
	})
}

func aggSamplesFromCounts(rows []aggBinCount) seq.AggregatableSamples {
	result := seq.NewAggregatableSamples(seq.AggFuncCount, 1, len(rows))
	for i := range rows {
		result.AppendRows([]string{rows[i].Token}, rows[i].MID, []seq.AggRow{{Total: rows[i].count}})
	}
	return *result
}

// plainSourceCounter is a counter used in ordinary aggregations.
type plainSourceCounter struct {
	countBySource sourceCountMap
	notExistsCnt  int64
}

func newPlainSourceCounter(sources int) *plainSourceCounter {
	return &plainSourceCounter{
		countBySource: newSourceCountMap(sources),
	}
}

func (c *plainSourceCounter) update(sources []int, _ []seq.MID) {
	for _, source := range sources {
		if source < 0 {
			c.notExistsCnt++
			continue
		}
		c.countBySource.add(uint32(source))
	}
}

func (c *plainSourceCounter) get(group SourcedIterator) []aggBinCount {
	sources := group.UniqueSources()
	if c.notExistsCnt > 0 {
		sources++
	}
	bins := make([]aggBinCount, 0, sources)
	for source, cnt := range c.countBySource.all() {
		bins = append(bins, aggBinCount{
			AggBin: seq.AggBin{
				Token: group.ValueBySource(source),
				MID:   consts.DummyMID,
			},
			count: int64(cnt),
		})
	}

	if c.notExistsCnt > 0 {
		bins = append(bins, aggBinCount{
			AggBin: seq.AggBin{
				Token: "_not_exists",
				MID:   consts.DummyMID,
			},
			count: c.notExistsCnt,
		})
	}
	sortAggBinCounts(bins)
	return bins
}

func (c *plainSourceCounter) notExists() int64 {
	return c.notExistsCnt
}

// tsSourceCounter is a per-source counter used in time series count aggregations.
type tsSourceCounter struct {
	counts       tsSourceCountMap
	notExistsCnt int64
}

func newTsSourceCounter(sources int) *tsSourceCounter {
	return &tsSourceCounter{
		counts: newTsSourceCountMap(sources),
	}
}

func (c *tsSourceCounter) update(sources []int, mids []seq.MID) {
	for i, mid := range mids {
		if sources[i] < 0 {
			c.notExistsCnt++
			continue
		}
		c.counts.add(uint32(sources[i]), mid)
	}
}

func (c *tsSourceCounter) get(group SourcedIterator) []aggBinCount {
	sources := group.UniqueSources()
	if c.notExistsCnt > 0 {
		sources++
	}
	rows := make([]aggBinCount, 0, sources)
	for source, bin := range c.counts.all() {
		rows = append(rows, aggBinCount{
			AggBin: seq.AggBin{
				Token: group.ValueBySource(source),
				MID:   bin.MID,
			},
			count: int64(bin.count),
		})
	}

	// FIXME(dkharms): It will not work correctly with time series, since
	// we also have to spread [notExists] across different time bins.
	if c.notExistsCnt > 0 {
		rows = append(rows, aggBinCount{
			AggBin: seq.AggBin{
				Token: "_not_exists",
				MID:   consts.DummyMID,
			},
			count: c.notExistsCnt,
		})
	}
	sortAggBinCounts(rows)
	return rows
}

func (c *tsSourceCounter) notExists() int64 {
	return c.notExistsCnt
}

type tsBinCount struct {
	MID   seq.MID
	count uint32
}

type tsSourceBinCount struct {
	source uint32
	bin    tsBinCount
}

const (
	sourceChunkSize = 1024
	sourceChunkMask = sourceChunkSize - 1
	// tsBinsArrayLimit max number of timestamp bins per source to keep in an array
	tsBinsArrayLimit = 8
)

type tsSourceChunk [sourceChunkSize][]tsBinCount

// tsSourceCountMap keeps timestamp-bin counts for each source. It's a hybrid data structure which combines arrays
// and a hashmap. An array is used for a particular source if the number of MID bins doesn't exceed tsBinsArrayLimit.
// When the number of MID bins exceeds this number, MID bins are migrated to the hashmap.
type tsSourceCountMap struct {
	chunks  []*tsSourceChunk
	mp      map[AggBin[uint32]]uint32
	mpUsed  []bool // indicates if source's MID bins were migrated to mp. Allocated lazily
	sources int
}

func newTsSourceCountMap(sources int) tsSourceCountMap {
	return tsSourceCountMap{
		sources: sources,
		chunks:  make([]*tsSourceChunk, (sources+sourceChunkSize-1)/sourceChunkSize),
		mp:      make(map[AggBin[uint32]]uint32),
	}
}

func (c *tsSourceCountMap) add(source uint32, mid seq.MID) {
	chunkIdx := source / sourceChunkSize
	chunk := c.chunks[chunkIdx]
	if chunk == nil {
		chunk = new(tsSourceChunk)
		c.chunks[chunkIdx] = chunk
	}

	bins := chunk[source%sourceChunkSize]

	for i := range bins {
		if bins[i].MID == mid {
			bins[i].count++
			return
		}
	}

	// a bin not found in chunked array
	if len(bins) == 0 {
		if c.mpUsed != nil && source < uint32(len(c.mpUsed)) && c.mpUsed[source] {
			c.mp[AggBin[uint32]{Source: source, MID: mid}]++
			return
		}

		// initial capacity is 2 for bins - a wild guess
		bins = make([]tsBinCount, 0, 2)
		chunk[source%sourceChunkSize] = append(bins, tsBinCount{MID: mid, count: 1})
	} else if len(bins) >= tsBinsArrayLimit {
		c.moveToMp(source, bins)
		c.mp[AggBin[uint32]{Source: source, MID: mid}] = 1
		return
	}

	chunk[source%sourceChunkSize] = append(bins, tsBinCount{MID: mid, count: 1})
}

// moveToMp moves MID bins to mp hashmap for a specified source
func (c *tsSourceCountMap) moveToMp(source uint32, bins []tsBinCount) {
	if c.mpUsed == nil {
		c.mpUsed = make([]bool, c.sources)
	}

	for _, bin := range bins {
		c.mp[AggBin[uint32]{Source: source, MID: bin.MID}] = bin.count
	}
	c.chunks[source/sourceChunkSize][source%sourceChunkSize] = nil
	c.mpUsed[source] = true
}

// all returns all source-MID pairs ordered by source
func (c *tsSourceCountMap) all() iter.Seq2[uint32, tsBinCount] {
	return func(yield func(source uint32, bin tsBinCount) bool) {
		var mpBins []tsSourceBinCount
		if len(c.mp) > 0 {
			mpBins = make([]tsSourceBinCount, 0, len(c.mp))
			for bin, count := range c.mp {
				mpBins = append(mpBins, tsSourceBinCount{
					source: bin.Source,
					bin:    tsBinCount{MID: bin.MID, count: count},
				})
			}
			slices.SortFunc(mpBins, func(a, b tsSourceBinCount) int {
				return cmp.Or(
					cmp.Compare(a.source, b.source),
					cmp.Compare(a.bin.MID, b.bin.MID),
				)
			})
		}

		// iterate over both mp and array bins and yield all (source, MID) bins ordered by source
		mpIdx := 0
		for chunkIdx, chunk := range c.chunks {
			if chunk == nil {
				continue
			}
			base := uint32(chunkIdx * sourceChunkSize)
			for offset, bins := range chunk {
				source := base + uint32(offset)
				for mpIdx < len(mpBins) && mpBins[mpIdx].source < source {
					if !yield(mpBins[mpIdx].source, mpBins[mpIdx].bin) {
						return
					}
					mpIdx++
				}
				for _, bin := range bins {
					if !yield(source, bin) {
						return
					}
				}
			}
		}
		for ; mpIdx < len(mpBins); mpIdx++ {
			if !yield(mpBins[mpIdx].source, mpBins[mpIdx].bin) {
				return
			}
		}
	}
}

// SingleSourceCountAggregator aggregates counts for a single source.
type SingleSourceCountAggregator struct {
	counter    sourceCounter
	group      SourcedIterator
	extractMID ExtractMIDFunc
	midsBuf    []seq.MID
}

func NewSingleSourceCountAggregator(
	iterator *SourcedNodeIterator, fn ExtractMIDFunc, timeseries bool,
) *SingleSourceCountAggregator {
	var counts sourceCounter
	if timeseries {
		counts = newTsSourceCounter(len(iterator.tids))
	} else {
		counts = newPlainSourceCounter(len(iterator.tids))
	}
	return &SingleSourceCountAggregator{
		counter:    counts,
		extractMID: fn,
		group:      iterator,
	}
}

// Next iterates over groupBy tree to count occurrence.
func (n *SingleSourceCountAggregator) Next(lids []node.LID) error {
	sources, err := n.group.ConsumeTokenSource(lids)
	if err != nil {
		return err
	}

	mids := n.extractMID(lids, n.midsBuf)
	n.midsBuf = mids[:0]

	n.counter.update(sources, mids)
	return nil
}

func (n *SingleSourceCountAggregator) Aggregate() (seq.AggregatableSamples, error) {
	result := aggSamplesFromCounts(n.counter.get(n.group))
	result.NotExists = n.counter.notExists()
	return result, nil
}

func (n *SingleSourceCountAggregator) Release() {
	n.group.Release()
}

// SingleSourceUniqueAggregator aggregates unique values for a single source.
type SingleSourceUniqueAggregator struct {
	group     *TokenCachingSourcedNodeIterator
	notExists int64
}

func NewSingleSourceUniqueAggregator(iterator *SourcedNodeIterator) *SingleSourceUniqueAggregator {
	return &SingleSourceUniqueAggregator{
		notExists: 0,
		group:     NewTokenCachingSourcedNodeIterator(iterator),
	}
}

// Next iterates over groupBy tree to count occurrence.
func (n *SingleSourceUniqueAggregator) Next(lids []node.LID) error {
	sources, err := n.group.ConsumeTokenSource(lids)
	if err != nil {
		return err
	}

	for i := range lids {
		if sources[i] < 0 {
			n.notExists++
		}
	}
	return nil
}

func (n *SingleSourceUniqueAggregator) Aggregate() (seq.AggregatableSamples, error) {
	n.group.prefetchTokenValues()

	tokens := make([]string, 0, n.group.UniqueSources())
	for source := range n.group.countBySource.all() {
		tokens = append(tokens, n.group.ValueBySource(source))
	}
	slices.Sort(tokens)

	result := seq.NewAggregatableSamples(seq.AggFuncUnique, 1, len(tokens))
	for _, token := range tokens {
		result.AppendRows([]string{token}, consts.DummyMID, []seq.AggRow{{}})
	}
	result.NotExists = n.notExists
	return *result, nil
}

func (n *SingleSourceUniqueAggregator) Release() {
	n.group.Release()
}

type SingleSourceHistogramAggregator struct {
	aggFunc        seq.AggFunc
	field          *TokenCachingSourcedNodeIterator
	histogram      map[seq.MID]*seq.SamplesContainer
	collectSamples bool
	extractMID     ExtractMIDFunc
	midsBuf        []seq.MID
}

func NewSingleSourceHistogramAggregator(
	field *SourcedNodeIterator, aggFunc seq.AggFunc, collectSamples bool, fn ExtractMIDFunc,
) *SingleSourceHistogramAggregator {
	return &SingleSourceHistogramAggregator{
		aggFunc:        aggFunc,
		field:          NewTokenCachingSourcedNodeIterator(field),
		histogram:      make(map[seq.MID]*seq.SamplesContainer),
		collectSamples: collectSamples,
		extractMID:     fn,
	}
}

func (n *SingleSourceHistogramAggregator) Next(lids []node.LID) error {
	sources, err := n.field.ConsumeTokenSource(lids)
	if err != nil {
		return err
	}

	mids := n.extractMID(lids, n.midsBuf)
	n.midsBuf = mids[:0]

	for i := range lids {
		mid := seq.MID(consts.DummyMID)
		if mids != nil {
			mid = mids[i]
		}
		if _, ok := n.histogram[mid]; !ok {
			n.histogram[mid] = seq.NewSamplesContainers()
		}
		histogram := n.histogram[mid]

		if sources[i] < 0 {
			histogram.NotExists++
			continue
		}

		// TODO(dkharms): Sequence of `source` values
		// is in a random order so we again lose benefits of kernel read-ahead.
		// Maybe it's worth it to do something like [prefetchTokenValues].
		value := n.field.ValueBySource(uint32(sources[i]))
		num, err := parseNum(value)
		if err != nil {
			return err
		}

		histogram.InsertNTimes(num, 1)
		if n.collectSamples {
			histogram.InsertSample(num)
		}
	}
	return nil
}

func (n *SingleSourceHistogramAggregator) Aggregate() (seq.AggregatableSamples, error) {
	bins := make([]seq.AggBin, 0, len(n.histogram))
	for mid := range n.histogram {
		bins = append(bins, seq.AggBin{MID: mid})
	}
	slices.SortFunc(bins, seq.CompareAggBin)

	result := seq.NewAggregatableSamples(n.aggFunc, 1, len(bins))
	for i := range bins {
		result.AppendRows([]string{bins[i].Token}, bins[i].MID, []seq.AggRow{aggRowFromSamples(n.histogram[bins[i].MID])})
	}
	return *result, nil
}

func (n *SingleSourceHistogramAggregator) Release() {
	n.field.Release()
}

type SourcedIterator interface {
	ConsumeTokenSource(lids []node.LID) ([]int, error)
	ValueBySource(source uint32) string
	UniqueSources() int
	Release()
}

// SourcedNodeIterator can iterate the sourced node that returns source, which means index in a tids slice.
type SourcedNodeIterator struct {
	sourcedNode node.Sourced
	ti          tokenIndex
	tids        []uint32
	field       string

	uniqSourcesLimit iteratorLimit
	uniqueSources    *bitset.BitSet
	uniqueSourcesCnt int

	lastID     node.LID
	lastSource uint32

	sourcesBuf []int
}

func NewSourcedNodeIterator(sourced node.Sourced, ti tokenIndex, tids []uint32, field string, limit iteratorLimit) *SourcedNodeIterator {
	lastID, lastSource := sourced.NextSourced()
	return &SourcedNodeIterator{
		sourcedNode:      sourced,
		ti:               ti,
		tids:             tids,
		field:            field,
		uniqSourcesLimit: limit,
		uniqueSources:    bitset.New(uint(len(tids))),
		lastID:           lastID,
		lastSource:       lastSource,
	}
}

// ConsumeTokenSource resolves token sources for a batch of lids.
// The returned slice is owned by the iterator and reused on the next call.
func (s *SourcedNodeIterator) ConsumeTokenSource(lids []node.LID) ([]int, error) {
	s.sourcesBuf = slices.Grow(s.sourcesBuf[:0], len(lids))[:len(lids)]

	for i, lid := range lids {
		for s.lastID.Less(lid) {
			lastID, lastSource := s.sourcedNode.NextSourcedGeq(lid)
			s.lastID = lastID
			s.lastSource = lastSource
		}

		if s.lastID.IsNull() || s.lastID != lid {
			s.sourcesBuf[i] = -1
			continue
		}

		isNewSource := !s.uniqueSources.Test(uint(s.lastSource))
		if isNewSource {
			s.uniqueSources.Set(uint(s.lastSource))
			s.uniqueSourcesCnt++
			if s.uniqSourcesLimit.limit > 0 && s.uniqueSourcesCnt > s.uniqSourcesLimit.limit {
				s.sourcesBuf[i] = -1
				return nil, fmt.Errorf("%w: iterator limit is exceeded", s.uniqSourcesLimit.err)
			}
		}

		s.sourcesBuf[i] = int(s.lastSource)
	}

	return s.sourcesBuf, nil
}

func (s *SourcedNodeIterator) ValueBySource(source uint32) string {
	return string(s.ti.GetValByTID(s.tids[source], s.field))
}

func (s *SourcedNodeIterator) UniqueSources() int {
	return s.uniqueSourcesCnt
}

func (s *SourcedNodeIterator) Release() {
	if s.sourcedNode != nil {
		s.sourcedNode.Release()
		s.sourcedNode = nil
	}
}

// TokenCachingSourcedNodeIterator caches token values for aggregators that resolve them repeatedly.
// It can also prefetch all values of touched sources/TIDs into a tokensCache to minimize random IO.
// Note: if an aggregator maintains a source-ordered collection and can request values from token index
// by source order, it should ideally use SourcedNodeIterator.
type TokenCachingSourcedNodeIterator struct {
	*SourcedNodeIterator

	tokensCache   map[uint32]string
	countBySource sourceCountMap
}

func NewTokenCachingSourcedNodeIterator(iterator *SourcedNodeIterator) *TokenCachingSourcedNodeIterator {
	return &TokenCachingSourcedNodeIterator{
		SourcedNodeIterator: iterator,
		tokensCache:         make(map[uint32]string),
		countBySource:       newSourceCountMap(len(iterator.tids)),
	}
}

func (s *TokenCachingSourcedNodeIterator) ConsumeTokenSource(lids []node.LID) ([]int, error) {
	sources, err := s.SourcedNodeIterator.ConsumeTokenSource(lids)
	if err != nil {
		return nil, err
	}

	for _, source := range sources {
		if source >= 0 {
			s.countBySource.add(uint32(source))
		}
	}

	return sources, nil
}

func (s *TokenCachingSourcedNodeIterator) prefetchTokenValues() {
	if s.ti == nil || s.UniqueSources() == 0 {
		return
	}
	for source := range s.countBySource.all() {
		s.tokensCache[source] = string(s.ti.GetValByTID(s.tids[source], s.field))
	}
}

func (s *TokenCachingSourcedNodeIterator) ValueBySource(source uint32) string {
	if val, ok := s.tokensCache[source]; ok {
		return val
	}

	const useCacheThreshold = 2
	if s.countBySource.count(source) < useCacheThreshold {
		return string(s.ti.GetValByTID(s.tids[source], s.field))
	}

	val := string(s.ti.GetValByTID(s.tids[source], s.field))
	s.tokensCache[source] = val

	return val
}

// sourceCountMap keeps a number of occurrences for each source. It uses a chunked array
// for better performance.
type sourceCountMap struct {
	chunks []*[sourceChunkSize]uint64
}

func newSourceCountMap(size int) sourceCountMap {
	return sourceCountMap{
		chunks: make([]*[sourceChunkSize]uint64, (size+sourceChunkSize-1)/sourceChunkSize),
	}
}

// add increments a counter by source
func (c *sourceCountMap) add(source uint32) {
	chunkIdx := int(source / sourceChunkSize)
	chunk := c.chunks[chunkIdx]
	if chunk == nil {
		chunk = &[sourceChunkSize]uint64{}
		c.chunks[chunkIdx] = chunk
	}

	offset := source & sourceChunkMask
	chunk[offset]++
}

func (c *sourceCountMap) count(source uint32) uint64 {
	chunk := c.chunks[source/sourceChunkSize]
	if chunk == nil {
		return 0
	}
	return chunk[source&sourceChunkMask]
}

func (c *sourceCountMap) all() iter.Seq2[uint32, uint64] {
	return func(yield func(source uint32, count uint64) bool) {
		for chunkID, chunk := range c.chunks {
			if chunk == nil {
				continue
			}
			for offset, count := range chunk {
				if count == 0 {
					continue
				}
				if !yield(uint32(chunkID*sourceChunkSize+offset), count) {
					return
				}
			}
		}
	}
}

func provideExtractTimeFunc(sw *stopwatch.Stopwatch, idx idsIndex, interval int64) ExtractMIDFunc {
	if interval <= 0 {
		// Dummy implementation for aggregation without time series.
		return ExtractMIDFunc(func([]node.LID, []seq.MID) []seq.MID {
			return nil
		})
	}

	bin := seq.MillisToMID(uint64(interval))
	timer := sw.Timer("agg_get_mid")
	return ExtractMIDFunc(func(lids []node.LID, dst []seq.MID) []seq.MID {
		timer.Start()
		mids := idx.GetMIDs(lids, dst)
		timer.Stop()
		for i, mid := range mids {
			mids[i] = mid - mid%bin
		}
		return mids
	})
}

// QueryStats carries search-side statistics used to choose an aggregation plan.
type QueryStats struct {
	EstimatedSearchLIDs int
	LIDRange            int
}

func NewQueryStats(sample []node.LID, minLID, maxLID uint32) QueryStats {
	return QueryStats{
		EstimatedSearchLIDs: estimateSearchLIDs(sample, minLID, maxLID),
		LIDRange:            int(maxLID - minLID + 1),
	}
}

// estimateSearchLIDs extrapolates total matching LIDs from the first search batch density.
func estimateSearchLIDs(batch []node.LID, minLID, maxLID uint32) int {
	// TODO check reverse order
	if len(batch) == 0 {
		return 0
	}

	searchRange := int(maxLID - minLID + 1)
	if searchRange == 0 {
		return 0
	}

	firstLID := int(batch[0].Unpack())
	lastLID := int(batch[len(batch)-1].Unpack())
	batchRange := util.Abs(lastLID - firstLID)

	if batchRange == 0 {
		batchRange = 1
	}

	n := len(batch) * searchRange / batchRange
	if n < len(batch) {
		n = len(batch)
	}
	if n > searchRange {
		n = searchRange
	}
	return n
}

// treeAggOps roughly estimates CPU operations (complexity) for OR tree aggregation
func treeAggOps(searchLids, aggTids int) int {
	// We overestimate number of CPU operations to be aggTids for each lid pass to an agg tree
	// instead of log2(aggTids), even though agg tree is a binary tree.
	// When skipping happens in agg tree we 'NextGeq' each tree node, while log2(tids) complexity is acheived only
	// when we do not skip lids at all. If no skipping happens, then column plan is way more effective anyway.
	// Therefore, tids is more realstic estimation than just log2(tids).
	return searchLids * aggTids
}

// columnAggOps roughly estimates CPU operations (complexity) for materialized column aggregation
func columnAggOps(searchLids, aggLids int) int {
	return searchLids + aggLids
}

func useColumnAggPlan(stats QueryStats, aggTidsCount int) bool {
	if aggTidsCount == 0 {
		return false
	}

	return columnAggOps(stats.EstimatedSearchLIDs, stats.LIDRange) < treeAggOps(stats.EstimatedSearchLIDs, aggTidsCount)
}
