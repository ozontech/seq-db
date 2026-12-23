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

// ExtractMIDFunc is necessary since in aggregators we do not have [idsIndex] interface,
// we need a way to extract timestamps of documents to build time series.
// Must return nil slice for ordinary aggs.
type ExtractMIDFunc func(lids []node.LID, dst []seq.MID) []seq.MID

// twoSources contains sources for groupBy and field
// Source actually means id in the TIDs slice.
type twoSources struct {
	GroupBySource uint32
	FieldSource   uint32
}

// TwoSourceAggregator implements Aggregator interface
// and can iterate over groupBy and field node.Sourced to collect a histogram.
// TODO(cheb0) probably need to rename to ManySourceAggregator.
type TwoSourceAggregator struct {
	groupBy *TokenCachingSourcedNodeIterator
	fields  []FieldAggregator
	// groupNotExists is the counter for non-existent groups.
	groupNotExists int64
	// legacyNotExists calculates top-level not_exists same as TwoSourceAggregator did for single-field agg - docs which do not have both group and field are not counted in not_exists
	legacyNotExists bool
	// extractMID will be used for building time series.
	extractMID ExtractMIDFunc
	midsBuf    []seq.MID
}

func NewGroupAndFieldAggregator(
	fieldIterator, groupByIterator *SourcedNodeIterator, aggFunc seq.AggFunc,
	fn ExtractMIDFunc, collectSamples bool, collectValues bool,
	limits AggLimits,
) *TwoSourceAggregator {
	fieldAgg := newValueFieldAggregator(aggFunc.RequiredValueColumns(), fieldIterator, true, collectSamples, collectValues, limits)
	return NewMultiFieldAggregator(groupByIterator, []FieldAggregator{fieldAgg}, fn, true)
}

func NewMultiFieldAggregator(
	groupByIterator *SourcedNodeIterator, fields []FieldAggregator,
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
		legacyCnt, err := f.next(lids, groupSources, mids)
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
	bins := make(map[seq.AggBin][]*seq.SamplesContainer, n.groupBy.UniqueSources())
	pool := newValuePoolBuilder(slotCnt)

	for slot, f := range n.fields {
		getContainers := func(bin seq.AggBin) *seq.SamplesContainer {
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
		err := f.populate(n.groupBy, getContainers, pool.forSlot(slot))
		if err != nil {
			return seq.AggregatableSamples{}, err
		}
	}

	sortedBins := make([]seq.AggBin, 0, len(bins))
	for bin := range bins {
		sortedBins = append(sortedBins, bin)
	}
	slices.SortFunc(sortedBins, seq.CompareAggBin)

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
			rows[k] = aggRowFromSamples(bins[sortedBins[i]][k])
		}
		result.AppendRows([]string{sortedBins[i].Token}, sortedBins[i].MID, rows)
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
type FieldAggregator interface {
	next(lids []node.LID, groupSources []int, mids []seq.MID) (int64, error)
	populate(
		groupBy *TokenCachingSourcedNodeIterator,
		getContainer func(seq.AggBin) *seq.SamplesContainer,
		pool *slotValuePool,
	) error
	prefetchTokenValues()
	valueColumns() seq.AggValueColumns
	release()
}

// ValueFieldAggregator computes the aggregation state of a single field slot. If we compute a few aggregates for a single field,
// then a single ValueFieldAggregator is created for both computes, i.e. a single ValueFieldAggregator can compute both
// avg(f) and min(f).
type ValueFieldAggregator struct {
	columns        seq.AggValueColumns
	field          *TokenCachingSourcedNodeIterator
	limits         AggLimits
	collectNumeric bool
	collectSamples bool
	collectValues  bool
	// legacyNotExists calculates top-level not_exists same as TwoSourceAggregator did for single-field agg - docs which do not have both group and field are not counted in not_exists
	legacyNotExists bool
	// groupByNotExists is the map to count non-existent groups by source.
	groupByNotExists map[uint32]int64
	// countBySource map to count occurrences by histogram source.
	countBySource map[AggBin[twoSources]]int64
}

func newValueFieldAggregator(
	columns seq.AggValueColumns, fieldIterator *SourcedNodeIterator,
	legacy bool, collectSamples bool, collectValues bool, limits AggLimits,
) *ValueFieldAggregator {
	return &ValueFieldAggregator{
		columns:          columns,
		field:            NewTokenCachingSourcedNodeIterator(fieldIterator),
		limits:           limits,
		legacyNotExists:  legacy,
		collectNumeric:   columns.Sums || columns.Mins || columns.Maxs,
		collectSamples:   collectSamples,
		collectValues:    collectValues,
		groupByNotExists: make(map[uint32]int64),
		countBySource:    make(map[AggBin[twoSources]]int64),
	}
}

// next consumes a batch of lids. It returns the number of documents without a
// group which have the field present; the value is used only if legacyNotExists is enabled.
func (f *ValueFieldAggregator) next(lids []node.LID, groupSources []int, mids []seq.MID) (int64, error) {
	fieldSources, err := f.field.ConsumeTokenSource(lids)
	if err != nil {
		return 0, err
	}

	var legacyGroupNotExists int64
	for i := range lids {
		fieldSource := fieldSources[i]
		groupSource := groupSources[i]

		if groupSource < 0 {
			// Group does not exist. The fields flavor counts such documents
			// at the group level; the legacy flavor counts only those with the field.
			if f.legacyNotExists && fieldSource >= 0 {
				legacyGroupNotExists++
			}
			continue
		}

		if fieldSource < 0 {
			// Field does not exist, but group exists.
			f.groupByNotExists[uint32(groupSource)]++
			continue
		}

		mid := seq.MID(consts.DummyMID)
		if mids != nil {
			mid = mids[i]
		}

		// Both group and field exist, increment the count for the combined sources.
		source := AggBin[twoSources]{
			MID: mid,
			Source: twoSources{
				GroupBySource: uint32(groupSource),
				FieldSource:   uint32(fieldSource),
			},
		}

		f.countBySource[source]++
	}
	return legacyGroupNotExists, nil
}

func (f *ValueFieldAggregator) prefetchTokenValues() {
	f.field.prefetchTokenValues()
}

func (f *ValueFieldAggregator) populate(
	groupBy *TokenCachingSourcedNodeIterator,
	getContainer func(seq.AggBin) *seq.SamplesContainer,
	pool *slotValuePool,
) error {
	for groupBySource, cnt := range f.groupByNotExists {
		container := getContainer(seq.AggBin{Token: groupBy.ValueBySource(groupBySource)})
		container.NotExists = cnt
	}

	for bin, cnt := range f.countBySource {
		// Name of the group, for example, it can be service name.
		container := getContainer(seq.AggBin{MID: bin.MID, Token: groupBy.ValueBySource(bin.Source.GroupBySource)})

		// For example, for a value named "request_duration" it can be "42.13"
		value := f.field.ValueBySource(bin.Source.FieldSource)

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

func (f *ValueFieldAggregator) valueColumns() seq.AggValueColumns {
	return f.columns
}

func (f *ValueFieldAggregator) release() {
	f.field.Release()
}

// CountFieldAggregator used as a FieldAggregator in multi-field aggs if the corresponding field slot is count func.
// Example: max(rps), count() by service. We create a CountFieldAggregator for count() expression.
type CountFieldAggregator struct {
	columns seq.AggValueColumns
	// counts keeps per group source (and time bin) document counts for the count slot.
	counts map[AggBin[uint32]]int64
}

func newCountFieldAggregator(columns seq.AggValueColumns) *CountFieldAggregator {
	return &CountFieldAggregator{
		columns: columns,
		counts:  make(map[AggBin[uint32]]int64),
	}
}

func (f *CountFieldAggregator) next(lids []node.LID, groupSources []int, mids []seq.MID) (int64, error) {
	for i := range lids {
		groupSource := groupSources[i]
		if groupSource < 0 {
			continue
		}
		mid := seq.MID(consts.DummyMID)
		if mids != nil {
			mid = mids[i]
		}
		f.counts[AggBin[uint32]{MID: mid, Source: uint32(groupSource)}]++
	}
	return 0, nil
}

func (f *CountFieldAggregator) prefetchTokenValues() {}

func (f *CountFieldAggregator) populate(
	groupBy *TokenCachingSourcedNodeIterator,
	getContainer func(seq.AggBin) *seq.SamplesContainer,
	_ *slotValuePool,
) error {
	for bin, cnt := range f.counts {
		container := getContainer(seq.AggBin{MID: bin.MID, Token: groupBy.ValueBySource(bin.Source)})
		container.Total = cnt
	}
	return nil
}

func (f *CountFieldAggregator) valueColumns() seq.AggValueColumns {
	return f.columns
}

func (f *CountFieldAggregator) release() {}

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
