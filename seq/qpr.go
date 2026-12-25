package seq

import (
	"bytes"
	"cmp"
	"container/heap"
	"fmt"
	"math"
	"slices"
	"sort"
	"unsafe"

	"github.com/valyala/fastrand"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/metric"
	"github.com/ozontech/seq-db/util"
)

type DocsOrder uint8

const (
	DocsOrderDesc DocsOrder = 0
	DocsOrderAsc  DocsOrder = 1
)

func (o DocsOrder) IsDesc() bool {
	return o == DocsOrderDesc
}

func (o DocsOrder) IsReverse() bool {
	return o == DocsOrderAsc
}

type AggOrder int

const (
	AggOrderDesc AggOrder = iota
	AggOrderAsc
)

type AggLimit struct {
	Limit   uint32
	Order   AggOrder
	OrderBy uint32 // index into AggregateArgs.Fields the top-k is ranked by
}

const (
	SizeOfIDSource            = int(unsafe.Sizeof(IDSource{}))
	SizeOfErrorSource         = int(unsafe.Sizeof(ErrorSource{}))
	SizeOfAggBin              = int(unsafe.Sizeof(AggBin{}))
	SizeOfAggregatableSamples = int(unsafe.Sizeof(AggregatableSamples{}))
	SizeOfQPR                 = int(unsafe.Sizeof(QPR{}))
)

func (f DocsOrder) String() string {
	switch f {
	case DocsOrderDesc:
		return "desc"
	case DocsOrderAsc:
		return "asc"
	default:
		return "unknown"
	}
}

type IDSource struct {
	ID     ID
	Source uint64
	Hint   string
}

func (id *IDSource) Equal(check IDSource) bool {
	return id.ID.Equal(check.ID) && id.Source == check.Source
}

func (id *IDSource) MemUsage() int {
	if id == nil {
		return 0
	}
	return SizeOfIDSource + len(id.Hint)
}

type IDSources []IDSource

func (p IDSources) Len() int           { return len(p) }
func (p IDSources) Less(i, j int) bool { return Less(p[i].ID, p[j].ID) }
func (p IDSources) Swap(i, j int)      { p[i], p[j] = p[j], p[i] }

func (p IDSources) IDs() []ID {
	ids := make([]ID, len(p))
	for i, id := range p {
		ids[i] = id.ID
	}
	return ids
}

func (p IDSources) ApplyHint(hint string) {
	for i := range p {
		p[i].Hint = hint
	}
}

type ErrorSource struct {
	ErrStr string
	Source uint64
}

func (e *ErrorSource) MemUsage() int {
	if e == nil {
		return 0
	}
	return SizeOfErrorSource + len(e.ErrStr)
}

// QPR query partial result, stores intermediate result of running query e.g. result from only one fraction or particular store.
// TODO: remove single Agg when n-agg support in proxy is deployed
type QPR struct {
	IDs       IDSources
	Histogram map[MID]uint64
	Aggs      []AggregatableSamples
	Total     uint64
	Errors    []ErrorSource
}

func (q *QPR) Empty() bool {
	if len(q.IDs) != 0 || len(q.Histogram) != 0 {
		return false
	}
	// Aggs may contain zero-row aggregation state. It is empty unless one of the
	// aggregations has rows or a non-zero NotExists counter.
	for i := range q.Aggs {
		if q.Aggs[i].Count() > 0 || q.Aggs[i].NotExists != 0 {
			return false
		}
	}
	return true
}

// MemUsage returns estimated total memory used by the QPR and its nested structs.
func (q *QPR) MemUsage() int {
	if q == nil {
		return 0
	}
	total := SizeOfQPR

	for i := range q.IDs {
		total += q.IDs[i].MemUsage()
	}
	for range q.Histogram {
		total += util.SizeOfUint64 + util.SizeOfUint64
	}
	for i := range q.Aggs {
		total += q.Aggs[i].MemUsage()
	}
	for i := range q.Errors {
		total += q.Errors[i].MemUsage()
	}

	return total
}

func (q *QPR) CompressForMemoryLimit(configuredLimit int) int {
	uncompressedMemUsage := q.MemUsage()
	q.ToCompressed()
	compressedMemUsage := q.MemUsage()
	if uncompressedMemUsage > math.MaxInt/configuredLimit {
		return math.MaxInt
	}
	return configuredLimit * uncompressedMemUsage / compressedMemUsage
}

func (q *QPR) Aggregate(args []AggregateArgs) []AggregationResult {
	allAggregations := make([]AggregationResult, len(q.Aggs))
	for i := range q.Aggs {
		allAggregations[i] = q.Aggs[i].Aggregate(args[i])
	}
	return allAggregations
}

func (q *QPR) CombineErrors() string {
	x := make([]byte, 0)
	for k, err := range q.Errors {
		if k > 5 {
			break
		}
		x = append(x, err.ErrStr...)
	}

	return string(x)
}

type AggFunc byte

const (
	AggFuncCount = iota
	AggFuncSum
	AggFuncMin
	AggFuncMax
	AggFuncAvg
	AggFuncQuantile
	AggFuncUnique
	AggFuncUniqueCount
)

func (f AggFunc) String() string {
	switch f {
	case AggFuncCount:
		return "count"
	case AggFuncSum:
		return "sum"
	case AggFuncMin:
		return "min"
	case AggFuncMax:
		return "max"
	case AggFuncAvg:
		return "avg"
	case AggFuncQuantile:
		return "quantile"
	case AggFuncUnique:
		return "unique"
	case AggFuncUniqueCount:
		return "unique_count"
	default:
		return "unknown"
	}
}

type AggBin struct {
	MID   MID
	Token string
}

func (b *AggBin) MemUsage() int {
	if b == nil {
		return 0
	}
	return SizeOfAggBin + len(b.Token)
}

type AggBinRow struct {
	Bin AggBin
	Row AggRow
}

func CompareAggBin(a, b AggBin) int {
	return cmp.Or(
		cmp.Compare(b.MID, a.MID),
		cmp.Compare(a.Token, b.Token),
	)
}

func SortAggBinRows(bins []AggBinRow) {
	slices.SortFunc(bins, func(a, b AggBinRow) int {
		return CompareAggBin(a.Bin, b.Bin)
	})
}

// AggregatableSamples is an aggregation partial state.
// All columns Values must be sorted via the following comparator: (MID desc, Tokens asc)
type AggregatableSamples struct {
	Tokens    []Column[[]byte]
	MIDs      Column[int64] // nil for ordinary aggs
	Values    []AggValues
	NotExists int64
	terminal  bool // terminal marks that this samples is results of terminal QPR merge, no further merge is allowed
}

func NewAggregatableSamples(fn AggFunc, tokens, capacity int) *AggregatableSamples {
	return NewAggregatableSamplesSlots([]AggValueColumns{fn.RequiredValueColumns()}, tokens, capacity)
}

func NewAggregatableSamplesSlots(columns []AggValueColumns, tokens, capacity int) *AggregatableSamples {
	agg := &AggregatableSamples{
		Tokens: make([]Column[[]byte], tokens),
		Values: make([]AggValues, len(columns)),
	}
	for i := range agg.Tokens {
		agg.Tokens[i] = NewStringColumn(capacity)
	}
	for i := range agg.Values {
		agg.Values[i] = NewAggValues(columns[i], capacity)
	}
	return agg
}

func NewAggregatableSamplesFromColumns(columns []AggValueColumns, tokens []Column[[]byte]) *AggregatableSamples {
	agg := &AggregatableSamples{
		Tokens: tokens,
		Values: make([]AggValues, len(columns)),
	}
	for i := range agg.Values {
		agg.Values[i] = NewAggValues(columns[i], 0)
	}
	return agg
}

func (q *AggregatableSamples) AppendRows(tokens []string, mid MID, rows []AggRow) {
	if len(tokens) != len(q.Tokens) || len(rows) != len(q.Values) {
		return
	}
	for i, token := range tokens {
		q.Tokens[i].Append([]byte(token))
	}
	q.appendMID(mid)
	for i := range q.Values {
		q.Values[i].appendRow(&rows[i])
	}
}

func (q *AggregatableSamples) appendMID(mid MID) {
	if mid == consts.DummyMID && q.MIDs == nil {
		return
	}
	if q.MIDs == nil {
		q.MIDs = NewInt64Column(q.tokenCount() - 1)
	}
	for q.MIDs.Len() < q.tokenCount()-1 {
		q.MIDs.Append(int64(consts.DummyMID))
	}
	q.MIDs.Append(int64(mid))
}

func (q *AggregatableSamples) tokenCount() int {
	if len(q.Tokens) == 0 {
		return 0
	}
	return q.Tokens[0].Len()
}

func (q *AggregatableSamples) Count() int {
	if q.MIDs != nil {
		return q.MIDs.Len()
	}
	return q.tokenCount()
}

type AggregationBucket struct {
	Name      string
	Keys      []string
	Value     float64
	Quantiles []float64
	NotExists int64
	MID       MID
	Values    []AggregationBucketValue // multi-field agg support
}

type AggregationBucketValue struct {
	Value     float64
	Quantiles []float64
	NotExists int64
}

type AggregationResult struct {
	Buckets   []AggregationBucket
	NotExists int64
}

type AggregateArgs struct {
	Func                 AggFunc
	SkipWithoutTimestamp bool
	Quantiles            []float64
	Fields               []AggregateFieldArgs
	Limit                AggLimit
}

type AggregateFieldArgs struct {
	Slot      int
	Func      AggFunc
	Quantiles []float64
}

type AggFieldArg struct {
	Field     string
	Func      AggFunc
	Quantiles []float64
}

// PlanAggValueSlots derives aggregation "slots" which will be returned by aggregators.
// The simple reason for these slots to exists is ability to compute several aggregates for same field.
// Say, the query max(request_body), min(request_time), avg(request_body) by service. There are three AggFieldArg objects
// but aggregators will yield two slots:
// 1. request_body slot with AggValueColumns with marked with max and sums columns
// 2. request_time slot with AggValueColumns with marked with min column
func PlanAggValueSlots(fields []AggFieldArg) ([]AggValueColumns, []int) {
	var slots []AggValueColumns
	slotOf := make([]int, len(fields))
	slotByIdx := make(map[string]int, len(fields))
	for i, f := range fields {
		columns := f.Func.RequiredValueColumns()
		if idx, ok := slotByIdx[f.Field]; ok {
			slots[idx] = slots[idx].Union(columns)
			slotOf[i] = idx
			continue
		}
		slotByIdx[f.Field] = len(slots)
		slotOf[i] = len(slots)
		slots = append(slots, columns)
	}
	return slots, slotOf
}

func FieldsArgs(fields []AggFieldArg) []AggregateFieldArgs {
	_, slotOf := PlanAggValueSlots(fields)
	args := make([]AggregateFieldArgs, len(fields))
	for i, f := range fields {
		args[i] = AggregateFieldArgs{Slot: slotOf[i], Func: f.Func, Quantiles: f.Quantiles}
	}
	return args
}

func (q *AggregatableSamples) Aggregate(args AggregateArgs) AggregationResult {
	if len(args.Fields) > 0 {
		return q.aggregateMulti(args)
	}

	buckets := make([]AggregationBucket, 0, q.Count())

	tokenIters := make([]Iter[[]byte], len(q.Tokens))
	for i := range q.Tokens {
		tokenIters[i] = q.Tokens[i].NewIter()
	}
	var mids Iter[int64]
	if q.MIDs != nil {
		mids = q.MIDs.NewIter()
		mids.Next()
	}
	rows := q.Values[0].NewAggBinIter()
	rows.Next()
	keys := make([]string, len(tokenIters))
	for tokenIters[0].Next() {
		for i := 1; i < len(tokenIters); i++ {
			tokenIters[i].Next()
		}
		for i := range tokenIters {
			keys[i] = string(tokenIters[i].Value())
		}
		mid := MID(consts.DummyMID)
		if mids != nil {
			mid = MID(mids.Value())
			mids.Next()
		}
		if args.SkipWithoutTimestamp && mid == consts.DummyMID {
			rows.Next()
			continue
		}
		bin := AggBin{MID: mid, Token: keys[0]}
		bucket := aggBucket(bin, rows.Row(), args)
		if len(keys) > 1 {
			bucket.Keys = slices.Clone(keys)
		}
		buckets = append(buckets, bucket)
		rows.Next()
	}

	sortBuckets(args, buckets)

	return AggregationResult{
		Buckets:   buckets,
		NotExists: q.NotExists,
	}
}

func (q *AggregatableSamples) aggregateMulti(args AggregateArgs) AggregationResult {
	buckets := make([]AggregationBucket, 0, q.Count())

	tokenIters := make([]Iter[[]byte], len(q.Tokens))
	for i := range q.Tokens {
		tokenIters[i] = q.Tokens[i].NewIter()
	}
	var mids Iter[int64]
	if q.MIDs != nil {
		mids = q.MIDs.NewIter()
		mids.Next()
	}
	rows := make([]*AggRowIter, len(q.Values))
	for i := range q.Values {
		rows[i] = q.Values[i].NewAggBinIter()
		rows[i].Next()
	}
	keys := make([]string, len(tokenIters))
	for tokenIters[0].Next() {
		for i := 1; i < len(tokenIters); i++ {
			tokenIters[i].Next()
		}
		for i := range tokenIters {
			keys[i] = string(tokenIters[i].Value())
		}
		mid := MID(consts.DummyMID)
		if mids != nil {
			mid = MID(mids.Value())
			mids.Next()
		}
		if args.SkipWithoutTimestamp && mid == consts.DummyMID {
			for i := range rows {
				rows[i].Next()
			}
			continue
		}
		bucket := AggregationBucket{
			Name:   keys[0],
			MID:    mid,
			Values: make([]AggregationBucketValue, len(args.Fields)),
		}
		if len(keys) > 1 {
			bucket.Keys = slices.Clone(keys)
		}
		for i, f := range args.Fields {
			bucket.Values[i] = aggBucketValue(rows[f.Slot].Row(), f.Func, f.Quantiles)
		}
		buckets = append(buckets, bucket)
		for i := range rows {
			rows[i].Next()
		}
	}

	if args.Limit.Limit > 0 {
		orderBy := args.Limit.OrderBy
		slices.SortFunc(buckets, func(left, right AggregationBucket) int {
			return cmp.Or(
				cmp.Compare(left.MID, right.MID),
				cmpLimitValues(left.Values[orderBy].Value, right.Values[orderBy].Value, args.Limit.Order),
				compareAggregationBucketKeys(left, right),
			)
		})
	}

	return AggregationResult{
		Buckets:   buckets,
		NotExists: q.NotExists,
	}
}

func compareAggregationBucketKeys(left, right AggregationBucket) int {
	if len(left.Keys) != 0 || len(right.Keys) != 0 {
		return slices.Compare(left.Keys, right.Keys)
	}
	return cmp.Compare(left.Name, right.Name)
}

func sortBuckets(args AggregateArgs, buckets []AggregationBucket) {
	sortByValueDescNameAsc := func(left, right AggregationBucket) int {
		return cmp.Or(
			cmp.Compare(left.MID, right.MID),
			cmp.Compare(right.Value, left.Value),
			compareAggregationBucketKeys(left, right),
		)
	}

	sortByNameAscValueDesc := func(left, right AggregationBucket) int {
		return cmp.Or(
			cmp.Compare(left.MID, right.MID),
			compareAggregationBucketKeys(left, right),
			cmp.Compare(right.Value, left.Value),
		)
	}

	sortByValueNameAsc := func(left, right AggregationBucket) int {
		return cmp.Or(
			cmp.Compare(left.MID, right.MID),
			cmp.Compare(left.Value, right.Value),
			compareAggregationBucketKeys(left, right),
		)
	}

	sortByLimitValue := func(left, right AggregationBucket) int {
		return cmp.Or(
			cmp.Compare(left.MID, right.MID),
			cmpLimitValues(left.Value, right.Value, args.Limit.Order),
			compareAggregationBucketKeys(left, right),
		)
	}

	if args.Limit.Limit > 0 {
		slices.SortFunc(buckets, sortByLimitValue)
		return
	}

	sortFunc := sortByValueDescNameAsc

	switch args.Func {
	case AggFuncMin:
		// Sort the MIN aggregation result in ascending order.
		sortFunc = sortByValueNameAsc
	case AggFuncQuantile:
		// Sort the QUANTILE aggregation result by name ASC, then by value DESC.
		sortFunc = sortByNameAscValueDesc
	}

	slices.SortFunc(buckets, sortFunc)
}

func aggBucket(bin AggBin, row *AggRow, args AggregateArgs) AggregationBucket {
	value := aggBucketValue(row, args.Func, args.Quantiles)
	return AggregationBucket{
		Name:      bin.Token,
		MID:       bin.MID,
		Value:     value.Value,
		Quantiles: value.Quantiles,
		NotExists: value.NotExists,
	}
}

func aggBucketValue(row *AggRow, fn AggFunc, quantiles []float64) AggregationBucketValue {
	var (
		value     float64
		quantileV []float64
	)

	if fn == AggFuncQuantile {
		if len(quantiles) == 0 {
			panic(fmt.Errorf("BUG: empty quantiles"))
		}
		quantileV = make([]float64, 0, len(quantiles))
		for _, q := range quantiles {
			quantileV = append(quantileV, quantileValues(row.Quantiles, row.Min, row.Max, q))
		}
		value = quantileV[0]
	} else {
		value = row.value(fn, 0)
	}

	return AggregationBucketValue{
		Value:     value,
		Quantiles: quantileV,
		NotExists: row.NotExists,
	}
}

func (q *AggregatableSamples) Merge(aggs []AggregatableSamples, args AggregateArgs) {
	q.merge(aggs, args, false)
}

func (q *AggregatableSamples) mergeTerminal(aggs []AggregatableSamples, args AggregateArgs) {
	q.merge(aggs, args, true)
}

func (q *AggregatableSamples) IsTerminal() bool {
	return q.terminal
}

func (q *AggregatableSamples) merge(aggs []AggregatableSamples, args AggregateArgs, terminal bool) {
	if q.validateTerminalMode(aggs, args, terminal) {
		return
	}
	if len(q.Values) == 0 {
		for i := range aggs {
			if len(aggs[i].Values) > 0 {
				q.Values = make([]AggValues, len(aggs[i].Values))
				for k := range aggs[i].Values {
					q.Values[k] = NewAggValues(aggs[i].Values[k].Columns, 0)
				}
				break
			}
		}
	}

	tokenCnt := len(q.Tokens)
	for i := range aggs {
		tokenCnt = max(tokenCnt, len(aggs[i].Tokens))
	}

	out := &AggregatableSamples{
		Tokens:    make([]Column[[]byte], tokenCnt),
		Values:    make([]AggValues, len(q.Values)),
		NotExists: q.NotExists,
		terminal:  terminal,
	}
	for i := range out.Tokens {
		out.Tokens[i] = NewStringColumn(0)
	}

	poolRemaps := make([][][]uint32, len(q.Values))
	for i := range out.Values {
		out.Values[i] = NewAggValues(q.Values[i].Columns, 0)
		if !out.Values[i].Columns.UniqueIDs {
			continue
		}
		out.Values[i].ValuesPool, poolRemaps[i] = mergeSortedValuesPools(q, aggs, i, terminal)
	}

	cursors := make([]mergeCursor, 0, len(aggs)+1)
	if q.Count() > 0 {
		qRemaps := make([][]uint32, len(q.Values))
		for slot := range q.Values {
			qRemaps[slot] = poolRemapsForSource(poolRemaps[slot], 0)
		}
		cursors = append(cursors, mergeCursor{aggs: q, remaps: qRemaps})
	}
	haveRows := q.Count() > 0
	for i := range aggs {
		out.NotExists += aggs[i].NotExists

		remaps := make([][]uint32, len(aggs[i].Values))
		for slot := range aggs[i].Values {
			remaps[slot] = poolRemapsForSource(poolRemaps[slot], i+1)
		}
		if aggs[i].Count() == 0 {
			continue
		}
		haveRows = true
		cursors = append(cursors, mergeCursor{aggs: &aggs[i], remaps: remaps})
	}
	if !haveRows {
		*q = *out
		return
	}
	for i := range cursors {
		cursors[i].init()
	}
	limiter := newLimitProcessor(args)
	if len(cursors) == 2 {
		twoWayMergeColumns(out, &cursors[0], &cursors[1], limiter)
	} else {
		kWayMergeColumns(out, cursors, limiter)
	}
	*q = *out
}

func (q *AggregatableSamples) validateTerminalMode(aggs []AggregatableSamples, args AggregateArgs, terminal bool) bool {
	if q.terminal {
		panic("merge terminal aggregation")
	}
	for i := range aggs {
		if aggs[i].terminal {
			panic(fmt.Errorf("merge terminal aggregation %d", i))
		}
	}
	if !terminal && args.Limit.Limit != 0 {
		panic("limit aggregation is allowed only in terminal merge")
	}
	if len(aggs) == 0 {
		if terminal {
			for i := range q.Values {
				if q.Values[i].Columns.UniqueIDs {
					q.Values[i].ValuesPool = nil
				}
			}
			q.terminal = true
		}
		return true
	}
	return false
}

type mergeCursor struct {
	aggs        *AggregatableSamples
	tokensIters []Iter[[]byte]
	midsIter    Iter[int64]
	rows        []*AggRowIter
	idx         int
	remaps      [][]uint32
}

func (c *mergeCursor) init() {
	c.idx = 0
	c.tokensIters = make([]Iter[[]byte], len(c.aggs.Tokens))
	for i := range c.aggs.Tokens {
		c.tokensIters[i] = c.aggs.Tokens[i].NewIter()
		c.tokensIters[i].Next()
	}
	if c.aggs.MIDs != nil {
		c.midsIter = c.aggs.MIDs.NewIter()
		c.midsIter.Next()
	}
	c.rows = make([]*AggRowIter, len(c.aggs.Values))
	for i := range c.aggs.Values {
		c.rows[i] = c.aggs.Values[i].NewAggBinIter()
		c.rows[i].Next()
	}
}

func (c *mergeCursor) next() bool {
	c.idx++
	if c.idx >= c.aggs.Count() {
		return false
	}
	for i := range c.tokensIters {
		c.tokensIters[i].Next()
	}
	if c.midsIter != nil {
		c.midsIter.Next()
	}
	for i := range c.rows {
		c.rows[i].Next()
	}
	return true
}

func (c *mergeCursor) mid() MID {
	if c.midsIter == nil {
		return consts.DummyMID
	}
	return MID(c.midsIter.Value())
}

func (c *mergeCursor) valid() bool {
	return c.idx < c.aggs.Count()
}

func compareMergeCursors(left, right *mergeCursor) int {
	if c := cmp.Compare(right.mid(), left.mid()); c != 0 {
		return c
	}
	if len(left.tokensIters) != len(right.tokensIters) {
		panic(fmt.Errorf("can't merge different token columns count"))
	}
	tokensCnt := len(left.tokensIters)
	for i := range tokensCnt {
		if c := bytes.Compare(left.tokensIters[i].Value(), right.tokensIters[i].Value()); c != 0 {
			return c
		}
	}
	return 0
}

func twoWayMergeColumns(dst *AggregatableSamples, left, right *mergeCursor, limiter *aggLimitProcessor) {
	var a mergeBinAccumulator
	a.limiter = limiter
	for left.valid() && right.valid() {
		switch compareMergeCursors(left, right) {
		case 0:
			a.add(dst, left)
			a.add(dst, right)
			left.next()
			right.next()
		case -1:
			a.add(dst, left)
			left.next()
		default:
			a.add(dst, right)
			right.next()
		}
	}
	for left.valid() {
		a.add(dst, left)
		left.next()
	}
	for right.valid() {
		a.add(dst, right)
		right.next()
	}
	a.flush(dst)
}

func kWayMergeColumns(dst *AggregatableSamples, cursors []mergeCursor, limiter *aggLimitProcessor) {
	h := make(qprMergeHeap, 0, len(cursors))
	for i := range cursors {
		h = append(h, &cursors[i])
	}
	heap.Init(&h)

	var a mergeBinAccumulator
	a.limiter = limiter
	for h.Len() > 0 {
		cursor := heap.Pop(&h).(*mergeCursor)
		a.add(dst, cursor)
		if cursor.next() {
			heap.Push(&h, cursor)
		}
	}
	a.flush(dst)
}

type mergeBinAccumulator struct {
	currBin mergeAggBin
	rows    []aggRowMerger
	merging bool
	limiter *aggLimitProcessor
}

func (a *mergeBinAccumulator) add(dst *AggregatableSamples, cursor *mergeCursor) {
	if !a.merging {
		a.setFrom(cursor)
		return
	}
	if a.currBin.binEquals(cursor) {
		for i := range a.rows {
			a.rows[i].merge(cursor.rows[i].Row(), cursor.remaps[i])
		}
		return
	}
	appendMergedBin(dst, &a.currBin, a.rows, a.limiter)
	a.setFrom(cursor)
}

func (a *mergeBinAccumulator) setFrom(cursor *mergeCursor) {
	if a.rows == nil {
		a.rows = make([]aggRowMerger, len(cursor.rows))
	}
	for i := range a.rows {
		a.rows[i].set(cursor.rows[i].Row(), cursor.remaps[i])
	}
	a.currBin.set(cursor)
	a.merging = true
}

func (a *mergeBinAccumulator) flush(dst *AggregatableSamples) {
	if !a.merging {
		return
	}
	appendMergedBin(dst, &a.currBin, a.rows, a.limiter)
	a.merging = false
	if a.limiter != nil {
		a.limiter.finish(dst)
	}
}

type mergeAggBin struct {
	tokens [][]byte
	mid    MID
}

func (b *mergeAggBin) set(c *mergeCursor) {
	b.tokens = slices.Grow(b.tokens, len(c.tokensIters))[:len(c.tokensIters)]
	for i := range c.tokensIters {
		// compressed iterators may reuse their unpack buffers on Next, so copying needs to be done
		row := c.tokensIters[i].Value()
		b.tokens[i] = append(b.tokens[i][:0], row...)
	}
	b.mid = c.mid()
}

func (b *mergeAggBin) binEquals(c *mergeCursor) bool {
	if b.mid != c.mid() {
		return false
	}

	for i := range len(b.tokens) {
		if !bytes.Equal(b.tokens[i], c.tokensIters[i].Value()) {
			return false
		}
	}
	return true
}

func appendMergedBin(dst *AggregatableSamples, bin *mergeAggBin, rows []aggRowMerger, limiter *aggLimitProcessor) {
	if limiter != nil {
		limiter.add(dst, bin, rows)
		return
	}
	for i := range dst.Tokens {
		dst.Tokens[i].Append(bin.tokens[i])
	}
	dst.appendMID(bin.mid)
	for i := range dst.Values {
		rows[i].appendTo(&dst.Values[i])
	}
}

// aggLimitProcessor top-k processor for aggregations. Maintains a single heap for every agg (even ts agg).
// All QPR data is sorted by MID first, hence at most heap needed. Heap is flushed (top-k winners are appended
// to the final QPR) and is reset when new MID (not seen so far) arrives.
type aggLimitProcessor struct {
	fn       AggFunc
	slot     int // field slot the top-k is ranked by
	limit    uint32
	active   bool
	mid      MID          // current MID under process
	heap     aggLimitHeap // top-k heap for current MID
	quantile float64      // only used for quantile agg
}

type aggLimitHeap struct {
	items []aggLimitHeapItem
	order AggOrder
}

type aggLimitHeapItem struct {
	bin   mergeAggBin
	rows  []aggRowMerger
	value aggLimitValue
}

// aggLimitValue keeps agg value to rank against other top-k participants in the heap. Can be either exact (value
// derived form int64 value, count/unique count agg funcs) or float (approximate).
type aggLimitValue struct {
	floatValue float64
	exactValue int64
	exact      bool
}

func newLimitProcessor(args AggregateArgs) *aggLimitProcessor {
	if args.Limit.Limit == 0 {
		return nil
	}
	target := AggregateFieldArgs{Func: args.Func, Quantiles: args.Quantiles}
	if len(args.Fields) > 0 {
		orderBy := min(int(args.Limit.OrderBy), len(args.Fields)-1)
		target = args.Fields[orderBy]
	}
	if target.Func == AggFuncQuantile && len(target.Quantiles) == 0 {
		panic(fmt.Errorf("empty quantiles for limit aggregation"))
	}
	var quantileValue float64
	if target.Func == AggFuncQuantile {
		quantileValue = target.Quantiles[0]
	}
	return &aggLimitProcessor{
		fn:    target.Func,
		slot:  target.Slot,
		limit: args.Limit.Limit,
		heap: aggLimitHeap{
			order: args.Limit.Order,
		},
		quantile: quantileValue,
	}
}

func (p *aggLimitProcessor) add(dst *AggregatableSamples, bin *mergeAggBin, rows []aggRowMerger) {
	if p.active && bin.mid != p.mid {
		p.flush(dst)
	}
	p.active = true
	p.mid = bin.mid

	value := newAggLimitValue(p.fn, &rows[p.slot], p.quantile)
	full := uint32(len(p.heap.items)) >= p.limit
	if full && !p.heap.less(p.heap.items[0], aggLimitHeapItem{bin: *bin, value: value}) {
		return
	}

	item := aggLimitHeapItem{
		bin:   copyMergeAggBin(bin),
		rows:  copyAggRowMergers(rows),
		value: value,
	}
	if !full {
		heap.Push(&p.heap, item)
		return
	}
	p.heap.items[0] = item
	heap.Fix(&p.heap, 0)
}

func (p *aggLimitProcessor) flush(dst *AggregatableSamples) {
	if !p.active {
		return
	}
	p.appendItems(dst)
	p.heap.items = p.heap.items[:0]
	p.active = false
}

func (p *aggLimitProcessor) finish(dst *AggregatableSamples) {
	p.flush(dst)
}

func (p *aggLimitProcessor) appendItems(dst *AggregatableSamples) {
	slices.SortFunc(p.heap.items, func(left, right aggLimitHeapItem) int {
		return compareMergeAggBins(left.bin, right.bin)
	})
	for i := range p.heap.items {
		item := &p.heap.items[i]
		appendMergedBin(dst, &item.bin, item.rows, nil)
	}
}

func (h *aggLimitHeap) Len() int {
	return len(h.items)
}

func (h *aggLimitHeap) Less(i, j int) bool {
	return h.less(h.items[i], h.items[j])
}

func (h *aggLimitHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
}

func (h *aggLimitHeap) Push(value any) {
	h.items = append(h.items, value.(aggLimitHeapItem))
}

func (h *aggLimitHeap) Pop() any {
	old := h.items
	last := len(old) - 1
	item := old[last]
	h.items = old[:last]
	return item
}

func (h *aggLimitHeap) less(left, right aggLimitHeapItem) bool {
	if c := cmpAggLimitValues(left.value, right.value, h.order); c != 0 {
		return c > 0
	}
	return compareMergeAggBins(left.bin, right.bin) > 0
}

func newAggLimitValue(fn AggFunc, row *aggRowMerger, quantile float64) aggLimitValue {
	value := aggLimitValue{
		floatValue: row.getValue(fn, quantile),
	}
	switch fn {
	case AggFuncCount:
		value.exactValue = row.total
		value.exact = true
	case AggFuncUniqueCount:
		if row.total != 0 {
			value.exactValue = int64(len(row.uniqueIDs.ids))
			value.exact = true
		}
	}
	return value
}

func cmpAggLimitValues(left, right aggLimitValue, order AggOrder) int {
	if left.exact && right.exact {
		if order == AggOrderDesc {
			return cmp.Compare(right.exactValue, left.exactValue)
		}
		return cmp.Compare(left.exactValue, right.exactValue)
	}
	return cmpLimitValues(left.floatValue, right.floatValue, order)
}

func cmpLimitValues(left, right float64, order AggOrder) int {
	leftNaN := math.IsNaN(left)
	rightNaN := math.IsNaN(right)
	if leftNaN || rightNaN {
		if leftNaN && rightNaN {
			return 0
		}
		if leftNaN {
			return 1
		}
		return -1
	}
	if order == AggOrderDesc {
		return cmp.Compare(right, left)
	}
	return cmp.Compare(left, right)
}

func compareMergeAggBins(left, right mergeAggBin) int {
	if c := cmp.Compare(right.mid, left.mid); c != 0 {
		return c
	}
	for i := range left.tokens {
		if c := bytes.Compare(left.tokens[i], right.tokens[i]); c != 0 {
			return c
		}
	}
	return 0
}

func copyMergeAggBin(src *mergeAggBin) mergeAggBin {
	dst := mergeAggBin{
		tokens: make([][]byte, len(src.tokens)),
		mid:    src.mid,
	}
	for i := range src.tokens {
		dst.tokens[i] = slices.Clone(src.tokens[i])
	}
	return dst
}

func copyAggRowMergers(src []aggRowMerger) []aggRowMerger {
	dst := make([]aggRowMerger, len(src))
	for i := range src {
		dst[i] = src[i].clone()
	}
	return dst
}

type qprMergeHeap []*mergeCursor

func (h qprMergeHeap) Len() int {
	return len(h)
}

func (h qprMergeHeap) Less(i, j int) bool {
	return compareMergeCursors(h[i], h[j]) < 0
}

func (h qprMergeHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
}

func (h *qprMergeHeap) Push(cursor any) {
	*h = append(*h, cursor.(*mergeCursor))
}

func (h *qprMergeHeap) Pop() any {
	old := *h
	last := len(old) - 1
	cursor := old[last]
	*h = old[:last]
	return cursor
}

func (q *AggregatableSamples) MemUsage() int {
	if q == nil {
		return 0
	}

	total := SizeOfAggregatableSamples

	for i := range q.Tokens {
		total += q.Tokens[i].MemUsage()
	}
	if q.MIDs != nil {
		total += q.MIDs.MemUsage()
	}
	for i := range q.Values {
		total += q.Values[i].memUsage()
	}
	return total
}

// SamplesContainer is a container that is used for aggregations.
// Implements reservoir sampling algorithm.
type SamplesContainer struct {
	rng fastrand.RNG

	Min float64
	Max float64
	Sum float64
	// Total is the number of inserted values.
	Total int64
	// NotExists is the number of values without a token.
	NotExists int64
	Samples   []float64
	// Values are indexes into AggValues.ValuesPool values pool
	Values map[uint32]struct{}
}

func NewSamplesContainers() *SamplesContainer {
	h := &SamplesContainer{
		Min: math.MaxInt64,
		Max: math.MinInt64,
	}
	// Fixed seed to have same result on the same input
	h.rng.Seed(73)
	return h
}

// Quantile calculates the quantile value of the histogram.
// The argument should be in [0, 1] range.
//
// The implementation is taken and adapted from github.com/valyala/histogram.
func (h *SamplesContainer) Quantile(quantile float64) float64 {
	return quantileValues(h.Samples, h.Min, h.Max, quantile)
}

func (h *SamplesContainer) InsertNTimes(num float64, cnt int64) {
	if h.Total == 0 {
		h.Min = num
		h.Max = num
	} else {
		h.Min = min(h.Min, num)
		h.Max = max(h.Max, num)
	}
	h.Sum += num * float64(cnt)
	h.Total += cnt
}

func (h *SamplesContainer) InsertSampleNTimes(sample float64, cnt int64) {
	for i := int64(0); i < cnt; i++ {
		h.InsertSample(sample)
	}
}

const maxHistogramSamples = 8096

func (h *SamplesContainer) InsertSample(num float64) {
	if len(h.Samples) < maxHistogramSamples {
		h.Samples = append(h.Samples, num)
	} else {
		h.Samples[h.rng.Uint32()%maxHistogramSamples] = num
	}
}

func (h *SamplesContainer) InsertValueIndex(poolIdx uint32, cnt int64) {
	if h.Values == nil {
		h.Values = make(map[uint32]struct{})
	}
	h.Values[poolIdx] = struct{}{}
	h.Total += cnt
}

func (h *SamplesContainer) AddValueIndex(poolIdx uint32) {
	if h.Values == nil {
		h.Values = make(map[uint32]struct{})
	}
	h.Values[poolIdx] = struct{}{}
}

// ToCompressed compresses nested columns so that proxy can merge several QPRs with minimum memory footprint
func (q *QPR) ToCompressed() {
	for i := range q.Aggs {
		if q.Aggs[i].terminal {
			panic(fmt.Errorf("compress terminal aggregation %d", i))
		}
	}
	for i := range q.Aggs {
		for j := range q.Aggs[i].Tokens {
			codecs := []Codec[[]byte]{zstdCodec[[]byte]{}}
			// If agg is not timeseries, then sort order is same as (tokens[0] asc, tokens[1] asc).
			// The first token column is asc ordered, front coding improves the final compressed result for sorted string column.
			if j == 0 && q.Aggs[i].MIDs == nil {
				codecs = []Codec[[]byte]{frontCoding{}, zstdCodec[[]byte]{}}
			}
			q.Aggs[i].Tokens[j] = compressSegmented(q.Aggs[i].Tokens[j], codecs...)
		}
		if q.Aggs[i].MIDs != nil {
			q.Aggs[i].MIDs = compressSegmented(q.Aggs[i].MIDs, deltaBitpack{})
		}

		for k := range q.Aggs[i].Values {
			values := &q.Aggs[i].Values[k]
			values.Totals = compressSegmented(values.Totals, deltaBitpack{})
			values.NotExists = compressSegmented(values.NotExists, deltaBitpack{})
			values.Sums = compressSegmented(values.Sums, zstdCodec[float64]{})
			values.Mins = compressSegmented(values.Mins, zstdCodec[float64]{})
			values.Maxs = compressSegmented(values.Maxs, zstdCodec[float64]{})
			values.Quantiles = compressSegmented(values.Quantiles, zstdCodec[[]float64]{})
			values.UniqueIDs = compressSegmented(values.UniqueIDs, zstdCodec[[]uint32]{})
			if values.Columns.UniqueIDs {
				values.ValuesPool = compressValuesPool(values.ValuesPool)
			}
		}
	}
}

// MergeQPRs merges several qprs into dst. The provided qprs are not modified.
func MergeQPRs(dst *QPR, qprs []*QPR, limit int, histInterval MID, order DocsOrder) {
	mergeQPRs(dst, qprs, limit, histInterval, order, nil, false)
}

// MergeQPRsTerminal is the last and final merge of QPRs. Since it's the last merge, that's the only place where we
// can apply limit (top-k). We can also drop some memory from input QPRs data structures while doing merge. Provided qprs must never
// be merged again, this is controlled by the flag AggregatableSamples.terminal.
func MergeQPRsTerminal(dst *QPR, qprs []*QPR, limit int, histInterval MID, order DocsOrder, aggArgs []AggregateArgs) {
	mergeQPRs(dst, qprs, limit, histInterval, order, aggArgs, true)
}

func mergeQPRs(dst *QPR, qprs []*QPR, limit int, histInterval MID, order DocsOrder, aggArgs []AggregateArgs, terminal bool) {
	if len(qprs) == 0 {
		return
	}

	idsCount := 0
	for _, qpr := range qprs {
		idsCount += len(qpr.IDs)
	}

	dst.IDs = slices.Grow(dst.IDs, idsCount)

	for _, qpr := range qprs {
		dst.Total += qpr.Total
		if qpr.Histogram != nil && dst.Histogram == nil {
			dst.Histogram = make(map[MID]uint64)
		}
		for time, count := range qpr.Histogram {
			dst.Histogram[time] += count
		}

		dst.IDs = append(dst.IDs, qpr.IDs...)
		dst.Errors = append(dst.Errors, qpr.Errors...)
	}

	if len(dst.Aggs) == 0 {
		for _, qpr := range qprs {
			if len(qpr.Aggs) != 0 {
				dst.Aggs = make([]AggregatableSamples, len(qpr.Aggs))
				break
			}
		}
	}
	for i := range dst.Aggs {
		inputs := make([]AggregatableSamples, 0, len(qprs))
		for _, qpr := range qprs {
			if i >= len(qpr.Aggs) {
				continue
			}
			inputs = append(inputs, qpr.Aggs[i])
		}

		aggArg := AggregateArgs{}
		if i < len(aggArgs) {
			aggArg = aggArgs[i]
		}
		if terminal {
			dst.Aggs[i].mergeTerminal(inputs, aggArg)
		} else {
			dst.Aggs[i].Merge(inputs, aggArg)
		}
	}

	if order.IsReverse() {
		sort.Sort(dst.IDs)
	} else {
		// it is not a bug: regular order is descending
		sort.Sort(sort.Reverse(dst.IDs))
	}

	ids, repetitionsCount := removeRepetitionsAdvanced(dst.IDs, dst.Histogram, histInterval)
	if repetitionsCount > 0 {
		metric.RepetitionsDocsTotal.Add(float64(repetitionsCount))
	}

	// count only for queries with total
	if dst.Total > 0 {
		dst.Total -= repetitionsCount
	}

	l := min(len(ids), limit)
	dst.IDs = ids[:l]
}

// remove repetition from histogram
func removeHistogramRepetition(repetition IDSource, histogram map[MID]uint64, histInterval MID) {
	bucket := repetition.ID.MID
	bucket -= bucket % histInterval
	histogram[bucket]--
}

// removes repetitions from both ids and histogram
func removeRepetitionsAdvanced(ids IDSources, histogram map[MID]uint64, histInterval MID) (IDSources, uint64) {
	if len(ids) == 0 {
		return ids, 0
	}

	removeCount := 0

	lastID := ids[0]
	for i := 1; i < len(ids); i++ {
		if lastID.ID != ids[i].ID {
			lastID = ids[i]
			ids[i-removeCount] = ids[i]
		} else {
			removeCount++

			if histInterval > 0 {
				removeHistogramRepetition(lastID, histogram, histInterval)
			}
		}
	}

	return ids[:len(ids)-removeCount], uint64(removeCount)
}
