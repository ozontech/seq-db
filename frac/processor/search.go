package processor

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/ozontech/seq-db/config"
	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac/sealed/lids"
	"github.com/ozontech/seq-db/metric/stopwatch"
	"github.com/ozontech/seq-db/node"
	"github.com/ozontech/seq-db/parser"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/util"
)

// IDsIndex provide access to seq.ID by seq.LID
// where seq.LID (Local ID) is a position of seq.ID in sorted sequence.
// seq.ID sorted in descending order, so for seq.LID1 > seq.LID2
// we have seq.ID1 < seq.ID2
type idsIndex interface {
	// LessOrEqual checks if seq.ID in LID position less or equal searched seq.ID, i.e. seqID(lid) <= id
	LessOrEqual(lid seq.LID, id seq.ID) bool
	GetMID(seq.LID) seq.MID
	GetMIDs(lids []node.LID, out []seq.MID) []seq.MID
	GetRID(seq.LID) seq.RID
	GetRIDs(lids []node.LID, out []seq.RID) []seq.RID
	Len() int
}

type tokenIndex interface {
	GetValByTID(tid uint32, field string) []byte
	GetTIDsByField(field string) ([]uint32, error)
	GetTIDsByTokenExpr(token parser.Token) ([]uint32, error)
	GetFreqsByTIDs(tids []uint32, field string) []uint32
	GetLIDsFromTIDs(tids []uint32, stats lids.Counter, minLID, maxLID uint32, order seq.DocsOrder) []node.Node
	GetBatchedLIDsFromTIDs(tids []uint32, stats lids.Counter, minLID, maxLID uint32, order seq.DocsOrder) []node.BatchedNode
}

type sealedTokenIndex interface {
	tokenIndex
	FieldIterator(tids []uint32, stats lids.Counter) FieldLIDs
}

// FieldLIDs iterates LID lists of one field in TID (source) order.
// NextBatch returns:
//   - lids: concatenated LID values
//   - offsets: list boundaries in lids (same layout as lids.Block)
//   - isFirstLID: true when the first list in the batch begins in this block
//     (false when it continues a list split across the previous block)
//
// Exhausted when len(lids) == 0.
type FieldLIDs interface {
	NextBatch(lids, offsets []uint32) (outLids, outOffsets []uint32, isFirstLID bool)
}

type searchIndex interface {
	tokenIndex
	idsIndex
	GetSkipLIDs(minLID, maxLID uint32, reverse bool) (node.Node, bool, func() error, error)
}

type searchBuffers struct {
	mids          []seq.MID
	rids          []seq.RID
	lids          []node.LID
	uniqueDocLIDs []node.LID
	tmp           []uint32
}

var searchBuffersPool = sync.Pool{
	New: func() any {
		return &searchBuffers{
			// Currently, we drain up to 4k lids from eval tree, but with proper batching enabled
			// we can get as much as whole LID block can have (currently, 64k lids)
			lids:          make([]node.LID, 0, consts.DefaultLIDBlockCap),
			uniqueDocLIDs: make([]node.LID, 0, consts.DefaultLIDBlockCap),
			tmp:           make([]uint32, 0, consts.DefaultLIDBlockCap),
			mids:          make([]seq.MID, 0, consts.DefaultLIDBlockCap),
			rids:          make([]seq.RID, 0, consts.DefaultLIDBlockCap),
		}
	},
}

func IndexSearch(
	ctx context.Context,
	fracVer config.BinaryDataVersion,
	hasNested bool,
	params SearchParams,
	index searchIndex,
	aggLimits AggLimits,
	queryOpt QueryOptimizationConfig,
	sw *stopwatch.Stopwatch,
) (qpr *seq.QPR, err error) {
	stats := &searchStats{}
	cache := make(tidsCache)

	m := sw.Start("ast_resolve")
	ast, empty, err := astResolve(params.AST, index, cache, queryOpt.ReorderAndNodes, sw)
	m.Stop()
	if err != nil {
		return nil, err
	}

	if empty {
		stats.UpdateMetrics()
		return emptyQPR(params), nil
	}

	params.AST = ast
	m = sw.Start("get_lids_borders")
	minLID, maxLID := getLIDsBorders(params, index)
	m.Stop()

	m = sw.Start("get_skip_lids")
	skipLIDs, hasSkipLIDs, release, err := index.GetSkipLIDs(minLID, maxLID, params.Order.IsReverse())
	defer func() {
		err = errors.Join(err, release())
	}()
	m.Stop()
	if err != nil {
		return nil, err
	}

	m = sw.Start("build_batch_eval_tree")
	// TODO(cheb0) skipmasks block batched execution
	var evalTree node.BatchedNode
	if !hasSkipLIDs {
		evalTree, err = tryBuildBatchEvalTree(
			params.AST, fracVer, index, cache, queryOpt, minLID, maxLID, stats, params.Order, sw,
		)
	} else {
		err = errBatchingUnsupported
	}
	m.Stop()
	if err != nil && !errors.Is(err, errBatchingUnsupported) {
		return nil, err
	}

	if errors.Is(err, errBatchingUnsupported) {
		m = sw.Start("eval_leaf")
		var nodeTree node.Node
		nodeTree, err = buildEvalTree(params.AST, minLID, maxLID, stats, params.Order.IsReverse(),
			func(token parser.Token) (node.Node, error) {
				return evalLeaf(index, token, cache, sw, stats, minLID, maxLID, params.Order)
			},
		)
		if err != nil {
			return nil, err
		}
		m.Stop()

		if hasSkipLIDs {
			m = sw.Start("eval_skip_lids")
			nodeTree = evalSkipLIDs(nodeTree, skipLIDs, stats)
			m.Stop()
		}

		evalTree = node.NewBatcherNode(nodeTree, params.Order.IsDesc())
	} else {
		batchExecutionFracsTotal.Inc()
	}

	defer func(start time.Time) { stats.TreeDuration += time.Since(start) }(time.Now())

	if util.IsCancelled(ctx) {
		return nil, ctx.Err()
	}

	var aggSupplier func(QueryStats) ([]Aggregator, error)

	if params.HasAgg() {
		aggSupplier = func(queryStats QueryStats) ([]Aggregator, error) {
			mAgg := sw.Start("eval_agg")
			defer mAgg.Stop()

			aggs := make([]Aggregator, len(params.AggQ))
			for i, query := range params.AggQ {
				aggs[i], err = evalAgg(
					index, query, sw, stats, minLID, maxLID, aggLimits,
					provideExtractTimeFunc(sw, index, query.Interval), params.Order,
					queryStats, queryOpt,
				)
				if err != nil {
					return nil, err
				}
			}

			return aggs, nil
		}
	}

	m = sw.Start("iterate_eval_tree")
	total, ids, histMap, aggs, err := iterateEvalTree(ctx, params, hasNested, index, evalTree, aggSupplier, minLID, maxLID, sw)
	m.Stop()

	if len(aggs) > 0 {
		defer func() {
			for _, agg := range aggs {
				agg.Release()
			}
		}()
	}

	if err != nil {
		return nil, err
	}

	stats.HitsTotal += total

	var aggsResult []seq.AggregatableSamples
	if len(aggs) > 0 {
		aggsResult = make([]seq.AggregatableSamples, len(aggs))
		m = sw.Start("agg_node_make_map")
		for i := range aggs {
			aggsResult[i], err = aggs[i].Aggregate()
			if err != nil {
				m.Stop()
				return nil, err
			}
			if len(aggsResult[i].SamplesByBin) > aggLimits.MaxGroupTokens && aggLimits.MaxGroupTokens > 0 {
				return nil, consts.ErrTooManyGroupTokens
			}
		}
		m.Stop()
	}

	if !params.WithTotal {
		total = 0
	}

	qpr = &seq.QPR{
		IDs:       ids,
		Aggs:      aggsResult,
		Total:     uint64(total),
		Histogram: histMap.ToMap(),
	}

	stats.UpdateMetrics()

	return qpr, nil
}

// emptyQPR is the result IndexSearch produces when the eval tree yields no LIDs.
func emptyQPR(params SearchParams) *seq.QPR {
	qpr := &seq.QPR{}
	if params.HasHist() {
		qpr.Histogram = map[seq.MID]uint64{}
	}
	return qpr
}

func iterateEvalTree(
	ctx context.Context,
	params SearchParams,
	hasNested bool,
	idsIndex idsIndex,
	evalTree node.BatchedNode,
	aggSupplier func(QueryStats) ([]Aggregator, error),
	minLID, maxLID uint32,
	sw *stopwatch.Stopwatch,
) (int, seq.IDSources, HistMap, []Aggregator, error) {
	buffers := searchBuffersPool.Get().(*searchBuffers)
	defer searchBuffersPool.Put(buffers)

	lidsBuf := buffers.lids[:cap(buffers.lids)]
	tmpBuf := buffers.tmp[:cap(buffers.tmp)]

	lidsPart := newLIDsPart(idsIndex, buffers, sw)
	totalCounter := totalCounter{hasNested: hasNested}
	histCollector := newHistCollector(params, hasNested, sw)
	aggsCollector := newAggsCollector(params.AggQ, hasNested, aggSupplier, minLID, maxLID, sw)

	samplerFn := sampler(params.Downsample)

	timerEval := sw.Timer("eval_tree_next")

	needScanAllRange := params.IsScanAllRequest()

	var idsCollector idsCollector
	for params.Limit > len(idsCollector.ids) || needScanAllRange {
		if util.IsCancelled(ctx) {
			return totalCounter.total, idsCollector.ids, histCollector.hist, aggsCollector.aggs, ctx.Err()
		}

		timerEval.Start()
		batch := evalTree.NextBatch()
		timerEval.Stop()

		if batch.IsEmpty() {
			break
		}

		iter := batch.ManyIter(params.Order.IsDesc())

		// Process batch part by part (batches can be quite large currently)
		for params.Limit > len(idsCollector.ids) || needScanAllRange {
			if util.IsCancelled(ctx) {
				return totalCounter.total, idsCollector.ids, histCollector.hist, aggsCollector.aggs, ctx.Err()
			}

			// While IDs are needed, take only as many LIDs as needed to avoid unneeded work, then take as many as fit.
			size := cap(lidsBuf)
			if params.Limit > len(idsCollector.ids) {
				diff := params.Limit - len(idsCollector.ids)
				size = min(diff, size)
			}

			timerEval.Start()
			n := iter.CopyLIDs(lidsBuf[:size], tmpBuf[:size])
			timerEval.Stop()

			// no more LIDs left in the current batch
			if n == 0 {
				break
			}

			lidsPart.reset(lidsBuf[:n])
			totalCounter.add(lidsPart)

			// TODO(eqimd): with nested docs, sampling by LID before dedup biases hist and aggs towards docs with long nested arrays
			lidsPart.sample(samplerFn)
			if len(lidsPart.lids) == 0 {
				continue
			}

			if params.Limit > len(idsCollector.ids) {
				idsCollector.add(lidsPart, params.Limit)
			}

			if params.HasHist() {
				histCollector.add(lidsPart)
			}

			if params.HasAgg() {
				if err := aggsCollector.add(lidsPart); err != nil {
					return totalCounter.total, idsCollector.ids, histCollector.hist, aggsCollector.aggs, err
				}
			}
		}
	}

	return totalCounter.total, idsCollector.ids, histCollector.hist, aggsCollector.aggs, nil
}

type lidsPart struct {
	idsIndex idsIndex

	lids []node.LID
	mids []seq.MID
	rids []seq.RID

	uniqueDocLIDs []node.LID

	hasMIDs, hasRIDs, hasUniqueDocs bool
	lastUniqueDocID                 seq.ID

	timerMID, timerRID *stopwatch.Timer
}

func newLIDsPart(idsIndex idsIndex, buffers *searchBuffers, sw *stopwatch.Stopwatch) *lidsPart {
	return &lidsPart{
		idsIndex:      idsIndex,
		mids:          buffers.mids,
		rids:          buffers.rids,
		uniqueDocLIDs: buffers.uniqueDocLIDs,
		timerMID:      sw.Timer("get_mid"),
		timerRID:      sw.Timer("get_rid"),
	}
}

func (p *lidsPart) reset(lidsSlice []node.LID) {
	p.lids = lidsSlice
	p.hasMIDs = false
	p.hasRIDs = false
	p.hasUniqueDocs = false
}

func (p *lidsPart) sample(s func([]node.LID) []node.LID) {
	n := len(p.lids)
	if p.lids = s(p.lids); len(p.lids) != n {
		p.reset(p.lids)
	}
}

func (p *lidsPart) MIDs() []seq.MID {
	if !p.hasMIDs {
		p.timerMID.Start()
		p.mids = p.idsIndex.GetMIDs(p.lids, p.mids[:0])
		p.timerMID.Stop()
		p.hasMIDs = true
	}

	return p.mids
}

func (p *lidsPart) RIDs() []seq.RID {
	if !p.hasRIDs {
		p.timerRID.Start()
		p.rids = p.idsIndex.GetRIDs(p.lids, p.rids[:0])
		p.timerRID.Stop()
		p.hasRIDs = true
	}

	return p.rids
}

func (p *lidsPart) UniqueDocLIDs() []node.LID {
	p.dedup()
	return p.uniqueDocLIDs
}

func (p *lidsPart) UniqueDocMIDs() []seq.MID {
	p.dedup()
	return p.mids
}

func (p *lidsPart) dedup() {
	if p.hasUniqueDocs {
		return
	}

	mids, rids := p.MIDs(), p.RIDs()

	p.uniqueDocLIDs = p.uniqueDocLIDs[:0]

	n := 0
	for i, lid := range p.lids {
		id := seq.ID{MID: mids[i], RID: rids[i]}
		if id != p.lastUniqueDocID {
			p.uniqueDocLIDs = append(p.uniqueDocLIDs, lid)
			mids[n], rids[n] = mids[i], rids[i]
			n++
		}
		p.lastUniqueDocID = id
	}

	p.mids, p.rids = mids[:n], rids[:n]

	p.hasUniqueDocs = true
}

type idsCollector struct {
	ids  seq.IDSources
	last seq.ID
}

func (c *idsCollector) add(p *lidsPart, limit int) {
	mids, rids := p.MIDs(), p.RIDs()
	for i := 0; i < len(mids) && len(c.ids) < limit; i++ {
		id := seq.ID{MID: mids[i], RID: rids[i]}
		if len(c.ids) == 0 || id != c.last { // lids increase monotonically, it's enough to compare current id with the last one
			c.ids = append(c.ids, seq.IDSource{ID: id})
		}
		c.last = id
	}
}

type totalCounter struct {
	hasNested bool
	total     int
	last      seq.ID
}

func (c *totalCounter) add(p *lidsPart) {
	if !c.hasNested {
		c.total += len(p.lids)
		return
	}
	mids, rids := p.MIDs(), p.RIDs()
	for i, mid := range mids {
		id := seq.ID{MID: mid, RID: rids[i]}
		if id != c.last {
			c.total++
		}
		c.last = id
	}
}

type histCollector struct {
	hist      HistMap
	hasNested bool
	timer     *stopwatch.Timer
}

func newHistCollector(params SearchParams, hasNested bool, sw *stopwatch.Stopwatch) histCollector {
	c := histCollector{
		hasNested: hasNested,
		timer:     sw.Timer("update_hist"),
	}

	if params.HasHist() {
		c.hist = NewHistMap(params.From, params.To, params.HistInterval)
	}
	return c
}

func (c *histCollector) add(p *lidsPart) {
	mids := p.MIDs()

	c.timer.Start()
	if c.hasNested {
		mids = p.UniqueDocMIDs()
	}
	c.hist.Update(mids)
	c.timer.Stop()
}

type aggsCollector struct {
	aggQ           []AggQuery
	dedup          bool
	supplier       func(QueryStats) ([]Aggregator, error)
	minLID, maxLID uint32
	timer          *stopwatch.Timer

	aggs []Aggregator
}

func newAggsCollector(
	aggQ []AggQuery,
	hasNested bool,
	supplier func(QueryStats) ([]Aggregator, error),
	minLID, maxLID uint32,
	sw *stopwatch.Stopwatch,
) aggsCollector {
	return aggsCollector{
		aggQ:     aggQ,
		dedup:    hasNested && slices.ContainsFunc(aggQ, func(q AggQuery) bool { return q.DedupNested }),
		supplier: supplier,
		minLID:   minLID,
		maxLID:   maxLID,
		timer:    sw.Timer("agg_node_count"),
	}
}

func (c *aggsCollector) add(p *lidsPart) error {
	uniqueDocLIDs := p.lids
	if c.dedup {
		uniqueDocLIDs = p.UniqueDocLIDs()
	}

	if c.aggs == nil {
		var err error
		if c.aggs, err = c.supplier(NewQueryStats(uniqueDocLIDs, c.minLID, c.maxLID)); err != nil { // sw timer is activated inside aggSupplier
			return err
		}
	}

	c.timer.Start()
	defer c.timer.Stop()

	for i := range c.aggs {
		lidsSlice := p.lids
		if c.aggQ[i].DedupNested {
			lidsSlice = uniqueDocLIDs
		}
		if err := c.aggs[i].Next(lidsSlice); err != nil {
			return err
		}
	}
	return nil
}

func sampler(n uint32) func(in []node.LID) []node.LID {
	if n <= 1 { // 0 or 1 -> no sample
		return func(in []node.LID) []node.LID {
			return in
		}
	}

	cnt := rand.Uint32N(n)
	return func(in []node.LID) []node.LID {
		i := 0
		for _, lid := range in {
			if cnt%n == 0 {
				in[i] = lid
				i++
			}
			cnt++
		}
		return in[:i]
	}
}

// getLIDsBorders return min and max LID borders (including) for search
func getLIDsBorders(params SearchParams, idsIndex idsIndex) (uint32, uint32) {
	if idsIndex.Len() == 0 {
		return 0, 0
	}
	minMID := params.From
	maxMID := params.To

	minID := seq.ID{MID: minMID, RID: 0}
	maxID := seq.ID{MID: maxMID, RID: math.MaxUint64}

	minIDFromOffset := false
	if uint64(params.OffsetId.MID) != 0 {
		if params.Order == seq.DocsOrderDesc && seq.Less(params.OffsetId, maxID) {
			// decrement RID by 1 to exclude already seen document while paging
			maxID = params.OffsetId.Dec()
		}
		if params.Order == seq.DocsOrderAsc && seq.Less(minID, params.OffsetId) {
			minID = params.OffsetId.Inc()
			minIDFromOffset = true
		}
	}

	from := 1 // first ID is not accessible (lid == 0 is invalid value)
	to := idsIndex.Len() - 1

	// decrementing minMID to make LessOrEqual work like Less
	// do not decrement minID if min ID comes from offset-id since we have to exclude the doc ID equal to offset-id
	if !minIDFromOffset && minMID > 0 {
		minID.MID--
		minID.RID = math.MaxUint64
	}

	// minLID corresponds to maxMID and maxLID corresponds to minMID due to reverse order of MIDs
	minLID := util.BinSearchInRange(from, to, func(lid int) bool { return idsIndex.LessOrEqual(seq.LID(lid), maxID) })
	maxLID := util.BinSearchInRange(minLID, to, func(lid int) bool { return idsIndex.LessOrEqual(seq.LID(lid), minID) }) - 1

	return uint32(minLID), uint32(maxLID)
}

func MergeQPRs(qprs []*seq.QPR, params SearchParams) *seq.QPR {
	if len(qprs) == 0 {
		return &seq.QPR{
			Histogram: make(map[seq.MID]uint64),
			Aggs:      make([]seq.AggregatableSamples, len(params.AggQ)),
		}
	}
	qpr := qprs[0]
	if len(qprs) > 1 {
		seq.MergeQPRs(qpr, qprs[1:], params.Limit, seq.MillisToMID(params.HistInterval), params.Order)
	}
	return qpr
}
