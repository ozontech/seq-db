package active2

import (
	"bytes"
	"context"
	"fmt"

	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/processor"
	"github.com/ozontech/seq-db/frac/sealed/lids"
	"github.com/ozontech/seq-db/metric"
	"github.com/ozontech/seq-db/metric/stopwatch"
	"github.com/ozontech/seq-db/node"
	"github.com/ozontech/seq-db/parser"
	"github.com/ozontech/seq-db/pattern"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
)

func (f *Active) Fetch(ctx context.Context, ids []seq.ID, noSkipMasks bool) ([][]byte, error) {
	ss, release := f.indexes.Snapshot()
	defer release()

	if ss.info.DocsTotal == 0 { // it is empty active fraction state
		return nil, nil
	}

	sw := stopwatch.New()
	defer sw.Export(
		frac.FetcherStagesSeconds,
		stopwatch.SetLabel("fraction_type", "active2"),
	)

	docsReader := storage.NewDocsReader(f.readLimiter, f.docsFile, f.docsCache, ss.blocksOffsets)
	res := make([][]byte, len(ids))
	for _, index := range ss.indexes {
		fi := fetchIndex{
			index:      index,
			docsReader: docsReader,
		}
		if err := processor.IndexFetch(ids, noSkipMasks, sw, &fi, res); err != nil {
			return nil, err
		}
	}

	return res, nil
}

func (f *Active) Search(ctx context.Context, params processor.SearchParams) (*seq.QPR, error) {
	ss, release := f.indexes.Snapshot()
	defer release()

	if ss.info.DocsTotal == 0 { // it is empty active fraction state
		metric.CountersTotal.WithLabelValues("empty_data_provider").Inc()
		return &seq.QPR{Aggs: make([]seq.AggregatableSamples, len(params.AggQ))}, nil
	}

	// The index of the active fraction changes in parts and at a single moment in time may not be consistent.
	// So we can add new IDs to the index but update the range [from; to] with a delay.
	// Because of this, at the Search stage, we can get IDs that are outside the fraction range [from; to].
	//
	// Because of this, at the next Fetch stage, we may not find documents with such IDs, because we will ignore
	// the fraction whose range [from; to] does not contain this ID.
	//
	// To prevent this from happening, so that the Search stage and the Fetch stage work consistently,
	// we must limit the query range in accordance with the current fraction range [from; to].
	params.From = max(params.From, ss.info.From)
	params.To = min(params.To, ss.info.To)

	aggLimits := processor.AggLimits(f.Config.Search.AggLimits)
	queryOpt := processor.QueryOptimizationConfig{
		BatchExecution: processor.BatchExecutionConfig(f.Config.Search.QueryOptimization.BatchExecution),
		MaterializedColumnAgg: processor.MaterializedColumnAggConfig{
			Enabled: f.Config.Search.QueryOptimization.MaterializedColumnAgg.Enabled,
		},
		ReorderAndNodes: f.Config.Search.QueryOptimization.ReorderAndNodes,
	}

	sw := stopwatch.New()
	defer sw.Export(
		frac.SearchMetric(params),
		stopwatch.SetLabel("fraction_type", "active2"),
	)

	t := sw.Start("total")

	qprs := make([]*seq.QPR, 0, len(ss.indexes))
	for _, index := range ss.indexes {
		si := searchIndex{ctx: ctx, index: index}
		qpr, err := processor.IndexSearch(ctx, ss.info.BinaryDataVer, ss.info.HasNested, params, &si, aggLimits, queryOpt, sw)
		if err != nil {
			return nil, err
		}
		qprs = append(qprs, qpr)
	}

	res := processor.MergeQPRs(qprs, params)
	res.IDs.ApplyHint(ss.info.Name())
	t.Stop()

	return res, nil
}

type fetchIndex struct {
	index      *memIndex
	docsReader storage.DocsReader
}

func (fi *fetchIndex) GetDocPos(ids []seq.ID, _ bool) ([]seq.DocPos, error) {
	// skip masks are not supported by the new active fraction
	docsPos := make([]seq.DocPos, len(ids))
	for i := range docsPos {
		docsPos[i] = seq.DocPosNotFound
	}
	for i, id := range ids {
		if lid, ok := fi.index.GetLIDByID(id); ok {
			docsPos[i] = fi.index.positions[lid-1]
		}
	}
	return docsPos, nil
}

func (fi *fetchIndex) ReadDocs(blockIndex uint32, docOffsets []uint64) ([][]byte, error) {
	return fi.docsReader.ReadDocs(blockIndex, docOffsets)
}

type searchIndex struct {
	ctx   context.Context
	index *memIndex
}

func (si *searchIndex) GetSkipLIDs(minLID, maxLID uint32, reverse bool) (node.Node, bool, func() error, error) {
	return nil, false, func() error { return nil }, nil // skip masks are not supported
}

func (si *searchIndex) GetMID(lid seq.LID) seq.MID {
	return si.index.ids[lid-1].MID
}

func (si *searchIndex) GetMIDs(lidBatch []node.LID, out []seq.MID) []seq.MID {
	for _, lid := range lidBatch {
		out = append(out, si.GetMID(lid.ToSeqLID()))
	}
	return out
}

func (si *searchIndex) GetRID(lid seq.LID) seq.RID {
	return si.index.ids[lid-1].RID
}

func (si *searchIndex) GetRIDs(lidBatch []node.LID, out []seq.RID) []seq.RID {
	for _, lid := range lidBatch {
		out = append(out, si.GetRID(lid.ToSeqLID()))
	}
	return out
}

func (si *searchIndex) Len() int {
	// plus one for the virtual zero LID, like the old fraction's idsIndex
	return int(si.index.docsCount) + 1
}

func (si *searchIndex) LessOrEqual(lid seq.LID, id seq.ID) bool {
	checked := si.index.ids[lid-1]
	if checked.MID == id.MID {
		return checked.RID <= id.RID
	}
	return checked.MID < id.MID
}

func (si *searchIndex) GetValByTID(tid uint32, _ string) []byte {
	return si.index.tokens[tid]
}

// allTID is the reserved _all_ token: it matches every document, its LID
// list is never materialized in the index.
const allTID = 0

func (si *searchIndex) GetTIDsByField(field string) ([]uint32, error) {
	if field == seq.TokenAll {
		return []uint32{allTID}, nil
	}
	r, ok := si.index.fieldsTokens[field]
	if !ok {
		return nil, nil
	}
	tids := make([]uint32, 0, r.count)
	for tid := r.start; tid < r.start+r.count; tid++ {
		tids = append(tids, tid)
	}
	return tids, nil
}

func (si *searchIndex) GetTIDsByTokenExpr(t parser.Token) ([]uint32, error) {
	if parser.IsMatchAll(t) {
		return []uint32{allTID}, nil
	}
	field := parser.GetField(t)
	tp := si.index.getTokenProvider(field)
	tids, err := pattern.Search(si.ctx, t, tp)
	if err != nil {
		return nil, fmt.Errorf("search error: %s field: %s, query: %s", err, field, parser.GetHint(t))
	}
	return tids, nil
}

func (si *searchIndex) GetFreqsByTIDs(tids []uint32, _ string) []uint32 {
	// the new active fraction doesn't track token frequencies
	return make([]uint32, len(tids))
}

func (si *searchIndex) GetLIDsFromTIDs(tids []uint32, _ lids.Counter, minLID, maxLID uint32, order seq.DocsOrder) []node.Node {
	nodes := make([]node.Node, 0, len(tids))
	for _, tid := range tids {
		if tid == allTID {
			nodes = append(nodes, node.NewStatic(si.allLIDs(minLID, maxLID), order.IsDesc()))
			continue
		}
		nodes = append(nodes, node.NewStatic(si.narrowLIDs(tid, minLID, maxLID), order.IsDesc()))
	}
	return nodes
}

func (si *searchIndex) GetBatchedLIDsFromTIDs(tids []uint32, _ lids.Counter, minLID, maxLID uint32, order seq.DocsOrder) []node.BatchedNode {
	nodes := make([]node.BatchedNode, 0, len(tids))
	for _, tid := range tids {
		if tid == allTID {
			nodes = append(nodes, node.NewStaticBatched(si.allLIDs(minLID, maxLID), order.IsDesc()))
			continue
		}
		nodes = append(nodes, node.NewStaticBatched(si.narrowLIDs(tid, minLID, maxLID), order.IsDesc()))
	}
	return nodes
}

// allLIDs returns every document LID within the [minLID; maxLID] range.
func (si *searchIndex) allLIDs(minLID, maxLID uint32) []uint32 {
	all := make([]uint32, 0, si.index.docsCount)
	for lid := uint32(1); lid <= si.index.docsCount; lid++ {
		if minLID <= lid && lid <= maxLID {
			all = append(all, lid)
		}
	}
	return all
}

// narrowLIDs filters the token LIDs to the [minLID; maxLID] range.
// LIDs are already stored in the sorted (by ID DESC) document order.
func (si *searchIndex) narrowLIDs(tid, minLID, maxLID uint32) []uint32 {
	src := si.index.tokenLIDs[tid]
	filtered := src[:0:0]
	for _, lid := range src {
		if minLID <= lid && lid <= maxLID {
			filtered = append(filtered, lid)
		}
	}
	return filtered
}

// tokenProvider gives the pattern package access to the tokens of one field.
// TIDs are global, tokens of the field occupy a contiguous [firstTID; lastTID] range.
type tokenProvider struct {
	tokens   [][]byte
	firstTID uint32
	lastTID  uint32
}

func (tp *tokenProvider) GetToken(tid uint32) []byte {
	return tp.tokens[tid]
}

func (tp *tokenProvider) FirstTID() uint32 {
	return tp.firstTID
}

func (tp *tokenProvider) LastTID() uint32 {
	return tp.lastTID
}

func (tp *tokenProvider) Ordered() bool {
	return true // tokens are sorted ASC within a field
}

func (tp *tokenProvider) FindContains(needle []byte) ([]uint32, error) {
	if len(needle) == 0 {
		return nil, nil
	}
	var tids []uint32
	for tid := tp.FirstTID(); tid <= tp.LastTID(); tid++ {
		if bytes.Contains(tp.GetToken(tid), needle) {
			tids = append(tids, tid)
		}
	}
	return tids, nil
}

func (tp *tokenProvider) FindSuffix(suffix []byte) ([]uint32, error) {
	if len(suffix) == 0 {
		return nil, nil
	}
	var tids []uint32
	for tid := tp.FirstTID(); tid <= tp.LastTID(); tid++ {
		token := tp.GetToken(tid)
		if bytes.HasSuffix(token, suffix) {
			tids = append(tids, tid)
		}
	}
	return tids, nil
}

func (tp *tokenProvider) FindToken(searcher pattern.Searcher) ([]uint32, error) {
	var tids []uint32
	for tid := searcher.FirstTID(); tid <= searcher.LastTID(); tid++ {
		match, err := searcher.Check(tp.GetToken(tid))
		if err != nil {
			return nil, err
		}
		if match {
			tids = append(tids, tid)
		}
	}
	return tids, nil
}
