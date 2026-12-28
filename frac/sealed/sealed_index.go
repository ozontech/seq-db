package sealed

import (
	"context"
	"fmt"
	"hash/maphash"
	"math"

	"github.com/RoaringBitmap/roaring/v2"
	"go.uber.org/zap"

	"github.com/ozontech/seq-db/cache"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/processor"
	"github.com/ozontech/seq-db/frac/sealed/lids"
	"github.com/ozontech/seq-db/frac/sealed/seqids"
	"github.com/ozontech/seq-db/frac/sealed/token"
	"github.com/ozontech/seq-db/frac/skipmask"
	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/metric/stopwatch"
	"github.com/ozontech/seq-db/node"
	"github.com/ozontech/seq-db/parser"
	"github.com/ozontech/seq-db/pattern"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
	"github.com/ozontech/seq-db/util"
)

type sealedDataProvider struct {
	ctx    context.Context
	info   *frac.Info
	config *frac.Config

	exprTIDsCache cache.Cache[ExprTIDs]

	idsTable    *seqids.Table
	idsProvider *seqids.Provider

	lidsTable  *lids.Table
	lidsLoader *lids.Loader

	tokenBlockLoader *token.BlockLoader
	tokenTableLoader *token.TableLoader

	docsReader storage.DocsReader

	// fractionTypeLabel can be either 'sealed' or 'remote'.
	// This value is used in metrics to distinguish between operations over local and remote fractions.
	fractionTypeLabel string

	skipMaskLoader *skipmask.Loader
}

func (dp *sealedDataProvider) getIDsIndex() *sealedIDsIndex {
	return &sealedIDsIndex{
		fracName: dp.info.Name(),
		provider: dp.idsProvider,
		table:    dp.idsTable,
	}
}

func (dp *sealedDataProvider) getFetchIndex() *sealedFetchIndex {
	return &sealedFetchIndex{
		idsIndex:       dp.getIDsIndex(),
		docsReader:     &dp.docsReader,
		skipMaskLoader: dp.skipMaskLoader,
	}
}

func (dp *sealedDataProvider) getTokenIndex() *sealedTokenIndex {
	return &sealedTokenIndex{
		ctx:              dp.ctx,
		exprTIDsCache:    dp.exprTIDsCache,
		lidsLoader:       dp.lidsLoader,
		lidsTable:        dp.lidsTable,
		tokenTableLoader: dp.tokenTableLoader,
		tokenBlockLoader: dp.tokenBlockLoader,
		docsTotal:        dp.info.DocsTotal,
	}
}

func (dp *sealedDataProvider) getSearchIndex() *sealedSearchIndex {
	return &sealedSearchIndex{
		sealedIDsIndex:   dp.getIDsIndex(),
		sealedTokenIndex: dp.getTokenIndex(),
		skipMaskLoader:   dp.skipMaskLoader,
	}
}

func (dp *sealedDataProvider) release() {
	dp.idsProvider.Release()
}

func (dp *sealedDataProvider) Fetch(ids []seq.ID, noSkipMasks bool) ([][]byte, error) {
	sw := stopwatch.New()

	defer sw.Export(
		frac.FetcherStagesSeconds,
		stopwatch.SetLabel("fraction_type", dp.fractionTypeLabel),
	)

	res := make([][]byte, len(ids))
	if err := processor.IndexFetch(ids, noSkipMasks, sw, dp.getFetchIndex(), res); err != nil {
		return nil, err
	}

	return res, nil
}

func (dp *sealedDataProvider) Search(params processor.SearchParams) (*seq.QPR, error) {
	aggLimits := processor.AggLimits(dp.config.Search.AggLimits)
	queryOpt := processor.QueryOptimizationConfig{
		BatchExecution: processor.BatchExecutionConfig(dp.config.Search.QueryOptimization.BatchExecution),
		MaterializedColumnAgg: processor.MaterializedColumnAggConfig{
			Enabled: dp.config.Search.QueryOptimization.MaterializedColumnAgg.Enabled,
		},
		ReorderAndNodes: dp.config.Search.QueryOptimization.ReorderAndNodes,
	}

	// Limit the parameter range to data boundaries to prevent histogram overflow
	params.From = max(params.From, dp.info.From)
	params.To = min(params.To, dp.info.To)

	sw := stopwatch.New()

	defer sw.Export(
		frac.SearchMetric(params),
		stopwatch.SetLabel("fraction_type", dp.fractionTypeLabel),
	)

	t := sw.Start("total")
	defer t.Stop()

	qpr, err := processor.IndexSearch(dp.ctx, dp.info.BinaryDataVer, dp.info.HasNested, params, dp.getSearchIndex(), aggLimits, queryOpt, sw)
	if err != nil {
		return nil, err
	}
	qpr.IDs.ApplyHint(dp.info.Name())

	return qpr, nil
}

func (dp *sealedDataProvider) FindLIDs(ids []seq.ID) ([]seq.LID, error) {
	return dp.getFetchIndex().findLIDs(ids), nil
}

type sealedIDsIndex struct {
	fracName string
	table    *seqids.Table
	provider *seqids.Provider
}

func (ii *sealedIDsIndex) GetMID(lid seq.LID) seq.MID {
	mid, err := ii.provider.MID(lid)
	if err != nil {
		logger.Panic("get mid error", zap.String("frac", ii.fracName), zap.Uint32("lid", uint32(lid)), zap.Error(err))
	}
	return mid
}

func (ii *sealedIDsIndex) GetMIDs(lidsBatch []node.LID, out []seq.MID) []seq.MID {
	mids, err := ii.provider.MIDs(lidsBatch, out)
	if err != nil {
		logger.Panic("get mids error", zap.String("frac", ii.fracName), zap.Int("lids_count", len(lidsBatch)), zap.Error(err))
	}
	return mids
}

func (ii *sealedIDsIndex) GetRID(lid seq.LID) seq.RID {
	rid, err := ii.provider.RID(lid)
	if err != nil {
		logger.Panic("get rid error", zap.String("frac", ii.fracName), zap.Uint32("lid", uint32(lid)), zap.Error(err))
	}
	return rid
}

func (ii *sealedIDsIndex) GetRIDs(lidsBatch []node.LID, out []seq.RID) []seq.RID {
	rids, err := ii.provider.RIDs(lidsBatch, out)
	if err != nil {
		logger.Panic("get rid error", zap.String("frac", ii.fracName), zap.Int("lids_count", len(lidsBatch)), zap.Error(err))
	}
	return rids
}

func (ii *sealedIDsIndex) docPos(lid seq.LID) seq.DocPos {
	pos, err := ii.provider.DocPos(lid)
	if err != nil {
		logger.Panic("get DocPos error", zap.String("frac", ii.fracName), zap.Uint32("lid", uint32(lid)), zap.Error(err))
	}
	return pos
}

func (ii *sealedIDsIndex) Len() int {
	return int(ii.table.IDsTotal)
}

func (ii *sealedIDsIndex) LessOrEqual(lid seq.LID, id seq.ID) bool {
	if lid >= seq.LID(ii.table.IDsTotal) {
		// out of right border
		return true
	}

	blockIndex := ii.table.GetIDBlockIndexByLID(uint32(lid))
	if !seq.LessOrEqual(ii.table.MinBlockIDs[blockIndex], id) {
		// the LID's block min ID is greater than the given ID, so any ID of that block is also greater
		return false
	}

	if blockIndex > 0 && seq.LessOrEqual(ii.table.MinBlockIDs[blockIndex-1], id) {
		// the min ID of the previous block is also less than or equal to the given ID,
		// so any ID of this block is definitely less than or equal to the given ID.
		return true
	}

	checkedMID := ii.GetMID(lid)
	if checkedMID == id.MID {
		if id.RID == math.MaxUint64 {
			// this is a real use case for LessOrEqual
			// in this case the <= condition always becomes true,
			// so we don't need to load the RID from the disk
			return true
		}
		return ii.GetRID(lid) <= id.RID
	}
	return checkedMID < id.MID
}

type sealedTokenIndex struct {
	ctx              context.Context
	exprTIDsCache    cache.Cache[ExprTIDs]
	lidsTable        *lids.Table
	lidsLoader       *lids.Loader
	tokenTableLoader *token.TableLoader
	tokenBlockLoader *token.BlockLoader
	docsTotal        uint32
}

const allTID = math.MaxUint32

func (ti *sealedTokenIndex) GetValByTID(tid uint32, field string) []byte {
	if tid == allTID {
		return []byte{}
	}
	tokenTable := ti.tokenTableLoader.Load()
	if entry := tokenTable.GetEntryByTID(tid, field); entry != nil {
		block := ti.tokenBlockLoader.GetTokenBlock(entry.BlockIndex)
		return block.GetToken(entry.GetIndexInTokensBlock(tid))
	}
	return nil
}

func (ti *sealedTokenIndex) GetTIDsByField(field string) ([]uint32, error) {
	if field == seq.TokenAll {
		return []uint32{allTID}, nil
	}
	table := ti.tokenTableLoader.Load()

	entries := table.SelectEntries(field, "")
	if len(entries) == 0 {
		return nil, nil
	}

	first := entries[0].StartTID
	last := entries[len(entries)-1].GetLastTID()

	tids := make([]uint32, (last-first)+1)
	for i := range tids {
		tids[i] = first + uint32(i)
	}

	return tids, nil
}

func (ti *sealedTokenIndex) GetTIDsByTokenExpr(t parser.Token) ([]uint32, error) {
	if parser.IsMatchAll(t) {
		return []uint32{allTID}, nil
	}
	if pattern.IsExactLiteral(t) {
		return ti.lookupTIDs(t)
	}
	key := parser.TokenKey(t)
	res, err := ti.exprTIDsCache.Get(tokenKeyHash(key), tokenTIDsLoader{ti: ti, t: t, key: key})
	if err != nil {
		return nil, err
	}
	if res.Key != key { // uint32 hash collision
		return ti.lookupTIDs(t)
	}
	return res.TIDs, nil
}

type tokenTIDsLoader struct {
	ti  *sealedTokenIndex
	t   parser.Token
	key string
}

func (l tokenTIDsLoader) Load(uint32) (ExprTIDs, int, error) {
	tids, err := l.ti.lookupTIDs(l.t)
	if err != nil {
		return ExprTIDs{}, 0, err
	}
	return ExprTIDs{Key: l.key, TIDs: tids}, len(l.key) + len(tids)*4, nil
}

var tokenKeyHashSeed = maphash.MakeSeed()

func tokenKeyHash(key string) uint32 {
	return uint32(maphash.String(tokenKeyHashSeed, key))
}

func (ti *sealedTokenIndex) lookupTIDs(t parser.Token) ([]uint32, error) {
	field := parser.GetField(t)
	searchStr := parser.GetHint(t)

	tokenTable := ti.tokenTableLoader.Load()
	entries := tokenTable.SelectEntries(field, searchStr)
	if len(entries) == 0 {
		return nil, nil
	}

	tp := token.NewProvider(ti.tokenBlockLoader, entries)

	tids, err := pattern.Search(ti.ctx, t, tp)
	if err != nil {
		return nil, fmt.Errorf("search error: %s field: %s, query: %s", err, field, searchStr)
	}
	return tids, nil
}

func (ti *sealedTokenIndex) GetFreqsByTIDs(tids []uint32, field string) []uint32 {
	freqs := make([]uint32, len(tids))
	if len(tids) == 0 {
		return freqs
	}

	tokenTable := ti.tokenTableLoader.Load()
	for i, tid := range tids {
		if tid == 0 {
			continue
		}
		if tid == allTID {
			freqs[i] = ti.docsTotal
			continue
		}
		entry := tokenTable.GetEntryByTID(tid, field)
		block := ti.tokenBlockLoader.GetTokenBlock(entry.BlockIndex)
		freqs[i] = block.GetFreq(entry.GetIndexInTokensBlock(tid))
	}
	return freqs
}

func (ti *sealedTokenIndex) GetLIDsFromTIDs(tids []uint32, stats lids.Counter, minLID, maxLID uint32, order seq.DocsOrder) []node.Node {
	var (
		getBlockIndex   func(tid uint32) uint32
		getLIDsIterator func(uint32, uint32) node.Node
	)

	if order.IsReverse() {
		getBlockIndex = func(tid uint32) uint32 { return ti.lidsTable.GetLastBlockIndexForTID(tid) }
		getLIDsIterator = func(startIndex uint32, tid uint32) node.Node {
			return lids.NewIteratorDesc(ti.lidsTable, ti.lidsLoader, startIndex, tid, stats, minLID, maxLID)
		}
	} else {
		getBlockIndex = func(tid uint32) uint32 { return ti.lidsTable.GetFirstBlockIndexForTID(tid) }
		getLIDsIterator = func(startIndex uint32, tid uint32) node.Node {
			return lids.NewIteratorAsc(ti.lidsTable, ti.lidsLoader, startIndex, tid, stats, minLID, maxLID)
		}
	}

	startIndexes := make([]uint32, len(tids))
	for i, tid := range tids {
		if tid != allTID {
			startIndexes[i] = getBlockIndex(tid)
		}
	}

	nodes := make([]node.Node, len(tids))
	for i, tid := range tids {
		if tid == allTID {
			nodes[i] = ti.allLIDs(minLID, maxLID, order)
			continue
		}
		nodes[i] = getLIDsIterator(startIndexes[i], tid)
	}

	return nodes
}

func (ti *sealedTokenIndex) GetBatchedLIDsFromTIDs(tids []uint32, stats lids.Counter, minLID, maxLID uint32, order seq.DocsOrder) []node.BatchedNode {
	var (
		getBlockIndex          func(tid uint32) uint32
		getBatchedLIDsIterator func(uint32, uint32) node.BatchedNode
	)

	if order.IsReverse() {
		getBlockIndex = func(tid uint32) uint32 { return ti.lidsTable.GetLastBlockIndexForTID(tid) }
		getBatchedLIDsIterator = func(startIndex uint32, tid uint32) node.BatchedNode {
			return lids.NewBatchedIteratorDesc(lids.NewIteratorDesc(ti.lidsTable, ti.lidsLoader, startIndex, tid, stats, minLID, maxLID))
		}
	} else {
		getBlockIndex = func(tid uint32) uint32 { return ti.lidsTable.GetFirstBlockIndexForTID(tid) }
		getBatchedLIDsIterator = func(startIndex uint32, tid uint32) node.BatchedNode {
			return lids.NewBatchedIteratorAsc(lids.NewIteratorAsc(ti.lidsTable, ti.lidsLoader, startIndex, tid, stats, minLID, maxLID))
		}
	}

	startIndexes := make([]uint32, len(tids))
	for i, tid := range tids {
		if tid != allTID {
			startIndexes[i] = getBlockIndex(tid)
		}
	}

	nodes := make([]node.BatchedNode, len(tids))
	for i, tid := range tids {
		if tid == allTID {
			minLID, maxLID := ti.allLIDsBorders(minLID, maxLID)
			nodes[i] = node.NewRangeBatched(minLID, maxLID, order.IsDesc())
			continue
		}
		nodes[i] = getBatchedLIDsIterator(startIndexes[i], tid)
	}

	return nodes
}

func (ti *sealedTokenIndex) allLIDsBorders(minLID, maxLID uint32) (uint32, uint32) {
	return max(minLID, 1), min(maxLID, ti.docsTotal)
}

func (ti *sealedTokenIndex) allLIDs(minLID, maxLID uint32, order seq.DocsOrder) node.Node {
	minLID, maxLID = ti.allLIDsBorders(minLID, maxLID)
	if order.IsDesc() {
		return node.NewRange(node.NewAscLID(minLID), node.NewAscLID(maxLID))
	}
	return node.NewRange(node.NewDescLID(maxLID), node.NewDescLID(minLID))
}

func (ti *sealedTokenIndex) FieldIterator(tids []uint32, stats lids.Counter) processor.FieldLIDs {
	if len(tids) == 0 {
		return nil
	}
	return lids.NewFieldIterator(ti.lidsTable, ti.lidsLoader, tids[0], tids[len(tids)-1], stats)
}

type sealedFetchIndex struct {
	idsIndex       *sealedIDsIndex
	docsReader     *storage.DocsReader
	skipMaskLoader *skipmask.Loader
}

func (fi *sealedFetchIndex) GetDocPos(ids []seq.ID, noSkipMasks bool) ([]seq.DocPos, error) {
	allLids := fi.findLIDs(ids)

	if noSkipMasks {
		return fi.getDocPosByLIDs(allLids), nil
	}

	minLID, maxLID := uint32(0), uint32(math.MaxUint32)
	if len(allLids) > 0 {
		// allLids can be not sorted
		minVal, maxVal := allLids[0], allLids[0]
		for i := 1; i < len(allLids); i++ {
			minVal = min(minVal, allLids[i])
			maxVal = max(maxVal, allLids[i])
		}
		minLID, maxLID = uint32(minVal), uint32(maxVal)
	}

	if fi.skipMaskLoader != nil {
		skipLIDsBitmap := roaring.New()
		if err := fi.skipMaskLoader.LoadToBitmap(skipLIDsBitmap, minLID, maxLID); err != nil {
			return nil, err
		}

		for i, lid := range allLids {
			if skipLIDsBitmap.Contains(uint32(lid)) {
				allLids[i] = 0
			}
		}
	}

	return fi.getDocPosByLIDs(allLids), nil
}

func (fi *sealedFetchIndex) ReadDocs(blockIndex uint32, docOffsets []uint64) ([][]byte, error) {
	return fi.docsReader.ReadDocs(blockIndex, docOffsets)
}

// findLIDs returns a slice of LIDs. If seq.ID is not found, LID has the value 0 at the corresponding position
func (fi *sealedFetchIndex) findLIDs(ids []seq.ID) []seq.LID {
	res := make([]seq.LID, len(ids))

	// left and right it is search range
	left := 1                      // first
	right := fi.idsIndex.Len() - 1 // last

	for i, id := range ids {

		if i == 0 || !seq.Less(id, ids[i-1]) {
			// reset search range (it is not DESC sorted IDs)
			left = 1
		}

		lid := seq.LID(util.BinSearchInRange(left, right, func(lid int) bool {
			return fi.idsIndex.LessOrEqual(seq.LID(lid), id)
		}))

		// In case when ID does not exist in fraction, binary search will return `right + 1`.
		// Such value will correspond to the amount of LIDs in fraction, not to the index.
		if lid <= seq.LID(right) && id.MID == fi.idsIndex.GetMID(lid) && id.RID == fi.idsIndex.GetRID(lid) {
			res[i] = lid
		}

		// try to refine the search range, but this optimization works for DESC sorted IDs only
		left = int(lid)
	}

	return res
}

// GetDocPosByLIDs returns a slice of DocPos for the corresponding LIDs.
// Passing sorted LIDs (asc or desc) will improve the performance of this method.
// For LID with zero value will return DocPos with `DocPosNotFound` value
func (fi *sealedFetchIndex) getDocPosByLIDs(localIDs []seq.LID) []seq.DocPos {
	res := make([]seq.DocPos, len(localIDs))
	for i, lid := range localIDs {
		if lid == 0 {
			res[i] = seq.DocPosNotFound
			continue
		}
		res[i] = fi.idsIndex.docPos(lid)
	}
	return res
}

type sealedSearchIndex struct {
	*sealedIDsIndex
	*sealedTokenIndex
	skipMaskLoader *skipmask.Loader
}

func (si *sealedSearchIndex) GetSkipLIDs(minLID, maxLID uint32, reverse bool) (node.Node, bool) {
	if si.skipMaskLoader == nil {
		return node.NewStatic(nil, !reverse), false
	}

	var skipLIDs node.Node
	if reverse {
		skipLIDs = (*skipmask.IteratorDesc)(skipmask.NewIterator(si.skipMaskLoader, minLID, maxLID))
	} else {
		skipLIDs = (*skipmask.IteratorAsc)(skipmask.NewIterator(si.skipMaskLoader, minLID, maxLID))
	}

	return skipLIDs, true
}

func (si *sealedSearchIndex) GetBatchedSkipLIDs(minLID, maxLID uint32, asc bool) node.BatchedNode {
	if si.skipMaskLoader == nil {
		return node.EmptyBatched()
	}

	if asc {
		return skipmask.NewBatchedIteratorAsc(si.skipMaskLoader, minLID, maxLID)
	}
	return skipmask.NewBatchedIteratorDesc(si.skipMaskLoader, minLID, maxLID)
}
