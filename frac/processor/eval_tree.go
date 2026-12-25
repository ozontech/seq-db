package processor

import (
	"fmt"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/metric/stopwatch"
	"github.com/ozontech/seq-db/node"
	"github.com/ozontech/seq-db/parser"
	"github.com/ozontech/seq-db/seq"
)

type createLeafFunc func(parser.Token) (node.Node, error)

// buildEvalTree builds eval tree based on syntax tree (of search query) where each leaf is DataNode
func buildEvalTree(root *parser.ASTNode, minVal, maxVal uint32, stats *searchStats, reverse bool, newLeaf createLeafFunc) (node.Node, error) {
	children := make([]node.Node, 0, len(root.Children))
	for _, child := range root.Children {
		childNode, err := buildEvalTree(child, minVal, maxVal, stats, reverse, newLeaf)
		if err != nil {
			return nil, err
		}
		children = append(children, childNode)
	}

	switch token := root.Value.(type) {
	case *parser.Literal:
		return newLeaf(token)
	case *parser.Range:
		return newLeaf(token)
	case *parser.IPRange:
		return newLeaf(token)
	case *parser.Re:
		return newLeaf(token)
	case *parser.Logical:
		switch token.Operator {
		case parser.LogicalAnd:
			stats.NodesTotal++
			return node.NewAnd(children[0], children[1]), nil
		case parser.LogicalOr:
			stats.NodesTotal++
			return node.NewOr(children[0], children[1]), nil
		case parser.LogicalNAnd:
			stats.NodesTotal++
			return node.NewNAnd(children[0], children[1]), nil
		case parser.LogicalNot:
			stats.NodesTotal++
			var minLID node.LID
			var maxLID node.LID
			if reverse {
				minLID = node.NewDescLID(maxVal)
				maxLID = node.NewDescLID(minVal)
			} else {
				minLID = node.NewAscLID(minVal)
				maxLID = node.NewAscLID(maxVal)
			}
			return node.NewNot(children[0], minLID, maxLID), nil
		}
	}
	return nil, fmt.Errorf("unknown token type")
}

// evalLeaf finds suitable matching fraction tokens and returns Node that generate corresponding tokens LIDs
func evalLeaf(
	ti tokenIndex,
	token parser.Token,
	cache tidsCache,
	sw *stopwatch.Stopwatch,
	stats *searchStats,
	minLID, maxLID uint32,
	order seq.DocsOrder,
) (node.Node, error) {
	tids, err := cache.get(ti, token)
	if err != nil {
		return nil, err
	}

	m := sw.Start("get_lids_from_tids")
	lidsTids := ti.GetLIDsFromTIDs(tids, stats, minLID, maxLID, order)
	m.Stop()

	stats.LeavesTotal += len(lidsTids)
	if len(lidsTids) > 0 {
		stats.NodesTotal += len(lidsTids)*2 - 1
	}

	return node.BuildORTree(lidsTids), nil
}

func evalSkipLIDs(root, skipLIDsIterator node.Node, stats *searchStats) node.Node {
	stats.NodesTotal++
	return node.NewNAnd(skipLIDsIterator, root)
}

type Aggregator interface {
	// Next processes a batch of lids and updates aggregation state.
	Next(lids []node.LID) error
	// Aggregate processes and returns the final aggregation result.
	Aggregate() (seq.AggregatableSamples, error)
	// Release releases resources held by the aggregator.
	Release()
}

type AggLimits struct {
	// MaxFieldTokens max AggQuery.Field uniq values to parse.
	MaxFieldTokens int
	// MaxFieldValues max AggQuery.Field uniq values to hold in memory
	MaxFieldValues int
	// MaxGroupTokens max AggQuery.GroupBy unique values.
	MaxGroupTokens int
	// MaxTIDsPerFraction max number of tokens per fraction.
	MaxTIDsPerFraction int
}

// QueryOptimizationConfig controls search-time query optimization decisions.
type QueryOptimizationConfig struct {
	BatchExecution        BatchExecutionConfig
	MaterializedColumnAgg MaterializedColumnAggConfig
	ReorderAndNodes       bool
}

// BatchExecutionConfig controls batch-at-a-time query evaluation.
type BatchExecutionConfig struct {
	// Enabled is the master switch for batch-at-a-time query evaluation.
	Enabled bool
	// CostThreshold is the minimum estimated non-batched iteration
	// cost required to enable batch-at-a-time query evaluation.
	CostThreshold int
}

type MaterializedColumnAggConfig struct {
	Enabled bool
}

type iteratorLimit struct {
	// limit value
	limit int
	// error to return if limit is exceeded
	err error
}

// evalAgg evaluates aggregation with given limits. Returns a suitable aggregator.
func evalAgg(
	ti tokenIndex, query AggQuery, sw *stopwatch.Stopwatch,
	stats *searchStats, minLID, maxLID uint32, limits AggLimits,
	extractMID ExtractMIDFunc, order seq.DocsOrder, queryStats QueryStats, queryOpt QueryOptimizationConfig,
) (Aggregator, error) {
	if len(query.Fields) > 0 {
		return evalMultiFieldAgg(
			ti, query, sw, stats, minLID, maxLID, limits,
			extractMID, order, queryStats, queryOpt,
		)
	}

	switch query.Func {
	case seq.AggFuncCount, seq.AggFuncUnique:
		groupIterators, err := groupIteratorsFromLiterals(
			ti, query.AllGroupByFields(), sw, stats, minLID, maxLID, limits, order, queryStats, queryOpt,
		)
		if err != nil {
			return nil, err
		}

		if len(groupIterators) > 1 {
			return newKSourceAggregator(
				nil, groupIterators, query.Func,
				[]seq.AggValueColumns{query.Func.RequiredValueColumns()}, nil, nil,
				extractMID, limits,
			)
		}

		if query.Func == seq.AggFuncCount {
			return NewSingleSourceCountAggregator(groupIterators[0], extractMID, query.Interval > 0), nil
		}

		return NewSingleSourceUniqueAggregator(groupIterators[0]), nil

	case seq.AggFuncMin, seq.AggFuncMax, seq.AggFuncSum, seq.AggFuncAvg, seq.AggFuncQuantile, seq.AggFuncUniqueCount:
		fieldIterator, err := iteratorFromLiteral(
			ti, query.Field, sw, stats, minLID, maxLID,
			limits.MaxTIDsPerFraction, iteratorLimit{limit: limits.MaxFieldTokens, err: consts.ErrTooManyFieldTokens}, order,
			queryStats, queryOpt,
		)
		if err != nil {
			return nil, err
		}

		collectSamples := query.Func == seq.AggFuncQuantile &&
			haveNotMinMaxQuantiles(query.Quantiles)
		collectValues := query.Func == seq.AggFuncUniqueCount

		groups := query.AllGroupByFields()
		if len(groups) == 0 {
			return NewSingleSourceHistogramAggregator(
				fieldIterator, query.Func, collectSamples, extractMID,
			), nil
		}

		groupIterators, err := groupIteratorsFromLiterals(
			ti, groups, sw, stats, minLID, maxLID, limits, order, queryStats, queryOpt,
		)
		if err != nil {
			fieldIterator.Release()
			return nil, err
		}

		if len(groupIterators) > 1 {
			return newKSourceAggregator(
				[]*SourcedNodeIterator{fieldIterator}, groupIterators, query.Func,
				[]seq.AggValueColumns{query.Func.RequiredValueColumns()},
				[]bool{collectSamples}, []bool{collectValues},
				extractMID, limits,
			)
		}

		return NewGroupAndFieldAggregator(
			fieldIterator, groupIterators[0], query.Func, extractMID, collectSamples, collectValues, limits,
		), nil

	default:
		panic(fmt.Errorf("BUG: unknown aggregation function: %d", query.Func))
	}
}

// haveNotMinMaxQuantiles returns true if any quantile is in the range (0.0, 1.0)
func haveNotMinMaxQuantiles(quantiles []float64) bool {
	have := false
	const minQuantile = 0.0 // Quantile 0.0 means minimum value of the sequence
	const maxQuantile = 1.0 // Quantile 1.0 means maximum value of the sequence
	for _, quantile := range quantiles {
		if quantile > minQuantile && quantile < maxQuantile {
			have = true
			break
		}
	}
	return have
}

func evalMultiFieldAgg(
	ti tokenIndex, query AggQuery, sw *stopwatch.Stopwatch,
	stats *searchStats, minLID, maxLID uint32, limits AggLimits,
	extractMID ExtractMIDFunc, order seq.DocsOrder, queryStats QueryStats, queryOpt QueryOptimizationConfig,
) (Aggregator, error) {
	groupIterators, err := groupIteratorsFromLiterals(
		ti, query.AllGroupByFields(), sw, stats, minLID, maxLID, limits, order, queryStats, queryOpt,
	)
	if err != nil {
		return nil, err
	}

	columns, slotOf := seq.PlanAggValueSlots(query.FieldArgs())
	slotCnt := len(columns)

	slotLiterals := make([]*parser.Literal, slotCnt)
	collectSamples := make([]bool, slotCnt)
	collectValues := make([]bool, slotCnt)
	for i, f := range query.Fields {
		if slotLiterals[slotOf[i]] == nil {
			slotLiterals[slotOf[i]] = f.Field
		}
		if f.Func == seq.AggFuncQuantile && haveNotMinMaxQuantiles(f.Quantiles) {
			collectSamples[slotOf[i]] = true
		}
		if f.Func == seq.AggFuncUniqueCount {
			collectValues[slotOf[i]] = true
		}
	}

	if len(groupIterators) > 1 {
		fieldIterators := make([]*SourcedNodeIterator, slotCnt)
		for slot, literal := range slotLiterals {
			if literal == nil {
				continue
			}

			fieldIterator, err := iteratorFromLiteral(
				ti, literal, sw, stats, minLID, maxLID,
				limits.MaxTIDsPerFraction, iteratorLimit{limit: limits.MaxFieldTokens, err: consts.ErrTooManyFieldTokens}, order,
				queryStats, queryOpt,
			)
			if err != nil {
				releaseSourcedIterators(fieldIterators)
				releaseSourcedIterators(groupIterators)
				return nil, err
			}
			fieldIterators[slot] = fieldIterator
		}
		return newKSourceAggregator(
			fieldIterators, groupIterators, query.Func, columns, collectSamples,
			collectValues,
			extractMID, limits,
		)
	}

	fieldAggs := make([]FieldAggregator[uint32], slotCnt)
	for slot, literal := range slotLiterals {
		if literal == nil {
			fieldAggs[slot] = newCountFieldAggregator[uint32](columns[slot])
			continue
		}

		fieldIterator, err := iteratorFromLiteral(
			ti, literal, sw, stats, minLID, maxLID,
			limits.MaxTIDsPerFraction, iteratorLimit{limit: limits.MaxFieldTokens, err: consts.ErrTooManyFieldTokens}, order,
			queryStats, queryOpt,
		)
		if err != nil {
			releaseFieldAggs(fieldAggs)
			groupIterators[0].Release()
			return nil, err
		}
		fieldAggs[slot] = newValueFieldAggregator[uint32](
			columns[slot], fieldIterator, false, collectSamples[slot], columns[slot].UniqueIDs, limits,
		)
	}

	return NewMultiFieldAggregator(groupIterators[0], fieldAggs, extractMID, false), nil
}

func releaseFieldAggs(fieldAggs []FieldAggregator[uint32]) {
	for _, f := range fieldAggs {
		if f != nil {
			f.release()
		}
	}
}

func groupIteratorsFromLiterals(
	ti tokenIndex, groups []*parser.Literal,
	sw *stopwatch.Stopwatch, stats *searchStats, minLID, maxLID uint32,
	limits AggLimits, order seq.DocsOrder, queryStats QueryStats, queryOpt QueryOptimizationConfig,
) ([]*SourcedNodeIterator, error) {
	iterators := make([]*SourcedNodeIterator, len(groups))
	for i, group := range groups {
		iterator, err := iteratorFromLiteral(
			ti, group, sw, stats, minLID, maxLID,
			limits.MaxTIDsPerFraction, iteratorLimit{limit: limits.MaxGroupTokens, err: consts.ErrTooManyGroupTokens}, order,
			queryStats, queryOpt,
		)
		if err != nil {
			releaseSourcedIterators(iterators)
			return nil, err
		}
		iterators[i] = iterator
	}
	return iterators, nil
}

func releaseSourcedIterators(iterators []*SourcedNodeIterator) {
	for _, iterator := range iterators {
		if iterator != nil {
			iterator.Release()
		}
	}
}

func iteratorFromLiteral(
	ti tokenIndex,
	literal *parser.Literal,
	sw *stopwatch.Stopwatch,
	stats *searchStats,
	minLID, maxLID uint32,
	maxTIDs int,
	iteratorLimit iteratorLimit,
	order seq.DocsOrder,
	queryStats QueryStats,
	queryOpt QueryOptimizationConfig,
) (*SourcedNodeIterator, error) {
	m := sw.Start("get_tids_by_field")
	// For aggregations we can receive the first and the last TID for field,
	// because we build tree over *all* token values.
	tids, err := ti.GetTIDsByField(literal.Field)
	m.Stop()
	if err != nil {
		return nil, fmt.Errorf("getting TIDs for field %q: %s", literal.Field, err)
	}

	if len(tids) > maxTIDs && maxTIDs > 0 {
		return nil, fmt.Errorf(
			"%w: tokens length (%d) of field %q more than %d",
			consts.ErrTooManyFractionTokens, len(tids), literal.Field, maxTIDs,
		)
	}

	sealedIndex, isSealed := ti.(sealedTokenIndex)
	useColumnAgg := queryOpt.MaterializedColumnAgg.Enabled && isSealed && useColumnAggPlan(queryStats, len(tids))

	var sourcedNode node.Sourced
	if useColumnAgg {
		m = sw.Start("get_field_postings")
		postings := sealedIndex.FieldIterator(tids, stats)
		m.Stop()

		sourcedNode = node.NewColumnAgg(postings, minLID, maxLID, order.IsDesc())
		aggColumnFracsTotal.Inc()
		return NewSourcedNodeIterator(sourcedNode, ti, tids, literal.Field, iteratorLimit), nil
	}

	m = sw.Start("get_lids_from_tids")
	lidsTids := ti.GetLIDsFromTIDs(tids, stats, minLID, maxLID, order)
	m.Stop()

	if len(lidsTids) > 0 {
		stats.AggNodesTotal += len(lidsTids)*2 - 1
	}

	sourcedNode = node.BuildORTreeAgg(lidsTids)
	aggOrTreeFracsTotal.Inc()
	return NewSourcedNodeIterator(sourcedNode, ti, tids, literal.Field, iteratorLimit), nil
}
