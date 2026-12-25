package storeapi

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.opencensus.io/trace"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ozontech/seq-db/config"
	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac/processor"
	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/metric"
	"github.com/ozontech/seq-db/parser"
	"github.com/ozontech/seq-db/pkg/storeapi"
	"github.com/ozontech/seq-db/querytracer"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/tracing"
	"github.com/ozontech/seq-db/util"
)

func (g *GrpcV1) Search(ctx context.Context, req *storeapi.SearchRequest) (*storeapi.SearchResponse, error) {
	ctx, span := tracing.StartSpan(ctx, "store-server/Search")
	defer span.End()

	if span.IsRecordingEvents() {
		span.AddAttributes(trace.StringAttribute("request", req.Query))
		span.AddAttributes(trace.Int64Attribute("from", req.From))
		span.AddAttributes(trace.Int64Attribute("to", req.From))
		span.AddAttributes(trace.Int64Attribute("size", req.Size))
		span.AddAttributes(trace.Int64Attribute("offset", req.Offset))
		span.AddAttributes(trace.StringAttribute("offset_id", req.OffsetId))
		span.AddAttributes(trace.Int64Attribute("interval", req.Interval))
		span.AddAttributes(trace.BoolAttribute("explain", req.Explain))
		span.AddAttributes(trace.BoolAttribute("with_total", req.WithTotal))
		span.AddAttributes(trace.StringAttribute("aggregation_filter", req.AggregationFilter))
	}

	tr := querytracer.New(req.Explain, "store/Search")
	proxyProtocol := proxyProtocolFromContext(ctx)

	data, err := g.doSearch(ctx, req, tr, proxyProtocol)
	if err != nil {
		span.SetStatus(trace.Status{Code: 1, Message: err.Error()})
		logger.Error("search error", zap.Error(err), zap.Object("request", (*searchRequestMarshaler)(req)))
	}
	if data != nil && data.Code != storeapi.SearchErrorCode_NO_ERROR {
		logger.Error("search error",
			zap.Error(errors.New(storeapi.SearchErrorCode_name[int32(data.Code)])),
			zap.Object("request", (*searchRequestMarshaler)(req)))
	}

	tr.Done()
	if req.Explain && data != nil {
		data.Explain = tracerSpanToExplainEntry(tr.ToSpan())
	}

	return data, err
}

var aggAsteriskFilter = "*"

func (g *GrpcV1) doSearch(
	ctx context.Context,
	req *storeapi.SearchRequest,
	tr *querytracer.Tracer,
	proxyProtocol config.ProxyProtocolVersion,
) (*storeapi.SearchResponse, error) {
	metric.SearchInFlightQueriesTotal.Inc()
	defer metric.SearchInFlightQueriesTotal.Dec()

	inflightRequests := g.searchData.inflight.Inc()
	defer g.searchData.inflight.Dec()

	if inflightRequests > int64(g.config.Search.RequestsLimit) {
		metric.RejectedRequests.WithLabelValues("search", "limit_exceeding").Inc()
		return nil, fmt.Errorf("too many search requests: %d > %d", inflightRequests, g.config.Search.RequestsLimit)
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	start := time.Now()

	from := seq.MillisToMID(uint64(req.From))

	// in store mode hot we return error in case request wants data, that we've already rotated
	if g.config.StoreMode == StoreModeHot {
		if g.fracManager.Flags().IsCapacityExceeded() && g.earlierThanOldestFrac(uint64(req.From)) {
			metric.RejectedRequests.WithLabelValues("search", "old_data").Inc()
			return &storeapi.SearchResponse{Code: storeapi.SearchErrorCode_INGESTOR_QUERY_WANTS_OLD_DATA}, nil
		}
	}

	to := seq.MillisToMID(uint64(req.To))
	var offsetId seq.ID
	var limit int

	if req.Offset != 0 {
		// offset+size pagination
		limit = int(req.Size + req.Offset)
	} else if req.OffsetId != "" {
		// offset_id pagination
		limit = int(req.Size)
		var err error
		offsetId, err = seq.FromString(req.OffsetId)
		if err != nil {
			return nil, fmt.Errorf("could not parse id_offset: %s", req.OffsetId)
		}
		// fractions take into an account offset id, but we also limit time range here
		// to filter out unneeded fractions
		if req.Order == storeapi.Order_ORDER_DESC {
			to = offsetId.MID
		} else {
			from = offsetId.MID
		}
	} else {
		limit = int(req.Size)
	}

	if req.Explain {
		logger.Info("search request will be explained", zap.Any("request", req))
	}

	t := time.Now()

	parseQueryTr := tr.NewChild("parse query")
	ast, err := g.parseQuery(req.Query)
	if err != nil {
		parseQueryTr.Done()
		if code, ok := parseStoreError(err); ok {
			return &storeapi.SearchResponse{Code: code}, nil
		}
		return nil, err
	}

	fromTime := seq.MIDToTime(from)
	toTime := seq.MIDToTime(to)

	toTimeFilter := g.config.Filter.To
	fromTimeFilter := g.config.Filter.From

	if g.config.Filter.Query != "" &&
		(toTimeFilter.IsZero() || fromTime.Before(toTimeFilter)) &&
		(fromTimeFilter.IsZero() || fromTimeFilter.Before(toTime)) {
		logger.Info("patching query",
			zap.Time("from_query", fromTime),
			zap.Time("to_query", toTime),
			zap.Time("from_filter", fromTimeFilter),
			zap.Time("to_filter", toTimeFilter),
			zap.String("query", req.Query),
		)

		parseQuery, err := g.parseQuery(g.config.Filter.Query)
		if err != nil {
			parseQueryTr.Done()
			if code, ok := parseStoreError(err); ok {
				return &storeapi.SearchResponse{Code: code}, nil
			}
			return nil, err
		}
		ast = &parser.ASTNode{
			Children: []*parser.ASTNode{ast, parseQuery},
			Value:    &parser.Logical{Operator: parser.LogicalAnd},
		}
	}

	parseQueryTr.Done()
	if util.IsCancelled(ctx) {
		return nil, fmt.Errorf("search cancelled before evaluating: reason=%w", ctx.Err())
	}

	aggQ, err := aggQueriesFromProto(req.Aggs)
	if err != nil {
		return nil, err
	}

	const millisecondsInSecond = float64(time.Second / time.Millisecond)
	metric.SearchRangesSeconds.Observe(float64(to-from) / millisecondsInSecond)

	searchParams := processor.SearchParams{
		AST:          ast,
		AggQ:         aggQ,
		HistInterval: uint64(req.Interval),
		From:         from,
		To:           to,
		Limit:        limit,
		WithTotal:    req.WithTotal,
		Order:        req.Order.MustDocsOrder(),
		OffsetId:     offsetId,
		Downsample:   req.Downsample,
	}

	searchTr := tr.NewChild("search iteratively")
	qpr, err := g.searchDocs(ctx, searchParams, tr)
	searchTr.Done()

	if err != nil {
		if code, ok := parseStoreError(err); ok {
			return &storeapi.SearchResponse{Code: code}, nil
		}
		return nil, err
	}

	metric.SearchDurationSeconds.Observe(time.Since(start).Seconds())
	metric.SearchQprMemSize.Observe(float64(qpr.MemUsage()))

	if req.Explain {
		if req.Interval > 0 {
			keys := make([]uint64, 0, len(qpr.Histogram))
			for key := range qpr.Histogram {
				keys = append(keys, uint64(key))
			}
			slices.Sort(keys)

			for _, key := range keys {
				logger.Info("histogram",
					zap.Int64("t", t.UnixNano()),
					zap.String("q", req.Query),
					zap.Uint64("key", key),
					zap.Uint64("val", qpr.Histogram[seq.MID(key)]),
				)
			}
		}
	}

	if proxyProtocol >= config.ProxyProtocolVersion2 {
		qpr.ToCompressed()
	}

	return buildSearchResponseVersion(qpr, proxyProtocol), nil
}

func (g *GrpcV1) searchDocs(ctx context.Context, sp processor.SearchParams, tr *querytracer.Tracer) (*seq.QPR, error) {
	fracs, release := g.fracManager.AcquireFractions()
	defer release()

	return g.searchData.searcher.SearchDocs(ctx, fracs, sp, tr)
}

func (g *GrpcV1) parseQuery(query string) (*parser.ASTNode, error) {
	seqql, err := parser.ParseSeqQL(query, g.mappingProvider.GetMapping())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "can't parse query %q: %v", query, err)
	}
	ast := seqql.Root

	return ast, nil
}

func (g *GrpcV1) earlierThanOldestFrac(from uint64) bool {
	oldestCt := g.fracManager.Oldest()
	return oldestCt == 0 || oldestCt > from
}

func buildSearchResponseVersion(qpr *seq.QPR, proxyProtocol config.ProxyProtocolVersion) *storeapi.SearchResponse {
	idSourcesBuf := make([]storeapi.SearchResponse_IdWithHint, len(qpr.IDs))
	idSources := make([]*storeapi.SearchResponse_IdWithHint, len(qpr.IDs))
	for i := range qpr.IDs {
		idSourcesBuf[i].Id = &storeapi.SearchResponse_Id{
			Mid: uint64(qpr.IDs[i].ID.MID),
			Rid: uint64(qpr.IDs[i].ID.RID),
		}
		idSourcesBuf[i].Hint = qpr.IDs[i].Hint

		idSources[i] = &idSourcesBuf[i]
	}

	// convert map[MID]uint64 -> map[uint64]uint64
	// because Go can not convert MID to uint64
	// and protobuf can not use our MID data type
	histogram := make(map[uint64]uint64, len(qpr.Histogram))
	for k, v := range qpr.Histogram {
		histogram[uint64(k)] = v
	}

	aggsBuf := make([]storeapi.SearchResponse_Agg, len(qpr.Aggs))
	aggs := make([]*storeapi.SearchResponse_Agg, len(qpr.Aggs))

	for i := range qpr.Aggs {
		fromAgg := &qpr.Aggs[i]
		if proxyProtocol >= config.ProxyProtocolVersion2 {
			curAgg := &aggsBuf[i]
			curAgg.NotExists = fromAgg.NotExists
			curAgg.Values = aggValuesToProto(fromAgg)
			aggs[i] = curAgg
		} else {
			aggs[i] = aggValuesToLegacyProto(&aggsBuf[i], fromAgg)
		}
	}

	return &storeapi.SearchResponse{
		IdSources: idSources,
		Histogram: histogram,
		Aggs:      aggs,
		Total:     qpr.Total,
	}
}

func aggValuesToLegacyProto(dst *storeapi.SearchResponse_Agg, fromAgg *seq.AggregatableSamples) *storeapi.SearchResponse_Agg {
	rowCnt := fromAgg.Count()
	histograms := make(map[string]*storeapi.SearchResponse_Histogram, rowCnt)

	// TODO(dkharms): We can remove this variable since [Agg] is deprecated.
	counts := make(map[string]uint64, rowCnt)

	var tokens seq.Iter[[]byte]
	var mids seq.Iter[int64]
	if len(fromAgg.Tokens) > 0 {
		tokens = fromAgg.Tokens[0].NewIter()
	}
	if fromAgg.MIDs != nil {
		mids = fromAgg.MIDs.NewIter()
		mids.Next()
	}
	rows := fromAgg.Values[0].NewAggBinIter()
	rows.Next()
	for ; tokens != nil && tokens.Next(); rows.Next() {
		token := string(tokens.Value())
		mid := seq.MID(consts.DummyMID)
		if mids != nil {
			mid = seq.MID(mids.Value())
			mids.Next()
		}
		hist := legacyHistogramProto(rows.Row())

		dst.Timeseries = append(dst.Timeseries, &storeapi.SearchResponse_Bin{
			Label: token,
			Ts:    timestamppb.New(mid.Time()),
			Hist:  hist,
		})
		histograms[token] = hist
		counts[token] = uint64(hist.Total)
	}

	dst.NotExists = fromAgg.NotExists
	dst.AggHistogram = histograms
	dst.Agg = counts
	if len(fromAgg.Values) > 0 {
		dst.ValuesPool = fromAgg.Values[0].ValuesPoolSlice()
	}
	return dst
}

func legacyHistogramProto(row *seq.AggRow) *storeapi.SearchResponse_Histogram {
	result := &storeapi.SearchResponse_Histogram{
		Min:       row.Min,
		Max:       row.Max,
		Sum:       row.Sum,
		Total:     row.Total,
		Samples:   slices.Clone(row.Quantiles),
		NotExists: row.NotExists,
		Values:    row.UniqueIDs,
	}
	return result
}

func aggValuesToProto(from *seq.AggregatableSamples) *storeapi.SearchResponse_AggValues {
	encoded := &storeapi.SearchResponse_AggValues{}
	for i := range from.Tokens {
		encoded.Tokens = append(encoded.Tokens, from.Tokens[i].Pack())
	}
	if from.MIDs != nil {
		encoded.Mids = from.MIDs.Pack()
	}
	for i := range from.Values {
		values := &from.Values[i]
		encoded.Fields = append(encoded.Fields, aggFieldValuesToProto(values))
	}
	return encoded
}

func aggFieldValuesToProto(values *seq.AggValues) *storeapi.SearchResponse_AggFieldValues {
	encoded := &storeapi.SearchResponse_AggFieldValues{
		ColumnsMask: values.Columns.Mask(),
	}
	if values.Columns.UniqueIDs && values.ValuesPool != nil {
		encoded.ValuesPoolColumn = values.ValuesPool.Pack()
	}
	if values.Columns.Totals {
		encoded.Totals = values.Totals.Pack()
	}
	if values.Columns.NotExists {
		encoded.NotExists = values.NotExists.Pack()
	}
	if values.Columns.Sums {
		encoded.Sums = values.Sums.Pack()
	}
	if values.Columns.Mins {
		encoded.Mins = values.Mins.Pack()
	}
	if values.Columns.Maxs {
		encoded.Maxs = values.Maxs.Pack()
	}
	if values.Columns.Quantiles {
		encoded.Quantiles = values.Quantiles.Pack()
	}
	if values.Columns.UniqueIDs {
		encoded.UniqueIds = values.UniqueIDs.Pack()
	}
	return encoded
}

func aggQueriesFromProto(aggs []*storeapi.AggQuery) ([]processor.AggQuery, error) {
	aggQ := make([]processor.AggQuery, 0, len(aggs))
	for _, aggQuery := range aggs {
		aggFunc, err := aggQueryFromProto(aggQuery)
		if err != nil {
			return nil, err
		}
		aggQ = append(aggQ, aggFunc)
	}
	return aggQ, nil
}

func aggQueryFromProto(aggQuery *storeapi.AggQuery) (processor.AggQuery, error) {
	if len(aggQuery.Fields) > 0 {
		return multiFieldAggQueryFromProto(aggQuery)
	}

	groupByFields, err := groupByLiteralsFromProto(aggQuery.GroupBy, aggQuery.GroupByFields)
	if err != nil {
		return processor.AggQuery{}, err
	}

	// 'groupBy' is required for Count and Unique.
	if len(groupByFields) == 0 && (aggQuery.Func == storeapi.AggFunc_AGG_FUNC_COUNT || aggQuery.Func == storeapi.AggFunc_AGG_FUNC_UNIQUE) {
		return processor.AggQuery{}, fmt.Errorf("%w: groupBy is required for %s func", consts.ErrInvalidAggQuery, aggQuery.Func)
	}

	// 'field' is required for stat functions like sum, avg, max and min.
	if aggQuery.Field == "" && aggQuery.Func != storeapi.AggFunc_AGG_FUNC_COUNT && aggQuery.Func != storeapi.AggFunc_AGG_FUNC_UNIQUE {
		return processor.AggQuery{}, fmt.Errorf("%w: field is required for %s func", consts.ErrInvalidAggQuery, aggQuery.Func)
	}

	// Check 'quantiles' is not empty for Quantile func.
	if len(aggQuery.Quantiles) == 0 && aggQuery.Func == storeapi.AggFunc_AGG_FUNC_QUANTILE {
		return processor.AggQuery{}, fmt.Errorf("%w: expect an argument for Quantile func", consts.ErrInvalidAggQuery)
	}

	var field *parser.Literal
	if aggQuery.Field != "" {
		field = &parser.Literal{
			Field: aggQuery.Field,
			Terms: searchAll,
		}
	}

	var groupBy *parser.Literal
	if aggQuery.GroupBy != "" {
		groupBy = &parser.Literal{
			Field: aggQuery.GroupBy,
			Terms: searchAll,
		}
	}

	aggFunc, err := aggQuery.Func.ToAggFunc()
	if err != nil {
		return processor.AggQuery{}, err
	}

	aggOrder, err := aggQuery.Order.ToAggOrder()
	if err != nil {
		return processor.AggQuery{}, err
	}

	return processor.AggQuery{
		Field:         field,
		GroupBy:       groupBy,
		GroupByFields: groupByFields,
		Func:          aggFunc,
		Interval:      aggQuery.Interval,
		Quantiles:     aggQuery.Quantiles,
		Limit:         aggQuery.Limit,
		Order:         aggOrder,
	}, nil
}

func multiFieldAggQueryFromProto(aggQuery *storeapi.AggQuery) (processor.AggQuery, error) {
	groupByFields, err := groupByLiteralsFromProto(aggQuery.GroupBy, aggQuery.GroupByFields)
	if err != nil {
		return processor.AggQuery{}, err
	}

	// 'groupBy' is required for multi-field aggregations.
	var groupBy *parser.Literal
	if aggQuery.GroupBy != "" {
		groupBy = &parser.Literal{
			Field: aggQuery.GroupBy,
			Terms: searchAll,
		}
	}
	if groupBy == nil && len(groupByFields) == 0 {
		return processor.AggQuery{}, fmt.Errorf("%w: groupBy is required for multi-field aggregation", consts.ErrInvalidAggQuery)
	}

	fields := make([]processor.AggField, 0, len(aggQuery.Fields))
	for _, f := range aggQuery.Fields {
		aggFunc, err := f.Func.ToAggFunc()
		if err != nil {
			return processor.AggQuery{}, err
		}
		if len(f.Quantiles) == 0 && aggFunc == seq.AggFuncQuantile {
			return processor.AggQuery{}, fmt.Errorf("%w: expect an argument for Quantile func", consts.ErrInvalidAggQuery)
		}
		var field *parser.Literal
		if f.Field != "" {
			field = &parser.Literal{
				Field: f.Field,
				Terms: searchAll,
			}
		}
		fields = append(fields, processor.AggField{
			Field:     field,
			Func:      aggFunc,
			Quantiles: f.Quantiles,
		})
	}

	aggOrder, err := aggQuery.Order.ToAggOrder()
	if err != nil {
		return processor.AggQuery{}, err
	}

	return processor.AggQuery{
		GroupBy:       groupBy,
		GroupByFields: groupByFields,
		Interval:      aggQuery.Interval,
		Limit:         aggQuery.Limit,
		Order:         aggOrder,
		OrderBy:       aggQuery.OrderBy,
		Fields:        fields,
	}, nil
}

func groupByLiteralsFromProto(groupBy string, groupByFields []string) ([]*parser.Literal, error) {
	if groupBy != "" && len(groupByFields) > 0 {
		return nil, fmt.Errorf("%w: groupBy and groupByFields must not be set together", consts.ErrInvalidAggQuery)
	}
	if len(groupByFields) > 5 {
		return nil, fmt.Errorf("%w: too many groupBy fields: %d", consts.ErrInvalidAggQuery, len(groupByFields))
	}
	if len(groupByFields) == 1 {
		return nil, fmt.Errorf("%w: groupByFields must contain at least 2 fields", consts.ErrInvalidAggQuery)
	}
	if len(groupByFields) == 0 {
		if groupBy == "" {
			return nil, nil
		}
		return nil, nil
	}
	for _, field := range groupByFields {
		if field == "" {
			return nil, fmt.Errorf("%w: groupBy field must not be empty", consts.ErrInvalidAggQuery)
		}
	}
	literals := make([]*parser.Literal, len(groupByFields))
	for i, field := range groupByFields {
		literals[i] = &parser.Literal{
			Field: field,
			Terms: searchAll,
		}
	}
	return literals, nil
}

var searchAll = []parser.Term{{
	Kind: parser.TermSymbol, Data: aggAsteriskFilter,
}}

type aggQueryMarshaler storeapi.AggQuery

func (s *aggQueryMarshaler) MarshalLogObject(enc zapcore.ObjectEncoder) error {
	enc.AddString("field", s.Field)
	enc.AddString("groupBy", s.GroupBy)
	for i, groupBy := range s.GroupByFields {
		enc.AddString(fmt.Sprintf("groupBy_%d", i), groupBy)
	}
	enc.AddString("func", s.Func.String())
	enc.AddInt("quantiles_count", len(s.Quantiles))
	for i, f := range s.Fields {
		enc.AddString(fmt.Sprintf("field_%d", i), f.Field)
		enc.AddString(fmt.Sprintf("field_%d_func", i), f.Func.String())
	}
	return nil
}

type aggQuerySliceMarshaler []*storeapi.AggQuery

func (s aggQuerySliceMarshaler) MarshalLogArray(enc zapcore.ArrayEncoder) error {
	for _, q := range s {
		_ = enc.AppendObject((*aggQueryMarshaler)(q))
	}
	return nil
}

type searchRequestMarshaler storeapi.SearchRequest

func (s *searchRequestMarshaler) MarshalLogObject(enc zapcore.ObjectEncoder) error {
	enc.AddString("query", s.Query)
	enc.AddString("aggregation_filter", s.AggregationFilter)
	enc.AddString("aggregation", s.Aggregation)
	_ = enc.AddArray("aggs", aggQuerySliceMarshaler(s.Aggs))

	enc.AddString("from", util.MsTsToESFormat(uint64(s.From)))
	enc.AddString("to", util.MsTsToESFormat(uint64(s.To)))

	enc.AddInt64("size", s.Size)
	enc.AddInt64("offset", s.Offset)
	enc.AddInt64("interval", s.Interval)
	enc.AddBool("explain", s.Explain)
	enc.AddBool("with_total", s.WithTotal)

	return nil
}

func proxyProtocolFromContext(ctx context.Context) config.ProxyProtocolVersion {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return config.ProxyProtocolVersion1
	}
	values := md.Get(consts.ProxyProtocolVersionHeader)
	if len(values) == 0 {
		return config.ProxyProtocolVersion1
	}
	return config.ParseProxyProtocolVersion(values[0])
}
