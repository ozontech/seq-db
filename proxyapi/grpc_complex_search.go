package proxyapi

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/metric"
	"github.com/ozontech/seq-db/parser"
	"github.com/ozontech/seq-db/pkg/seqproxyapi/v1"
	"github.com/ozontech/seq-db/proxy/search"
	"github.com/ozontech/seq-db/query"
	"github.com/ozontech/seq-db/querytracer"
	"github.com/ozontech/seq-db/seq"
)

func (g *grpcV1) ComplexSearch(
	ctx context.Context, req *seqproxyapi.ComplexSearchRequest,
) (_ *seqproxyapi.ComplexSearchResponse, retErr error) {
	ctx, cancel := context.WithTimeout(ctx, g.config.SearchTimeout)
	defer cancel()

	if req.Size <= 0 && req.Hist == nil && len(req.Aggs) == 0 {
		return nil, status.Error(codes.InvalidArgument, `one of "size", "hist" or "aggs" must be provided`)
	}

	tr := querytracer.New(req.Query.Explain, "proxy/ComplexSearch")

	if shouldUseStreamSearch(g.config.UseStreamSearch, req) {
		return g.useStreamSearch(ctx, req, tr)
	}

	sResp, obs, err := g.doSearch(ctx, req, true, true, tr)
	defer func() { obs.finish("ComplexSearch", retErr) }()
	if err != nil {
		return nil, err
	}
	if sResp.err != nil && sResp.err.Code == seqproxyapi.ErrorCode_ERROR_CODE_PARTIAL_RESPONSE && shouldFailPartialResponse(ctx) {
		return nil, status.Error(codes.Internal, "partial response: not all shards returned results")
	}
	if sResp.err != nil && !shouldHaveResponse(sResp.err.Code) {
		return &seqproxyapi.ComplexSearchResponse{Error: sResp.err}, nil
	}

	resp := &seqproxyapi.ComplexSearchResponse{
		Docs:  makeProtoDocs(sResp.qpr, sResp.docsStream),
		Total: int64(sResp.qpr.Total),
		Error: &seqproxyapi.Error{
			Code: seqproxyapi.ErrorCode_ERROR_CODE_NO,
		},
	}
	if req.Aggs != nil {
		aggTr := tr.NewChild("aggregate")
		allAggregations := sResp.qpr.Aggregate(aggregationArgsFromProto(req.Aggs))
		resp.Aggs = makeProtoAggregation(allAggregations)
		aggTr.Done()
	}
	if req.Hist != nil {
		histTr := tr.NewChild("histogram")
		resp.Hist = makeProtoHistogram(sResp.qpr)
		histTr.Done()
	}
	if sResp.err != nil {
		resp.Error = sResp.err
		resp.PartialResponse = sResp.err.Code == seqproxyapi.ErrorCode_ERROR_CODE_PARTIAL_RESPONSE
	}

	tr.Done()
	resp.Explain = tracerSpanToExplainEntry(tr.ToSpan())

	return resp, nil
}

func aggregationArgsFromProto(aggs []*seqproxyapi.AggQuery) []seq.AggregateArgs {
	args := make([]seq.AggregateArgs, len(aggs))
	for i, agg := range aggs {
		var fields []seq.AggFieldArg
		for _, f := range agg.Fields {
			fields = append(fields, seq.AggFieldArg{
				Field:     f.Field,
				Func:      f.Func.MustAggFunc(),
				Quantiles: f.Quantiles,
			})
		}
		args[i] = seq.AggregateArgs{
			Func:                 agg.Func.MustAggFunc(),
			Quantiles:            agg.Quantiles,
			SkipWithoutTimestamp: agg.Interval != nil,
			Fields:               seq.FieldsArgs(fields),
			Limit: seq.AggLimit{
				Limit:   agg.Limit,
				Order:   agg.Order.MustAggOrder(),
				OrderBy: agg.OrderBy,
			},
		}
	}
	return args
}

func (g *grpcV1) useStreamSearch(
	ctx context.Context,
	req *seqproxyapi.ComplexSearchRequest,
	tr *querytracer.Tracer,
) (*seqproxyapi.ComplexSearchResponse, error) {
	metric.SearchOverall.Add(1)
	tr.Printf("making stream search request")

	streamSearchReq, err := buildStreamSearchReqFromComplexSearchReq(req)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, fmt.Sprintf("can't build stream search request: %s", err.Error()))
	}

	storesStream, err := g.openStoreStreams(ctx, streamSearchReq, tr)
	if err != nil {
		return nil, err
	}

	var docs []*seqproxyapi.Document
	var aggs []*seqproxyapi.Aggregation
	if streamSearchReq.Agg != nil {
		aggs = readAggregations(storesStream.Records, aggOutSchema(streamSearchReq.Agg))
	} else {
		docs = readDocuments(storesStream.Records)
	}

	// finalize to get summary
	summary, err := g.finalizeStoreStreams(ctx, storesStream)
	if err != nil {
		return nil, err
	}
	if len(aggs) == 1 {
		aggs[0].NotExists = int64(summary.NotExists)
	}

	tr.Done()

	resp := &seqproxyapi.ComplexSearchResponse{
		Total:   int64(summary.Total),
		Docs:    docs,
		Aggs:    aggs,
		Explain: tracerSpanToExplainEntry(tr.ToSpan()),
		Error: &seqproxyapi.Error{
			Code: seqproxyapi.ErrorCode_ERROR_CODE_NO,
		},
	}
	if summary.Err != nil {
		resp.Error = &seqproxyapi.Error{
			Code:    mapProxyErrorCode(summary.Err),
			Message: summary.Err.Error(),
		}
		if !shouldHaveResponse(resp.Error.Code) {
			resp.Docs = nil
			resp.Aggs = nil
		}
	}

	return resp, nil
}

func readDocuments(storesStream query.RecordProducer) []*seqproxyapi.Document {
	var docs []*seqproxyapi.Document
	for r := storesStream.Next(); r != nil; r = storesStream.Next() {
		id := docIDCol.Val(r)
		docs = append(docs, &seqproxyapi.Document{
			Id:   id.String(),
			Time: timestamppb.New(id.MID.Time()),
			Data: docDataCol.RawData(r),
		})
	}
	return docs
}

func readAggregations(storesStream query.RecordProducer, out *query.Schema) []*seqproxyapi.Aggregation {
	keyCol := out.MustColumn[string]("token")
	valueCol := out.MustColumn[float64]("value")
	tsCol := query.OptionalColumn[uint64](out, "ts")
	quantilesCol := query.OptionalColumn[[]float64](out, "quantiles")
	notExistsCol := query.OptionalColumn[uint64](out, "not_exists")

	buckets := make([]*seqproxyapi.Aggregation_Bucket, 0)
	for r := storesStream.Next(); r != nil; r = storesStream.Next() {
		bucket := &seqproxyapi.Aggregation_Bucket{
			Key:   keyCol.Val(r),
			Value: valueCol.Val(r),
		}
		if tsCol != nil {
			if ts := tsCol.Val(r); ts != consts.DummyMID {
				bucket.Ts = timestamppb.New(seq.MID(ts).Time())
			}
		}
		if quantilesCol != nil {
			if quantiles := quantilesCol.Val(r); len(quantiles) > 0 {
				bucket.Quantiles = quantiles
			}
		}
		if notExistsCol != nil {
			bucket.NotExists = int64(notExistsCol.Val(r))
		}
		buckets = append(buckets, bucket)
	}
	return []*seqproxyapi.Aggregation{{Buckets: buckets}}
}

func shouldUseStreamSearch(useStreamSearch bool, req *seqproxyapi.ComplexSearchRequest) bool {
	if !useStreamSearch {
		return false
	}
	// TODO(cheb0) support converting limit complex search to stream search
	if hasAggLimit(req.Aggs) {
		return false
	}
	if hasMultiFieldAggs(req.Aggs) {
		return false
	}
	if hasMultiGroupAggs(req.Aggs) {
		return false
	}
	if (req.Hist != nil && req.Hist.Interval != "") || len(req.Aggs) > 1 {
		return false
	}
	return true
}

func hasMultiGroupAggs(aggs []*seqproxyapi.AggQuery) bool {
	for _, agg := range aggs {
		if len(agg.GroupByFields) > 1 {
			return true
		}
	}
	return false
}

func hasMultiFieldAggs(aggs []*seqproxyapi.AggQuery) bool {
	for _, agg := range aggs {
		if len(agg.Fields) > 0 {
			return true
		}
	}
	return false
}

func buildStreamSearchReqFromComplexSearchReq(
	req *seqproxyapi.ComplexSearchRequest,
) (*search.StreamSearchRequest, error) {
	if req.Query == nil {
		return nil, status.Error(codes.InvalidArgument, "search query must be provided")
	}
	if req.Query.From == nil || req.Query.To == nil {
		return nil, status.Error(codes.InvalidArgument, `search query "from" and "to" fields must be provided`)
	}
	if req.Query.From.AsTime().After(req.Query.To.AsTime()) {
		return nil, status.Error(codes.InvalidArgument, `"from" timestamp must not be after "to" timestamp`)
	}

	seqql, err := parser.ParseSeqQL(req.Query.Query, nil)
	if err != nil {
		return nil, fmt.Errorf("parse query: %w", err)
	}

	streamSearchReq := &search.StreamSearchRequest{
		Query:     req.Query.Query,
		From:      seq.TimeToMID(req.Query.From.AsTime()),
		To:        seq.TimeToMID(req.Query.To.AsTime()),
		Explain:   req.Query.Explain,
		WithTotal: req.WithTotal,
		OffsetId:  req.OffsetId,
		Order:     req.Order.MustDocsOrder(),
		Size:      int(req.Size),
		Offset:    int(req.Offset),
	}

	if req.OffsetId != "" && req.Offset != 0 {
		return nil, fmt.Errorf(`only one of "offset" and "offset_id" must be provided`)
	}
	if req.OffsetId != "" && len(req.Aggs) > 0 {
		return nil, fmt.Errorf("offset_id is not supported for aggregation requests")
	}

	// stream search serves either documents or a single agg.
	// shouldUseStreamSearch guarantees single agg and no histogram.
	if len(req.Aggs) == 1 {
		// Support legacy format in which field means groupBy.
		agg := req.Aggs[0]
		if agg.Func == seqproxyapi.AggFunc_AGG_FUNC_COUNT && agg.Field != "" {
			agg.GroupBy = agg.Field
			agg.Field = ""
		}

		aggQuery, err := convertAggsQuery(req.Aggs)
		if err != nil {
			return nil, err
		}
		streamSearchReq.Agg = &aggQuery[0]
		seqql.Pipes = append(seqql.Pipes, statsPipeFromProto(req.Aggs[0]))
	} else {
		if req.Size > 0 {
			seqql.Pipes = append(seqql.Pipes, &parser.PipeLimit{Limit: int(req.Size)})
		}
		// with offset_id pagination the offset pipe must not be applied on top of offsetId
		if req.Offset > 0 && req.OffsetId == "" {
			seqql.Pipes = append(seqql.Pipes, &parser.PipeOffset{Offset: int(req.Offset)})
		}
		seqql.Pipes = append(seqql.Pipes, &parser.PipeSort{Order: orderToPipeString(req.Order)})
	}

	// pipes order is important
	slices.SortFunc(seqql.Pipes, func(a, b parser.Pipe) int {
		return cmp.Compare(pipeOrder[a.Name()], pipeOrder[b.Name()])
	})

	// we need to modify query with pipes because stores extracts parameters from it.
	streamSearchReq.Query = seqql.SeqQLString()

	return streamSearchReq, nil
}

var pipeOrder = map[string]int{
	"stats":  0,
	"filter": 1,
	"fields": 2,
	"sort":   3,
	"limit":  4,
	"offset": 5,
}

func orderToPipeString(order seqproxyapi.Order) string {
	if order == seqproxyapi.Order_ORDER_ASC {
		return "asc"
	}
	return "desc"
}

func statsPipeFromProto(agg *seqproxyapi.AggQuery) *parser.PipeStats {
	statsAgg := parser.StatsAgg{
		Func:          agg.Func.MustAggFunc().String(),
		Field:         agg.Field,
		GroupBy:       agg.GroupBy,
		GroupByFields: agg.GroupByFields,
		Quantiles:     agg.Quantiles,
	}
	if agg.Interval != nil {
		statsAgg.Interval = *agg.Interval
	}
	return &parser.PipeStats{Agg: statsAgg}
}
