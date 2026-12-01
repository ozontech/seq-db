package proxyapi

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ozontech/seq-db/pkg/seqproxyapi/v1"
)

func (g *grpcV1) GetAggregation(
	ctx context.Context, req *seqproxyapi.GetAggregationRequest,
) (_ *seqproxyapi.GetAggregationResponse, retErr error) {
	ctx, cancel := context.WithTimeout(ctx, g.config.SearchTimeout)
	defer cancel()

	if req.Aggs == nil {
		return nil, status.Error(codes.InvalidArgument, "agg query must be provided")
	}
	if hasAggLimit(req.Aggs) {
		return nil, status.Error(codes.InvalidArgument, "aggregation limit is supported only by ComplexSearch")
	}

	proxyReq := &seqproxyapi.ComplexSearchRequest{
		Query: req.Query,
		Aggs:  req.Aggs,
	}

	if len(req.Aggs) == 1 && shouldUseStreamSearch(g.config.UseStreamSearch, proxyReq) {
		cResp, err := g.useStreamSearch(ctx, proxyReq, nil)
		if err != nil {
			return nil, err
		}
		return &seqproxyapi.GetAggregationResponse{
			Aggs:  cResp.Aggs,
			Total: cResp.Total,
			Error: cResp.Error,
		}, nil
	}

	sResp, obs, err := g.doSearch(ctx, proxyReq, false, true, nil)
	defer func() { obs.finish("GetAggregation", retErr) }()
	if err != nil {
		return nil, err
	}
	if sResp.err != nil && sResp.err.Code == seqproxyapi.ErrorCode_ERROR_CODE_PARTIAL_RESPONSE && shouldFailPartialResponse(ctx) {
		return nil, status.Error(codes.Internal, "partial response: not all shards returned results")
	}
	if sResp.err != nil && !shouldHaveResponse(sResp.err.Code) {
		return &seqproxyapi.GetAggregationResponse{Error: sResp.err}, nil
	}

	allAggregations := sResp.qpr.Aggregate(aggregationArgsFromProto(req.Aggs))

	resp := &seqproxyapi.GetAggregationResponse{
		Aggs:  makeProtoAggregation(allAggregations),
		Total: int64(sResp.qpr.Total),
		Error: &seqproxyapi.Error{
			Code: seqproxyapi.ErrorCode_ERROR_CODE_NO,
		},
	}

	if sResp.err != nil {
		resp.Error = sResp.err
		resp.PartialResponse = sResp.err.Code == seqproxyapi.ErrorCode_ERROR_CODE_PARTIAL_RESPONSE
	}

	return resp, nil
}
