package storeapi

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ozontech/seq-db/asyncsearcher"
	"github.com/ozontech/seq-db/config"
	"github.com/ozontech/seq-db/frac/processor"
	"github.com/ozontech/seq-db/pkg/storeapi"
	"github.com/ozontech/seq-db/seq"
)

func (g *GrpcV1) StartAsyncSearch(
	_ context.Context,
	r *storeapi.StartAsyncSearchRequest,
) (*storeapi.StartAsyncSearchResponse, error) {
	aggs, err := aggQueriesFromProto(r.Aggs)
	if err != nil {
		return nil, err
	}

	limit := 0
	if r.WithDocs {
		limit = int(r.Size)
	}

	params := processor.SearchParams{
		AST:          nil, // Parse AST later.
		AggQ:         aggs,
		HistInterval: uint64(r.HistogramInterval),
		From:         seq.MillisToMID(uint64(r.From)),
		To:           seq.MillisToMID(uint64(r.To)),
		Limit:        limit,
		WithTotal:    r.WithDocs, // return total if docs needed
		Order:        seq.DocsOrderDesc,
	}

	req := asyncsearcher.AsyncSearchRequest{
		ID:        r.SearchId,
		Query:     r.Query,
		Params:    params,
		Retention: r.Retention.AsDuration(),
		WithDocs:  r.WithDocs,
	}
	if err := g.asyncSearcher.StartSearch(req, g.fracManager); err != nil {
		return nil, err
	}

	return &storeapi.StartAsyncSearchResponse{}, nil
}

func (g *GrpcV1) FetchAsyncSearchResult(
	ctx context.Context,
	r *storeapi.FetchAsyncSearchResultRequest,
) (*storeapi.FetchAsyncSearchResultResponse, error) {
	fr, exists := g.asyncSearcher.FetchSearchResult(ctx, asyncsearcher.FetchSearchResultRequest{
		ID:    r.SearchId,
		Limit: int(r.Size + r.Offset),
		Order: r.Order.MustDocsOrder(),
	})
	if !exists {
		return nil, status.Error(codes.NotFound, "search not found")
	}

	proxyProtocol := proxyProtocolFromContext(ctx)
	if proxyProtocol >= config.ProxyProtocolVersion2 {
		fr.QPR.ToCompressed()
	}

	resp := buildSearchResponseVersion(&fr.QPR, proxyProtocol)

	errs := make([]string, 0, len(fr.QPR.Errors))
	for _, e := range fr.QPR.Errors {
		errs = append(errs, e.ErrStr)
	}
	resp.Errors = errs

	var canceledAt *timestamppb.Timestamp
	if !fr.CanceledAt.IsZero() {
		canceledAt = timestamppb.New(fr.CanceledAt)
	}
	var doneAt *timestamppb.Timestamp
	if !fr.DoneAt.IsZero() {
		doneAt = timestamppb.New(fr.DoneAt)
	}

	return &storeapi.FetchAsyncSearchResultResponse{
		Status:            storeapi.MustProtoAsyncSearchStatus(fr.Status),
		Response:          resp,
		StartedAt:         timestamppb.New(fr.StartedAt),
		ExpiresAt:         timestamppb.New(fr.ExpiresAt),
		CanceledAt:        canceledAt,
		DoneAt:            doneAt,
		FracsDone:         uint64(fr.IntervalsDone),    // TODO: deprecated
		FracsQueue:        uint64(fr.IntervalsInQueue), // TODO: deprecated
		IntervalsDone:     uint64(fr.IntervalsDone),
		IntervalsInQueue:  uint64(fr.IntervalsInQueue),
		DiskUsage:         uint64(fr.DiskUsage),
		Aggs:              convertAggQueriesToProto(fr.AggQueries),
		HistogramInterval: int64(fr.HistInterval),
		Query:             fr.Query,
		From:              timestamppb.New(fr.From.Time()),
		To:                timestamppb.New(fr.To.Time()),
		Retention:         durationpb.New(fr.Retention),
		WithDocs:          fr.WithDocs,
		Size:              fr.Size,
	}, nil
}

func (g *GrpcV1) CancelAsyncSearch(
	_ context.Context,
	r *storeapi.CancelAsyncSearchRequest,
) (*storeapi.CancelAsyncSearchResponse, error) {
	g.asyncSearcher.CancelSearch(r.SearchId)
	return &storeapi.CancelAsyncSearchResponse{}, nil
}

func (g *GrpcV1) DeleteAsyncSearch(
	_ context.Context,
	r *storeapi.DeleteAsyncSearchRequest,
) (*storeapi.DeleteAsyncSearchResponse, error) {
	g.asyncSearcher.DeleteSearch(r.SearchId)
	return &storeapi.DeleteAsyncSearchResponse{}, nil
}

func (g *GrpcV1) GetAsyncSearchesList(
	_ context.Context,
	r *storeapi.GetAsyncSearchesListRequest,
) (*storeapi.GetAsyncSearchesListResponse, error) {
	var searchStatus *asyncsearcher.AsyncSearchStatus
	if r.Status != nil {
		s := r.Status.MustAsyncSearchStatus()
		searchStatus = &s
	}

	searches := g.asyncSearcher.GetAsyncSearchesList(asyncsearcher.GetAsyncSearchesListRequest{
		Status: searchStatus,
		IDs:    r.Ids,
	})

	return &storeapi.GetAsyncSearchesListResponse{
		Searches: convertAsyncSearchesToProto(searches),
	}, nil
}

func convertAggQueriesToProto(query []processor.AggQuery) []*storeapi.AggQuery {
	var res []*storeapi.AggQuery
	for i := range query {
		q := &query[i]
		pq := &storeapi.AggQuery{
			Func:      storeapi.MustProtoAggFunc(q.Func),
			Quantiles: q.Quantiles,
			Limit:     q.Limit,
			Order:     storeapi.MustProtoAggOrder(q.Order),
			OrderBy:   q.OrderBy,
		}
		if q.Field != nil {
			pq.Field = q.Field.Field
		}
		if q.GroupBy != nil {
			pq.GroupBy = q.GroupBy.Field
		}
		for _, groupBy := range q.GroupByFields {
			pq.GroupByFields = append(pq.GroupByFields, groupBy.Field)
		}
		if q.Interval != 0 {
			pq.Interval = q.Interval
		}
		for _, f := range q.Fields {
			field := ""
			if f.Field != nil {
				field = f.Field.Field
			}
			pq.Fields = append(pq.Fields, &storeapi.AggField{
				Field:     field,
				Func:      storeapi.MustProtoAggFunc(f.Func),
				Quantiles: f.Quantiles,
			})
		}
		res = append(res, pq)
	}
	return res
}

func convertAsyncSearchesToProto(in []*asyncsearcher.AsyncSearchesListItem) []*storeapi.AsyncSearchesListItem {
	res := make([]*storeapi.AsyncSearchesListItem, 0, len(in))

	for _, s := range in {
		var canceledAt *timestamppb.Timestamp
		if !s.CanceledAt.IsZero() {
			canceledAt = timestamppb.New(s.CanceledAt)
		}
		var doneAt *timestamppb.Timestamp
		if !s.DoneAt.IsZero() {
			doneAt = timestamppb.New(s.DoneAt)
		}

		res = append(res, &storeapi.AsyncSearchesListItem{
			SearchId:          s.ID,
			Status:            storeapi.MustProtoAsyncSearchStatus(s.Status),
			StartedAt:         timestamppb.New(s.StartedAt),
			ExpiresAt:         timestamppb.New(s.ExpiresAt),
			CanceledAt:        canceledAt,
			DoneAt:            doneAt,
			FracsDone:         uint64(s.IntervalsDone),    // TODO: deprecated
			FracsQueue:        uint64(s.IntervalsInQueue), // TODO: deprecated
			IntervalsDone:     uint64(s.IntervalsDone),
			IntervalsInQueue:  uint64(s.IntervalsInQueue),
			DiskUsage:         uint64(s.DiskUsage),
			Aggs:              convertAggQueriesToProto(s.AggQueries),
			HistogramInterval: int64(s.HistInterval),
			Query:             s.Query,
			From:              timestamppb.New(s.From.Time()),
			To:                timestamppb.New(s.To.Time()),
			Retention:         durationpb.New(s.Retention),
			WithDocs:          s.WithDocs,
			Size:              s.Size,
			Error:             s.Error,
		})
	}

	return res
}
