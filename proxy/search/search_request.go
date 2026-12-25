package search

import (
	"github.com/ozontech/seq-db/pkg/storeapi"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/util"
)

type AggField struct {
	Field     string
	Func      seq.AggFunc
	Quantiles []float64
}

type AggQuery struct {
	Field         string
	GroupBy       string
	GroupByFields []string
	Func          seq.AggFunc
	Quantiles     []float64
	Interval      seq.MID
	Limit         uint32
	Order         seq.AggOrder
	OrderBy       uint32
	Fields        []AggField
}

func (q AggQuery) FieldArgs() []seq.AggFieldArg {
	args := make([]seq.AggFieldArg, len(q.Fields))
	for i, f := range q.Fields {
		args[i] = seq.AggFieldArg{Field: f.Field, Func: f.Func, Quantiles: f.Quantiles}
	}
	return args
}

func (q AggQuery) ValueColumns() []seq.AggValueColumns {
	if len(q.Fields) == 0 {
		return []seq.AggValueColumns{q.Func.RequiredValueColumns()}
	}
	columns, _ := seq.PlanAggValueSlots(q.FieldArgs())
	return columns
}

//nolint:revive // TODO: ***REMOVED***
type SearchRequest struct {
	Explain     bool
	Q           []byte
	Offset      int
	OffsetId    string
	Size        int
	Interval    seq.MID
	AggQ        []AggQuery
	From        seq.MID
	To          seq.MID
	WithTotal   bool
	ShouldFetch bool
	Order       seq.DocsOrder
	Downsample  uint32
}

func (sr *SearchRequest) GetAPISearchRequest() *storeapi.SearchRequest {
	return &storeapi.SearchRequest{
		Query:      util.ByteToStringUnsafe(sr.Q),
		From:       int64(seq.MIDToMillis(sr.From)),
		To:         int64(seq.MIDToMillis(sr.To)),
		Size:       int64(sr.Size),
		Offset:     int64(sr.Offset),
		Interval:   int64(seq.MIDToMillis(sr.Interval)),
		OffsetId:   sr.OffsetId,
		Aggs:       convertToAggsQuery(sr.AggQ),
		Explain:    sr.Explain,
		WithTotal:  sr.WithTotal,
		Order:      storeapi.MustProtoOrder(sr.Order),
		Downsample: sr.Downsample,
	}
}

func convertToAggsQuery(aggs []AggQuery) []*storeapi.AggQuery {
	buf := make([]storeapi.AggQuery, len(aggs))
	aggQ := make([]*storeapi.AggQuery, len(aggs))

	for i := range aggs {
		query := &aggs[i]
		groupBy := query.GroupBy
		groupByFields := query.GroupByFields
		field := query.Field

		if len(groupByFields) == 1 {
			groupByFields = nil
		}

		// Support legacy format in which field means groupBy.
		if query.Func == seq.AggFuncCount && query.Field != "" && len(query.GroupByFields) == 0 {
			groupBy = query.Field
			field = ""
		}

		buf[i].Field = field
		buf[i].GroupBy = groupBy
		buf[i].GroupByFields = groupByFields

		buf[i].Func = storeapi.AggFunc(query.Func)
		buf[i].Quantiles = query.Quantiles
		buf[i].Interval = int64(seq.MIDToMillis(query.Interval))
		buf[i].Limit = query.Limit
		buf[i].Order = storeapi.MustProtoAggOrder(query.Order)
		buf[i].OrderBy = query.OrderBy
		for _, f := range query.Fields {
			fieldBuf := storeapi.AggField{
				Field:     f.Field,
				Func:      storeapi.AggFunc(f.Func),
				Quantiles: f.Quantiles,
			}
			buf[i].Fields = append(buf[i].Fields, &fieldBuf)
		}

		aggQ[i] = &buf[i]
	}

	return aggQ
}
