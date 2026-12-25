package processor

import (
	"fmt"

	"go.uber.org/zap/zapcore"

	"github.com/ozontech/seq-db/parser"
	"github.com/ozontech/seq-db/seq"
)

type AggField struct {
	Field     *parser.Literal
	Func      seq.AggFunc
	Quantiles []float64
}

type AggQuery struct {
	Field         *parser.Literal
	GroupBy       *parser.Literal
	GroupByFields []*parser.Literal
	Func          seq.AggFunc
	Quantiles     []float64
	Interval      int64
	Limit         uint32
	Order         seq.AggOrder
	OrderBy       uint32
	Fields        []AggField
}

func (q AggQuery) AllGroupByFields() []*parser.Literal {
	if len(q.GroupByFields) == 0 {
		if q.GroupBy == nil {
			return nil
		}
		return []*parser.Literal{q.GroupBy}
	}
	return q.GroupByFields
}

func (q AggQuery) ValueColumns() []seq.AggValueColumns {
	if len(q.Fields) == 0 {
		return []seq.AggValueColumns{q.Func.RequiredValueColumns()}
	}
	columns, _ := seq.PlanAggValueSlots(q.FieldArgs())
	return columns
}

func (q AggQuery) FieldArgs() []seq.AggFieldArg {
	args := make([]seq.AggFieldArg, len(q.Fields))
	for i, f := range q.Fields {
		field := ""
		if f.Field != nil {
			field = f.Field.Field
		}
		args[i] = seq.AggFieldArg{Field: field, Func: f.Func, Quantiles: f.Quantiles}
	}
	return args
}

func (q AggQuery) MarshalLogObject(enc zapcore.ObjectEncoder) error {
	if q.Field != nil {
		enc.AddString("field", q.Field.Field)
	}
	if q.GroupBy != nil {
		enc.AddString("groupBy", q.GroupBy.Field)
	}
	for i, groupBy := range q.GroupByFields {
		enc.AddString(fmt.Sprintf("groupBy_%d", i), groupBy.Field)
	}
	enc.AddString("func", q.Func.String())
	if len(q.Quantiles) != 0 {
		enc.AddInt("quantiles_count", len(q.Quantiles))
	}
	if q.Interval != 0 {
		enc.AddInt64("interval", q.Interval)
	}
	for i, f := range q.Fields {
		field := ""
		if f.Field != nil {
			field = f.Field.Field
		}
		enc.AddString(fmt.Sprintf("field_%d", i), field)
		enc.AddString(fmt.Sprintf("field_%d_func", i), f.Func.String())
	}
	if q.Limit != 0 {
		enc.AddUint32("limit", q.Limit)
		enc.AddUint32("order_by", q.OrderBy)
	}
	return nil
}

type SearchParams struct {
	AST *parser.ASTNode `json:"-"`

	AggQ         []AggQuery
	HistInterval uint64

	From     seq.MID
	To       seq.MID
	OffsetId seq.ID
	Limit    int

	WithTotal bool
	Order     seq.DocsOrder

	Downsample uint32
}

func (p SearchParams) MarshalLogObject(enc zapcore.ObjectEncoder) error {
	if p.AST != nil {
		enc.AddString("request", p.AST.SeqQLString())
	}
	enc.AddString("type", p.Type())
	if p.HistInterval != 0 {
		enc.AddUint64("hist_interval", p.HistInterval)
	}
	enc.AddString("from", p.From.String())
	enc.AddString("to", p.To.String())
	enc.AddUint64("range_seconds", seq.MIDToSeconds(p.To)-seq.MIDToSeconds(p.From))
	if uint64(p.OffsetId.MID) != 0 {
		enc.AddString("offset_id", p.OffsetId.String())
	}
	if p.Limit != 0 {
		enc.AddInt("limit", p.Limit)
	}
	enc.AddBool("with_total", p.WithTotal)
	enc.AddString("order", p.Order.String())
	for i := range p.AggQ {
		err := enc.AddObject(fmt.Sprintf("agg_%d", i), p.AggQ[i])
		if err != nil {
			return err
		}
	}
	if p.Downsample > 1 {
		enc.AddUint32("Downsample", p.Downsample)
	}
	return nil
}

func (p *SearchParams) HasHist() bool {
	return p.HistInterval > 0
}

func (p *SearchParams) HasAgg() bool {
	return len(p.AggQ) > 0
}

func (p *SearchParams) IsScanAllRequest() bool {
	return p.WithTotal || p.HasAgg() || p.HasHist()
}

func (p *SearchParams) Type() string {
	if p.HasAgg() {
		return "agg"
	} else if p.HasHist() {
		return "hist"
	}

	return "reg"
}
