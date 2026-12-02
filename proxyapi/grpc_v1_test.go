package proxyapi

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/pkg/seqproxyapi/v1"
	"github.com/ozontech/seq-db/proxy/search"
	"github.com/ozontech/seq-db/seq"
)

func TestConvertAggsQueryTopK(t *testing.T) {
	aggs, err := convertAggsQuery([]*seqproxyapi.AggQuery{{
		GroupBy: "service",
		Func:    seqproxyapi.AggFunc_AGG_FUNC_COUNT,
		Limit:   2,
		Order:   seqproxyapi.AggOrder_AGG_ORDER_ASC,
	}})

	require.NoError(t, err)
	require.Equal(t, []search.AggQuery{{
		GroupBy: "service",
		Func:    seq.AggFuncCount,
		Limit:   2,
		Order:   seq.AggOrderAsc,
	}}, aggs)
}

func TestShouldUseStreamSearchWithAggLimit(t *testing.T) {
	request := &seqproxyapi.ComplexSearchRequest{
		Aggs: []*seqproxyapi.AggQuery{{Limit: 1}},
	}

	require.False(t, shouldUseStreamSearch(true, request))
}

func TestMakeProtoRequestAggregationsLimit(t *testing.T) {
	aggs := makeProtoRequestAggregations([]search.AggQuery{{
		Field:   "request_size",
		GroupBy: "service",
		Func:    seq.AggFuncSum,
		Limit:   5,
		Order:   seq.AggOrderAsc,
	}})

	require.Equal(t, []*seqproxyapi.AggQuery{{
		Field:   "request_size",
		GroupBy: "service",
		Func:    seqproxyapi.AggFunc_AGG_FUNC_SUM,
		Limit:   5,
		Order:   seqproxyapi.AggOrder_AGG_ORDER_ASC,
	}}, aggs)
}
