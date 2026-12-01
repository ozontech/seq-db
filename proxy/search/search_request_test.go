package search

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/pkg/storeapi"
	"github.com/ozontech/seq-db/seq"
)

func TestGetAPISearchRequestDoesNotSendAggLimit(t *testing.T) {
	request := &SearchRequest{
		AggQ: []AggQuery{{
			GroupBy: "service",
			Func:    seq.AggFuncCount,
			Limit:   2,
			Order:   seq.AggOrderAsc,
		}},
	}

	apiRequest := request.GetAPISearchRequest()

	require.Len(t, apiRequest.Aggs, 1)
	require.Zero(t, apiRequest.Aggs[0].Limit)
	require.Equal(t, storeapi.AggOrder_AGG_ORDER_DESC, apiRequest.Aggs[0].Order)
}
