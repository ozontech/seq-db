package proxyapi

import (
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ozontech/seq-db/pkg/seqproxyapi/v1"
	"github.com/ozontech/seq-db/pkg/storeapi"
	"github.com/ozontech/seq-db/proxy/search"
	"github.com/ozontech/seq-db/proxy/search/mock"
	apimock "github.com/ozontech/seq-db/proxyapi/mock"
)

func TestRegionsPartialResponse(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	a, b := mock.NewMockStoreApiClient(ctrl), mock.NewMockStoreApiClient(ctrl)
	a.EXPECT().Search(gomock.Any(), gomock.Any(), gomock.Any()).Return(&storeapi.SearchResponse{Total: 7}, nil).Times(2)
	b.EXPECT().Search(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.Unavailable, "internal address")).Times(3)
	rl := apimock.NewMockRateLimiter(ctrl)
	rl.EXPECT().Account("message:*").Return(true).Times(3)
	api := &grpcSearch{
		config:      APIConfig{SearchTimeout: time.Second},
		remote:      true,
		rateLimiter: rl,
		searcher: search.NewRegionsIngestor(map[string]search.RemoteClusterConfig{
			"z22":  {Addresses: []string{"a"}},
			"z504": {Addresses: []string{"b"}},
		}, map[string]storeapi.StoreApiClient{"a": a, "b": b}, 1),
	}
	req := &seqproxyapi.SearchRequest{
		Query:    &seqproxyapi.SearchQuery{Query: "message:*", From: timestamppb.New(time.Unix(1, 0)), To: timestamppb.New(time.Unix(2, 0))},
		Clusters: []string{"z22", "z504"}, Size: 1, WithTotal: true,
	}
	strict := metadata.NewIncomingContext(t.Context(), metadata.Pairs("fail-partial-response", "true"))
	partial := metadata.NewIncomingContext(t.Context(), metadata.Pairs("fail-partial-response", "false"))
	_, err := api.Search(strict, req)
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.ErrorContains(t, err, "z504")
	require.NotContains(t, err.Error(), "internal address")

	resp, err := api.Search(partial, req)
	require.NoError(t, err)
	require.True(t, resp.PartialResponse)
	require.Equal(t, int64(7), resp.Total)
	require.Len(t, resp.Sources, 2)
	require.Equal(t, "success", resp.Sources[0].Status)
	require.Equal(t, "failed", resp.Sources[1].Status)
	require.Equal(t, "unavailable", resp.Sources[1].Code)

	req.Clusters = []string{"z504"}
	_, err = api.Search(partial, req)
	require.Equal(t, codes.Unavailable, status.Code(err))
}
