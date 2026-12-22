package search

import (
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/pkg/storeapi"
	"github.com/ozontech/seq-db/proxy/search/mock"
	"github.com/ozontech/seq-db/seq"
)

func TestRegionsValidateSelection(t *testing.T) {
	t.Parallel()
	ri := NewRegionsIngestor(map[string]RemoteClusterConfig{"z22": {}, "z504": {}}, nil, 1)
	for _, clusters := range [][]string{nil, {"unknown"}, {"z22", "z22"}} {
		_, _, _, err := ri.Search(t.Context(), &SearchRequest{Clusters: clusters}, nil)
		require.ErrorIs(t, err, consts.ErrInvalidArgument)
	}

	req := &SearchRequest{Clusters: []string{"z22", "z504"}, AggQ: []AggQuery{{Field: "zone"}}}
	_, _, _, err := ri.Search(t.Context(), req, nil)
	require.Equal(t, codes.Unimplemented, status.Code(err))
}

func TestRegionsSearch(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	a, b := mock.NewMockStoreApiClient(ctrl), mock.NewMockStoreApiClient(ctrl)
	ri := NewRegionsIngestor(map[string]RemoteClusterConfig{
		"z22":  {Addresses: []string{"a"}},
		"z504": {Addresses: []string{"b"}},
	}, map[string]storeapi.StoreApiClient{"a": a, "b": b}, 2)
	reply := func(first, second uint64) *storeapi.SearchResponse {
		return &storeapi.SearchResponse{
			Total: 2, Histogram: map[uint64]uint64{1: 2},
			IdSources: []*storeapi.SearchResponse_IdWithHint{
				{Id: &storeapi.SearchResponse_Id{Mid: first}},
				{Id: &storeapi.SearchResponse_Id{Mid: second}},
			},
		}
	}
	a.EXPECT().Search(gomock.Any(), gomock.Any(), gomock.Any()).Return(reply(4, 2), nil)
	b.EXPECT().Search(gomock.Any(), gomock.Any(), gomock.Any()).Return(reply(3, 1), nil)

	qpr, _, _, err := ri.Search(t.Context(), &SearchRequest{
		Clusters: []string{"z22", "z504"}, Offset: 1, Size: 2, WithTotal: true, Interval: seq.MillisToMID(1),
	}, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(4), qpr.Total)
	require.Equal(t, uint64(4), qpr.Histogram[seq.MillisToMID(1)])
	require.Equal(t, seq.IDSources{
		{ID: seq.ID{MID: seq.MillisToMID(3)}, Source: 1},
		{ID: seq.ID{MID: seq.MillisToMID(2)}, Source: 0},
	}, qpr.IDs)
}

func TestRegionsFetchUsesSearchAddress(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	a, b := mock.NewMockStoreApiClient(ctrl), mock.NewMockStoreApiClient(ctrl)
	ri := NewRegionsIngestor(map[string]RemoteClusterConfig{
		"z22": {Addresses: []string{"a", "b"}, ReadStrategy: "first_available"},
	}, map[string]storeapi.StoreApiClient{"a": a, "b": b}, 1)
	down := status.Error(codes.Unavailable, "unavailable")
	a.EXPECT().Search(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, down)
	b.EXPECT().Search(gomock.Any(), gomock.Any(), gomock.Any()).Return(&storeapi.SearchResponse{
		Total: 1, IdSources: []*storeapi.SearchResponse_IdWithHint{{Id: &storeapi.SearchResponse_Id{Mid: 1}, Hint: "fraction"}},
	}, nil)
	id := (seq.ID{MID: seq.MillisToMID(1)}).String()
	b.EXPECT().Fetch(gomock.Any(), &storeapi.FetchRequest{
		Ids: []string{id}, IdsWithHints: []*storeapi.IdWithHint{{Id: id, Hint: "fraction"}},
		NoSkipMasks: true, FieldsFilter: &storeapi.FetchRequest_FieldsFilter{},
	}, gomock.Any()).Return(nil, down)

	qpr, docs, stats, err := ri.Search(t.Context(), &SearchRequest{
		Q: []byte("message:*"), Clusters: []string{"z22"}, Size: 1, ShouldFetch: true,
	}, nil)
	require.ErrorIs(t, err, consts.ErrPartialResponse)
	require.True(t, stats.Regions[0].Partial)
	require.Equal(t, codes.Unavailable, status.Code(stats.Regions[0].Err))
	require.Empty(t, qpr.IDs)
	require.Empty(t, ReadAll(docs))
}

func TestRegionsStopAfterEmptyResultOrQueryError(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	a, b := mock.NewMockStoreApiClient(ctrl), mock.NewMockStoreApiClient(ctrl)
	ri := NewRegionsIngestor(map[string]RemoteClusterConfig{
		"z22": {Addresses: []string{"a", "b"}},
	}, map[string]storeapi.StoreApiClient{"a": a, "b": b}, 1)
	a.EXPECT().Search(gomock.Any(), gomock.Any(), gomock.Any()).Return(&storeapi.SearchResponse{}, nil)
	a.EXPECT().Search(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.InvalidArgument, "bad query"))
	req := &SearchRequest{Clusters: []string{"z22"}, Size: 1}
	_, _, _, err := ri.Search(t.Context(), req, nil)
	require.NoError(t, err)
	_, _, _, err = ri.Search(t.Context(), req, nil)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}
