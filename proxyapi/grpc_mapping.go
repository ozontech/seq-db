package proxyapi

import (
	"context"

	"github.com/ozontech/seq-db/pkg/seqproxyapi/v1"
)

func (g *grpcSearch) Mapping(_ context.Context, _ *seqproxyapi.MappingRequest) (*seqproxyapi.MappingResponse, error) {
	mapping := g.mappingProvider.GetRawMapping().GetRawMappingBytes()
	return &seqproxyapi.MappingResponse{Data: mapping}, nil
}
