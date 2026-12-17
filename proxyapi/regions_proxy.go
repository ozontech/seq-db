package proxyapi

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ozontech/seq-db/metric"
	"github.com/ozontech/seq-db/network/ratelimiter"
	"github.com/ozontech/seq-db/pkg/seqproxyapi/v1"
	"github.com/ozontech/seq-db/pkg/storeapi"
	"github.com/ozontech/seq-db/proxy/search"
)

func NewRegionsProxy(config APIConfig, clusters map[string]search.RemoteClusterConfig, maxConcurrent int, mp MappingProvider) (*Ingestor, error) {
	ctx, cancel := context.WithCancel(context.Background())
	conns := make([]*grpc.ClientConn, 0, len(clusters))
	closeClients := func() {
		cancel()
		for _, conn := range conns {
			_ = conn.Close()
		}
	}

	gateway, err := newGRPCGateway(ctx, config.GatewayAddr)
	if err != nil {
		closeClients()
		return nil, err
	}
	clients := make(map[string]storeapi.StoreApiClient, len(clusters))
	for alias, cluster := range clusters {
		for _, address := range cluster.Addresses {
			if _, ok := clients[address]; ok {
				continue
			}
			conn, err := newStoreConn(address)
			if err != nil {
				closeClients()
				return nil, fmt.Errorf("initialize remote cluster %q client: %w", alias, err)
			}
			conns = append(conns, conn)
			clients[address] = storeapi.NewStoreApiClient(conn)
		}
	}

	rl := ratelimiter.NewRateLimiter(config.QueryRateLimit, metric.RateLimiterSize.Set)
	api := &grpcSearch{
		config:          config,
		remote:          true,
		searcher:        search.NewRegionsIngestor(clusters, clients, maxConcurrent),
		mappingProvider: mp,
		rateLimiter:     rl,
	}
	bulk := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"code":"unsupported","message":"bulk is not supported in regions mode"}`))
	})
	return &Ingestor{
		Config:      IngestorConfig{API: config},
		httpServer:  newHTTPServer(newIngestorHandler(config.EsVersion, bulk, gateway)),
		grpcServer:  newGRPCServer(api),
		rateLimiter: rl,
		cancel:      closeClients,
	}, nil
}

func (r *proxySearchResponse) setRegionSources(regions []search.RegionStatus, strict bool) error {
	r.sources = make([]*seqproxyapi.SearchSource, len(regions))
	var failures []string
	var failed int
	code := codes.OK
	for i, region := range regions {
		source := &seqproxyapi.SearchSource{Alias: region.Alias, Status: "success"}
		r.sources[i] = source
		if region.Err == nil {
			continue
		}
		source.Status = "partial"
		if !region.Partial {
			source.Status = "failed"
			failed++
		}
		errCode := status.Code(region.Err)
		switch errCode {
		case codes.InvalidArgument, codes.ResourceExhausted, codes.FailedPrecondition:
			return status.Errorf(errCode, "remote cluster %q: %s", region.Alias, status.Convert(region.Err).Message())
		case codes.Unavailable:
			source.Code, source.Message = "unavailable", "store unavailable"
		case codes.DeadlineExceeded:
			source.Code, source.Message = "timeout", "store request timed out"
		default:
			errCode = codes.Internal
			source.Code, source.Message = "internal", "store request failed"
		}
		if code == codes.OK {
			code = errCode
		}
		failures = append(failures, region.Alias+": "+source.Message)
	}
	if len(failures) == 0 {
		return nil
	}
	message := strings.Join(failures, ", ")
	if strict || failed == len(regions) {
		return status.Error(code, message)
	}
	r.err = &seqproxyapi.Error{Code: seqproxyapi.ErrorCode_ERROR_CODE_PARTIAL_RESPONSE, Message: message}
	return nil
}
