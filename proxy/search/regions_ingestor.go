package search

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ozontech/seq-db/config"
	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/metric"
	"github.com/ozontech/seq-db/pkg/storeapi"
	"github.com/ozontech/seq-db/querytracer"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/util"
)

type RemoteClusterConfig struct {
	Addresses    []string
	ReadStrategy string
}

type RegionsIngestor struct {
	clusters      map[string]RemoteClusterConfig
	clients       map[string]storeapi.StoreApiClient
	maxConcurrent int
}

func NewRegionsIngestor(clusters map[string]RemoteClusterConfig, clients map[string]storeapi.StoreApiClient, maxConcurrent int) *RegionsIngestor {
	return &RegionsIngestor{clusters: clusters, clients: clients, maxConcurrent: maxConcurrent}
}

type RegionStatus struct {
	Alias   string
	Err     error
	Partial bool
	address string
}

func (ri *RegionsIngestor) validate(sr *SearchRequest) error {
	if sr.Size < 0 || sr.Offset < 0 || sr.Size > math.MaxInt-sr.Offset {
		return fmt.Errorf("%w: invalid size or offset", consts.ErrInvalidArgument)
	}
	if config.MaxRequestedDocuments > 0 && sr.Size > config.MaxRequestedDocuments {
		return fmt.Errorf("%w: size exceeds %d documents", consts.ErrInvalidArgument, config.MaxRequestedDocuments)
	}
	if sr.OffsetId != "" {
		if _, err := seq.FromString(sr.OffsetId); err != nil {
			return fmt.Errorf("%w: invalid offset_id", consts.ErrInvalidArgument)
		}
	}
	if len(sr.Clusters) == 0 {
		return fmt.Errorf("%w: select at least one remote cluster", consts.ErrInvalidArgument)
	}
	seen := make(map[string]bool, len(sr.Clusters))
	for _, alias := range sr.Clusters {
		if _, ok := ri.clusters[alias]; !ok {
			return fmt.Errorf("%w: unknown remote cluster %q", consts.ErrInvalidArgument, alias)
		}
		if seen[alias] {
			return fmt.Errorf("%w: duplicate remote cluster %q", consts.ErrInvalidArgument, alias)
		}
		seen[alias] = true
	}
	if len(sr.Clusters) > 1 && len(sr.AggQ) > 0 {
		return status.Error(codes.Unimplemented, "aggregations across remote clusters are not implemented")
	}
	return nil
}

func (ri *RegionsIngestor) Search(ctx context.Context, sr *SearchRequest, tr *querytracer.Tracer) (*seq.QPR, DocsIterator, *SearchStats, error) {
	stats := &SearchStats{
		Query:       string(sr.Q),
		From:        sr.From,
		To:          sr.To,
		HasHist:     sr.Interval > 0,
		HasAgg:      len(sr.AggQ) > 0,
		StorageTier: StorageTierNone,
	}
	if err := ri.validate(sr); err != nil {
		return nil, nil, stats, err
	}
	stats.Size = sr.Offset + sr.Size
	stats.Regions = make([]RegionStatus, len(sr.Clusters))
	start := time.Now()
	qpr, err := ri.searchClusters(ctx, sr, tr, stats.Regions)
	stats.TotalSearchDuration = time.Since(start)
	if err != nil {
		return nil, nil, stats, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, stats, err
	}

	qpr.IDs, _ = paginateIDs(qpr.IDs, sr.Offset, sr.Size)
	stats.FetchStart = time.Now()
	var docs DocsIterator = EmptyDocsStream{}
	var fetchErr error
	if sr.ShouldFetch && len(qpr.IDs) > 0 {
		metric.DocumentsRequested.Observe(float64(len(qpr.IDs)))
		docs, fetchErr = ri.fetch(ctx, sr, qpr, stats.Regions)
		if err := ctx.Err(); err != nil {
			return nil, nil, stats, err
		}
	}

	if fetchErr != nil || slices.ContainsFunc(stats.Regions, func(r RegionStatus) bool { return r.Err != nil }) {
		return qpr, docs, stats, consts.ErrPartialResponse
	}
	return qpr, docs, stats, nil
}

func (ri *RegionsIngestor) searchClusters(ctx context.Context, sr *SearchRequest, tr *querytracer.Tracer, regions []RegionStatus) (*seq.QPR, error) {
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(ri.maxConcurrent)
	var mu sync.Mutex
	merged := &seq.QPR{Histogram: make(map[seq.MID]uint64)}
	for i, alias := range sr.Clusters {
		child := tr.NewChild("region %s", alias)
		group.Go(func() error {
			defer child.Done()
			resp, address, err := ri.searchAddress(ctx, ri.clusters[alias], sr.GetAPISearchRequest(), child)
			regions[i] = RegionStatus{Alias: alias, address: address, Err: err}
			if err != nil {
				switch status.Code(err) {
				case codes.InvalidArgument, codes.ResourceExhausted, codes.FailedPrecondition:
					return status.Errorf(status.Code(err), "remote cluster %q: %s", alias, status.Convert(err).Message())
				}
				return nil
			}
			part := responseToQPR(resp, uint64(i), sr.Explain)
			if len(part.Errors) > 0 {
				regions[i].Partial = true
				regions[i].Err = errors.New(part.CombineErrors())
			}
			mu.Lock()
			defer mu.Unlock()
			merged.IDs = mergeRegionIDs(merged.IDs, part.IDs, sr.Offset+sr.Size, sr.Order)
			merged.Total += part.Total
			merged.Aggs = part.Aggs
			for bucket, count := range part.Histogram {
				merged.Histogram[bucket] += count
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	return merged, nil
}

func mergeRegionIDs(a, b seq.IDSources, limit int, order seq.DocsOrder) seq.IDSources {
	n := min(len(a)+len(b), limit)
	if len(a) == 0 {
		return b[:n]
	}
	if len(b) == 0 {
		return a[:n]
	}
	out := make(seq.IDSources, 0, n)
	for len(out) < n && len(a) > 0 && len(b) > 0 {
		first := seq.Less(a[0].ID, b[0].ID)
		if order.IsDesc() {
			first = !first
		}
		if a[0].ID == b[0].ID {
			first = a[0].Source < b[0].Source
		}
		if first {
			out = append(out, a[0])
			a = a[1:]
		} else {
			out = append(out, b[0])
			b = b[1:]
		}
	}
	out = append(out, a[:min(len(a), n-len(out))]...)
	return append(out, b[:n-len(out)]...)
}

func (ri *RegionsIngestor) searchAddress(ctx context.Context, cluster RemoteClusterConfig, req *storeapi.SearchRequest, tr *querytracer.Tracer) (*storeapi.SearchResponse, string, error) {
	var order []int
	if cluster.ReadStrategy == "random" {
		order = util.IdxShuffle(len(cluster.Addresses))
	} else {
		order = util.IdxFill(len(cluster.Addresses))
	}
	var lastErr error
	for _, i := range order {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		address := cluster.Addresses[i]
		tr.Printf("Making search request to %s", address)
		resp, err := searchBackend(ctx, ri.clients[address], req)
		if err != nil {
			if status.Code(err) != codes.Unavailable && status.Code(err) != codes.DeadlineExceeded {
				return nil, "", err
			}
			lastErr = err
			continue
		}
		if err := searchResponseError(resp.Code); err != nil {
			if errors.Is(err, consts.ErrIngestorQueryWantsOldData) {
				return nil, "", status.Error(codes.FailedPrecondition, "store does not cover the requested time range")
			}
			return nil, "", status.Error(codes.ResourceExhausted, err.Error())
		}
		if resp.Explain != nil {
			tr.AddChildWithSpan(explainEntryToTracerSpan(resp.Explain))
		}
		return resp, address, nil
	}
	return nil, "", lastErr
}

type regionDocs []StreamingDoc

func (d *regionDocs) Next() (StreamingDoc, error) {
	if len(*d) == 0 {
		return StreamingDoc{}, io.EOF
	}
	doc := (*d)[0]
	*d = (*d)[1:]
	return doc, nil
}

func (ri *RegionsIngestor) fetch(ctx context.Context, sr *SearchRequest, qpr *seq.QPR, regions []RegionStatus) (DocsIterator, error) {
	fields := tryParseFieldsFilter(string(sr.Q))
	positions := make(map[uint64][]int, min(len(qpr.IDs), len(regions)))
	for i, id := range qpr.IDs {
		positions[id.Source] = append(positions[id.Source], i)
	}
	docs := make(regionDocs, len(qpr.IDs))
	var group errgroup.Group
	group.SetLimit(ri.maxConcurrent)
	for source, indexes := range positions {
		group.Go(func() error {
			if sr.Order.IsReverse() {
				slices.Reverse(indexes)
			}
			ids := make(seq.IDSources, len(indexes))
			for j, idx := range indexes {
				ids[j] = qpr.IDs[idx]
			}
			address := regions[source].address
			req := makeFetchReq(ids, sr.Explain, true, fields)
			stream, err := fetchBackend(ctx, ri.clients[address], address, source, req, ids)
			if err == nil {
				err = readRegionDocs(stream, ids, indexes, docs)
			}
			if err != nil {
				metric.FetchErrors.Inc()
				regions[source].Partial = true
				regions[source].Err = fmt.Errorf("fetch: %w", err)
			}
			return err
		})
	}
	err := group.Wait()
	n := 0
	for i, doc := range docs {
		if !doc.Empty() {
			docs[n] = doc
			qpr.IDs[n] = qpr.IDs[i]
			n++
		}
	}
	docs = docs[:n]
	qpr.IDs = qpr.IDs[:n]
	metric.DocumentsFetched.Observe(float64(n))
	return &docs, err
}

func readRegionDocs(stream DocsIterator, ids seq.IDSources, indexes []int, docs regionDocs) error {
	var missing bool
	for i, id := range ids {
		doc, err := stream.Next()
		if err != nil {
			return err
		}
		if !id.Equal(doc.IDSource()) {
			return fmt.Errorf("unexpected document, expected %s", id.ID.String())
		}
		if doc.Empty() {
			missing = true
			continue
		}
		docs[indexes[i]] = doc
	}
	_, err := stream.Next()
	if errors.Is(err, io.EOF) {
		if missing {
			return errors.New("missing documents")
		}
		return nil
	}
	if err != nil {
		return err
	}
	return errors.New("unexpected extra document")
}
