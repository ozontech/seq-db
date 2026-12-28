package fracmanager

import (
	"cmp"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/ozontech/seq-db/cache"
	"github.com/ozontech/seq-db/config"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/frac/sealed/lids"
	"github.com/ozontech/seq-db/frac/sealed/seqids"
	"github.com/ozontech/seq-db/frac/sealed/token"
	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/util"
)

const (
	midsName       = "mids"
	lidsName       = "lids"
	paramsName     = "params"
	ridsName       = "rids"
	indexName      = "index"
	tokensName     = "tokens"
	tokenTableName = "token_table"
	exprTIDsName   = "expr_tids"
	docsName       = "docblock"
)

type cleanerConf struct {
	layers []string
	weight int
}

func cleanerConfig(weights config.CacheWeights) []cleanerConf {
	defaults := config.DefaultCacheWeights()
	return []cleanerConf{
		{layers: []string{indexName}, weight: cmp.Or(weights.Index, defaults.Index)},
		{layers: []string{midsName, ridsName, paramsName}, weight: cmp.Or(weights.MIDsRIDsParams, defaults.MIDsRIDsParams)},
		{layers: []string{tokenTableName}, weight: cmp.Or(weights.TokenTable, defaults.TokenTable)},
		{layers: []string{exprTIDsName}, weight: cmp.Or(weights.ExprTIDs, defaults.ExprTIDs)},
		{layers: []string{tokensName}, weight: cmp.Or(weights.Tokens, defaults.Tokens)},
		{layers: []string{lidsName}, weight: cmp.Or(weights.LIDs, defaults.LIDs)},
		{layers: []string{docsName}, weight: cmp.Or(weights.DocBlock, defaults.DocBlock)},
	}
}

type CacheMaintainer struct {
	trace         *cache.Trace
	layers        map[string]layer
	cleaners      []*cache.Cleaner
	cleanerLabels []string
}

type layer struct {
	metrics *cache.Metrics
	cleaner *cache.Cleaner
}

func createCleaners(cfg []cleanerConf, totalSize uint64, metrics *CacheMaintainerMetrics) ([]*cache.Cleaner, []string) {
	labels := make([]string, len(cfg))
	cleaners := make([]*cache.Cleaner, len(cfg))

	s := float64(totalSize) * 0.9 // reserve 10% for spikes

	var totalWeight float64
	for _, item := range cfg {
		totalWeight += float64(item.weight)
	}

	for i, cfgItem := range cfg {
		sizeLimit := uint64(s * float64(cfgItem.weight) / totalWeight)
		if totalSize > 0 {
			sizeLimit = max(sizeLimit, 1)
		}
		labels[i] = strings.Join(cfgItem.layers, "-")
		cleaners[i] = cache.NewCleaner(sizeLimit, metrics.GetCleanerMetrics(labels[i]))
	}

	return cleaners, labels
}

func cleanersToLayers(cfg []cleanerConf, cleaners []*cache.Cleaner, metrics *CacheMaintainerMetrics) map[string]layer {
	res := map[string]layer{}
	for i, c := range cfg {
		for _, l := range c.layers {
			var m *cache.Metrics
			if metrics != nil {
				m = metrics.GetLayerMetrics(l)
			}
			res[l] = layer{
				metrics: m,
				cleaner: cleaners[i],
			}
		}
	}
	return res
}

func NewCacheMaintainer(totalCacheSize uint64, metrics *CacheMaintainerMetrics) *CacheMaintainer {
	return newCacheMaintainer(totalCacheSize, config.CacheWeights{}, metrics)
}

func newCacheMaintainer(totalCacheSize uint64, weights config.CacheWeights, metrics *CacheMaintainerMetrics) *CacheMaintainer {
	cfg := cleanerConfig(weights)
	cleaners, labels := createCleaners(cfg, totalCacheSize, metrics)
	return &CacheMaintainer{
		cleanerLabels: labels,
		cleaners:      cleaners,
		layers:        cleanersToLayers(cfg, cleaners, metrics),
	}
}

func newCache[V any](cm *CacheMaintainer, layerName string) *cache.ConcurrentCache[V] {
	c := cm.layers[layerName]
	bucket := cache.NewConcurrentCache[V](c.cleaner, c.metrics)
	if cm.trace != nil {
		bucket.SetTrace(cm.trace, layerName)
	}
	return bucket
}

func (cm *CacheMaintainer) CreateDocBlockCache() *cache.ConcurrentCache[[]byte] {
	return newCache[[]byte](cm, docsName)
}

func (cm *CacheMaintainer) CreateIndexCache() *sealed.IndexCache {
	return &sealed.IndexCache{
		LegacyRegistry: newCache[[]byte](cm, indexName),

		// Each index file gets its own registry cache (they all use key=1 internally).
		TokenRegistry:   newCache[[]byte](cm, indexName),
		OffsetsRegistry: newCache[[]byte](cm, indexName),
		IDRegistry:      newCache[[]byte](cm, indexName),
		LIDRegistry:     newCache[[]byte](cm, indexName),

		MIDs:   newCache[[]byte](cm, midsName),
		RIDs:   newCache[seqids.BlockRIDs](cm, ridsName),
		Params: newCache[seqids.BlockParams](cm, paramsName),

		Tokens:     newCache[*token.Block](cm, tokensName),
		TokenTable: newCache[token.Table](cm, tokenTableName),

		LIDs: newCache[*lids.Block](cm, lidsName),

		ExprTIDs: newCache[sealed.ExprTIDs](cm, exprTIDsName),
	}
}

func (cm *CacheMaintainer) RunCleanLoop(done <-chan struct{}, cleanupInterval, gcInterval time.Duration) {
	runs := 0
	gcRunsCount := int(gcInterval / cleanupInterval)

	util.RunEvery(done, cleanupInterval, func() {
		runs++
		cm.rotate()
		cm.cleanup()

		if runs >= gcRunsCount {
			runs = 0
			cm.garbageCollection()
		}
	})
}

func (cm *CacheMaintainer) rotate() {
	for _, cleaner := range cm.cleaners {
		cleaner.Rotate()
	}
}

func (cm *CacheMaintainer) cleanup() {
	for i, cleaner := range cm.cleaners {
		start := time.Now()
		stat := &cache.CleanStat{}
		if cleaner.Cleanup(stat) {
			stop := time.Now()
			logger.Info("cache cleaner old generations cleaned up",
				zap.String("name", cm.cleanerLabels[i]),
				util.ZapUint64AsSizeStr("from_size", stat.TotalSize),
				util.ZapUint64AsSizeStr("to_size", cleaner.SizeLimit()),
				util.ZapUint64AsSizeStr("size_to_clean", stat.SizeToClean),
				util.ZapUint64AsSizeStr("released", stat.BytesReleased),
				zap.Int("buckets_cleaned", stat.BucketsCleaned),
				zap.Int("buckets_total", stat.BucketsTotal),
				zap.Int("gen_cleaned", stat.GensCleaned),
				zap.Int("gen_total", stat.GensTotal),
				util.ZapDurationWithPrec("age_s", time.Duration(stop.UnixNano()-stat.OldestGenTime), "s", 2),
				util.ZapDurationWithPrec("took_ms", stop.Sub(start), "ms", 2),
			)
		}
	}
}

func (cm *CacheMaintainer) garbageCollection() {
	for i, cleaner := range cm.cleaners {
		if cleaned := cleaner.CleanEmptyGenerations(); cleaned > 0 {
			logger.Info("cache cleaner empty generations cleaned",
				zap.String("name", cm.cleanerLabels[i]),
				zap.Int("generations_deleted", cleaned),
			)
		}

		if released := cleaner.ReleaseBuckets(); released > 0 {
			logger.Info("cache cleaner buckets released",
				zap.String("name", cm.cleanerLabels[i]),
				zap.Int("buckets_deleted", released),
			)
		}
	}
}

// Reset is used in tests only
func (cm *CacheMaintainer) Reset() {
	for _, cleaner := range cm.cleaners {
		cleaner.Reset()
	}
}
