package fracmanager

import (
	"strings"
	"time"

	"github.com/alecthomas/units"
	"go.uber.org/zap"

	"github.com/ozontech/seq-db/cache"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/frac/sealed/lids"
	"github.com/ozontech/seq-db/frac/sealed/seqids"
	"github.com/ozontech/seq-db/frac/sealed/token"
	"github.com/ozontech/seq-db/frac/skipmask"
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

	skipMaskHeadersName = "skipmask_headers"
	skipMaskLIDsName    = "skipmask_lids"

	defaultSkipMaskHeadersCacheSize = uint64(units.MiB * 64)
)

type cleanerConf struct {
	layers    []string
	sizeLimit uint64 // either fixed size
	weight    uint64 // or relative size
}

func cleanerConfig(skipMaskHeadersCacheSize uint64) []cleanerConf {
	return []cleanerConf{
		{
			layers: []string{indexName},
			weight: 3,
		},
		{
			layers: []string{midsName, ridsName, paramsName},
			weight: 8,
		},
		{
			layers: []string{tokenTableName},
			weight: 8,
		},
		{
			layers: []string{exprTIDsName},
			weight: 3,
		},
		{
			layers: []string{tokensName},
			weight: 36,
		},
		{
			layers: []string{lidsName},
			weight: 37,
		},
		{
			layers: []string{docsName},
			weight: 8,
		},
		{
			layers:    []string{skipMaskHeadersName},
			sizeLimit: skipMaskHeadersCacheSize,
		},
		{
			layers: []string{skipMaskLIDsName},
			weight: 1,
		},
	}
}

type CacheMaintainer struct {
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

	totalWeights := 0
	for i := range cfg {
		s -= float64(cfg[i].sizeLimit)
		totalWeights += int(cfg[i].weight)
	}

	for i, cfgItem := range cfg {
		sizeLimit := cfgItem.sizeLimit
		if sizeLimit == 0 {
			sizeLimit = uint64(s * float64(cfgItem.weight) / float64(totalWeights))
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

func NewCacheMaintainer(totalCacheSize, skipMaskHeadersCacheSize uint64, metrics *CacheMaintainerMetrics) *CacheMaintainer {
	config := cleanerConfig(skipMaskHeadersCacheSize)
	cleaners, labels := createCleaners(config, totalCacheSize, metrics)
	return &CacheMaintainer{
		cleanerLabels: labels,
		cleaners:      cleaners,
		layers:        cleanersToLayers(config, cleaners, metrics),
	}
}

func newCache[V any](cm *CacheMaintainer, layerName string) *cache.ConcurrentCache[V] {
	c := cm.layers[layerName]
	return cache.NewConcurrentCache[V](c.cleaner, c.metrics)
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

		SkipMaskHeaders: newCache[[]skipmask.BlockHeader](cm, skipMaskHeadersName),
		SkipMaskLIDs:    newCache[[]uint32](cm, skipMaskLIDsName),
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
