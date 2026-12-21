package fracmanager

import (
	"time"

	"go.uber.org/zap"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/util"
)

type Config struct {
	DataDir string

	FracSize  uint64
	TotalSize uint64
	CacheSize uint64

	suspendThreshold uint64
	SealingQueueLen  uint64

	ReplayWorkers     int
	MaintenanceDelay  time.Duration
	CacheCleanupDelay time.Duration
	CacheGCDelay      time.Duration
	SealParams        frac.SealParams
	SortCacheSize     uint64 // size for docs cache for active fraction
	Fraction          frac.Config
	MinSealFracSize   uint64

	OffloadingEnabled         bool
	OffloadingQueueSize       uint64
	OffloadingRetention       time.Duration
	OffloadingRetryDelay      time.Duration
	RemoteRemoveRetryDelay    time.Duration
	OffloadingRemoteTotalSize uint64

	CompactionEnabled bool

	EpochEnabled      bool
	EpochPeriod       time.Duration
	EpochMaxFractions int
	// TODO(dkharms): Not a setting. Derive it from filter files on startup.
	EpochLowerBound uint64
}

func FillConfigWithDefault(config *Config) *Config {
	if config.MaintenanceDelay == 0 {
		config.MaintenanceDelay = consts.DefaultMaintenanceDelay
	}

	if config.CacheCleanupDelay == 0 {
		config.CacheCleanupDelay = consts.DefaultCacheCleanupDelay
	}
	if config.CacheGCDelay == 0 {
		config.CacheGCDelay = consts.DefaultCacheGCDelay
	}

	// Default zstd compression level, see: https://facebook.github.io/zstd/zstd_manual.html
	const zstdDefaultLevel = 3
	if config.SealParams.IDsZstdLevel == 0 {
		config.SealParams.IDsZstdLevel = zstdDefaultLevel
	}
	if config.SealParams.LIDsZstdLevel == 0 {
		config.SealParams.LIDsZstdLevel = zstdDefaultLevel
	}
	if config.SealParams.LIDBlockSize == 0 {
		config.SealParams.LIDBlockSize = consts.DefaultLIDBlockCap
	}
	if config.SealParams.TokenBlockSize == 0 {
		config.SealParams.TokenBlockSize = consts.RegularBlockSize
	}
	if config.SealParams.TokenListZstdLevel == 0 {
		config.SealParams.TokenListZstdLevel = zstdDefaultLevel
	}
	if config.SealParams.DocsPositionsZstdLevel == 0 {
		config.SealParams.DocsPositionsZstdLevel = zstdDefaultLevel
	}
	if config.SealParams.TokenTableZstdLevel == 0 {
		config.SealParams.TokenTableZstdLevel = zstdDefaultLevel
	}
	if config.SealParams.TokenFreqThresholdPercentage == 0 {
		config.SealParams.TokenFreqThresholdPercentage = consts.DefaultTokenFreqThresholdPercentage
	}
	if config.SealParams.LIDsBitmapThreshold == 0 {
		config.SealParams.LIDsBitmapThreshold = consts.DefaultLIDBlockCap
	}
	if config.ReplayWorkers == 0 {
		config.ReplayWorkers = consts.DefaultReplayWorkers
	}

	if config.Fraction.EnableSortDocs && config.Fraction.SortDocsField == "" {
		const (
			SdocsCacheSizeMultiplier = 8
			SdocsCacheSizeMaxRatio   = 0.8
		)

		if config.SortCacheSize > config.CacheSize {
			logger.Fatal("cache size misconfiguration",
				zap.Float64("total_cache_size_mb", util.SizeToUnit(config.CacheSize, "mb")),
				zap.Float64("sort_cache_size_mb", util.SizeToUnit(config.SortCacheSize, "mb")))
		}

		// Set defaults.
		if config.SortCacheSize == 0 {
			config.SortCacheSize = config.FracSize * SdocsCacheSizeMultiplier
			if config.SortCacheSize > config.CacheSize {
				config.SortCacheSize = uint64(float64(config.CacheSize) * 0.8)
			}
		}
	}

	return config
}

func (cfg *Config) SuspendThreshold() uint64 {
	if cfg.suspendThreshold == 0 {
		cfg.suspendThreshold = cfg.TotalSize
		cfg.suspendThreshold += cfg.TotalSize / 100 // small buffer
	}
	return cfg.suspendThreshold
}

func (cfg *Config) LocalSealedLimit() uint64 {
	if cfg.OffloadingQueueSize >= cfg.TotalSize {
		return 0
	}
	return cfg.TotalSize - cfg.OffloadingQueueSize
}
