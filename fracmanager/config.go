package fracmanager

import (
	"time"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
)

type Config struct {
	DataDir string

	FracSize                 uint64
	TotalSize                uint64
	CacheSize                uint64
	SkipMaskHeadersCacheSize uint64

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

	if config.SkipMaskHeadersCacheSize == 0 {
		config.SkipMaskHeadersCacheSize = defaultSkipMaskHeadersCacheSize
	}

	if config.Fraction.EnableSortDocs && config.SortCacheSize == 0 {
		const SdocsCacheSizeMultiplier = 8
		config.SortCacheSize = config.FracSize * SdocsCacheSizeMultiplier
	}

	// The threshold is derived here, before background workers start: the
	// maintenance reads it concurrently with the copying of the config.
	config.suspendThreshold = calcSuspendThreshold(config)

	return config
}

func (cfg *Config) SuspendThreshold() uint64 {
	if cfg.suspendThreshold == 0 {
		cfg.suspendThreshold = calcSuspendThreshold(cfg)
	}
	return cfg.suspendThreshold
}

func calcSuspendThreshold(cfg *Config) uint64 {
	threshold := cfg.TotalSize
	threshold += cfg.TotalSize / 100 // small buffer
	if cfg.OffloadingEnabled {
		threshold += cfg.OffloadingQueueSize // offloading queue size
	}
	return threshold
}
