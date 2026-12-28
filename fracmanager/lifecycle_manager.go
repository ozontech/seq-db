package fracmanager

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/util"
)

// lifecycleManager manages the complete lifecycle of fractions.
// It handles rotation, sealing, offloading, and cleanup operations.
// Created once, it coordinates all fraction state transitions.
type lifecycleManager struct {
	infoCache *fracInfoCache    // fraction metadata cache
	provider  *fractionProvider // provider for fraction operations
	flags     *StateManager     // storage state flags
	registry  *fractionRegistry // fraction state registry
	cleaner   *remoteCleaner
	tasks     *TaskManager // Background offloading tasks
	breaker   *offloadBreaker

	remoteOverflowed bool

	sealingWg sync.WaitGroup // todo: get rid after removing SealAll in tests
}

func newLifecycleManager(
	infoCache *fracInfoCache,
	provider *fractionProvider,
	flags *StateManager,
	registry *fractionRegistry,
	cleaner *remoteCleaner,
) *lifecycleManager {
	return &lifecycleManager{
		infoCache: infoCache,
		provider:  provider,
		flags:     flags,
		registry:  registry,
		cleaner:   cleaner,
		tasks:     NewTaskManager(),
		breaker:   newOffloadBreaker(),
	}
}

// Maintain performs periodic lifecycle management tasks.
// It coordinates rotation, offloading, cleanup based on configuration.
func (lc *lifecycleManager) Maintain(ctx context.Context, cfg *Config, wg *sync.WaitGroup) {
	lc.registry.suspendIfOverCapacity(cfg.SealingQueueLen, cfg.SuspendThreshold(), lc.isRemoteOverflowed())

	currentEpoch.Set(float64(lc.registry.rollEpoch(time.Now())))
	lc.rotate(cfg.FracSize, wg)
	if cfg.OffloadingEnabled {
		lc.offloadLocal(ctx, cfg.LocalSealedLimit(), cfg.OffloadingRetryDelay, wg)
		if cfg.OffloadingQueueSize > 0 {
			lc.removeOverflowedOffloads(cfg.OffloadingQueueSize, wg)
		}
		lc.cleanRemote(cfg.OffloadingRetention, cfg.OffloadingRemoteTotalSize)
	} else {
		lc.cleanLocal(cfg.TotalSize, wg)
	}
	lc.updateOldestMetric()
	lc.SyncInfoCache()
}

func (lc *lifecycleManager) isRemoteOverflowed() bool {
	size := lc.cleaner.Size()
	if size >= maxPendingRemotes {
		lc.remoteOverflowed = true
	} else if size*2 <= maxPendingRemotes {
		lc.remoteOverflowed = false
	}
	return lc.remoteOverflowed
}

// SyncInfoCache synchronizes the info cache with disk state.
func (lc *lifecycleManager) SyncInfoCache() {
	if err := lc.infoCache.SyncWithDisk(); err != nil {
		logger.Error("can't sync info-cache", zap.Error(err))
	}
}

// rotate checks if active fraction needs rotation based on size limit.
// Creates new active fraction and starts sealing the previous one.
func (lc *lifecycleManager) rotate(maxSize uint64, wg *sync.WaitGroup) {
	a, waitBeforeSealing, err := lc.registry.rotateIfFull(maxSize, lc.provider)
	if err != nil {
		logger.Fatal("active fraction rotation error", zap.Error(err))
	}
	if a == nil {
		return
	}

	wg.Add(1)
	lc.sealingWg.Add(1)
	go func() {
		defer wg.Done()
		defer lc.sealingWg.Done()

		waitBeforeSealing()
		s, err := lc.provider.Seal(a.Active)
		if err != nil {
			logger.Fatal("sealing error", zap.Error(err))
		}

		lc.infoCache.Add(s.Info())
		lc.registry.promoteToSealed(a, s)
		a.Destroy()
	}()
}

// offloadLocal starts offloading of local fractions to remote storage.
// Selects fractions based on disk space usage and retention policy.
func (lc *lifecycleManager) offloadLocal(ctx context.Context, sizeLimit uint64, retryDelay time.Duration, wg *sync.WaitGroup) {
	toOffload, err := lc.registry.evictLocalForOffload(sizeLimit)
	if err != nil {
		logger.Fatal("error releasing old fractions:", zap.Error(err))
	}
	for _, s := range toOffload {
		wg.Add(1)
		_, err := lc.tasks.Run(s.BaseFileName, ctx, func(ctx context.Context) {
			defer wg.Done()

			r := lc.offloadWithRetry(ctx, s.Sealed, retryDelay)

			lc.registry.promoteToRemote(s, r)

			if r == nil {
				lc.infoCache.Remove(s.Info().Name())
				logger.Info("do not offload local fraction",
					zap.String("name", s.Info().Name()),
					zap.Time("created", time.UnixMilli(int64(s.Info().CreationTime))))
				return
			}

			logger.Info("offload local fraction",
				zap.String("name", r.Info().Name()),
				zap.Time("created", time.UnixMilli(int64(r.Info().CreationTime))))

			// free up local resources
			s.Destroy()
			maintenanceTruncateTotal.Add(1)
			logger.Info("remove local fraction",
				zap.String("name", s.Info().Name()),
				zap.String("reason", "offloaded to remote storage"),
				zap.Time("created", time.UnixMilli(int64(s.Info().CreationTime))))
		})
		if err != nil {
			panic(err) // we do not expect error here
		}
	}
}

var errOffloadBreakerOpen = errors.New("offload circuit breaker is open")

// OffloadWithRetry attempts to offload a fraction with retries until success or cancellation.
// Returns the remote fraction instance and a boolean indicating whether offloading was not canceled.
func (lc *lifecycleManager) offloadWithRetry(ctx context.Context, s *sealed.Sealed, retryDelay time.Duration) *sealed.Remote {
	start := time.Now()
	for i := 0; ; i++ {
		r, err := lc.tryOffload(ctx, s)
		if err == nil {
			return r
		}

		if errors.Is(err, errOffloadBreakerOpen) {
			logger.Debug(
				"offload attempt skipped by circuit breaker",
				zap.String("name", s.BaseFileName),
				zap.Duration("offloading_time", time.Since(start)),
				zap.Int("attempts", i),
			)
		} else {
			logger.Warn(
				"fail to offload fraction",
				zap.String("name", s.BaseFileName),
				zap.Duration("offloading_time", time.Since(start)),
				zap.Int("attempts", i),
				zap.Error(err),
			)
		}

		select {
		case <-ctx.Done():
			logger.Info(
				"fraction offloading was stopped",
				zap.String("name", s.BaseFileName),
				zap.Duration("offloading_time", time.Since(start)),
				zap.Int("attempts", i),
				zap.Error(ctx.Err()),
			)
			return nil
		case <-time.After(retryDelay):
			// Wait before next retry attempt
		}
	}
}

// tryOffload performs a single offload attempt and records metrics.
// Measures offloading duration and tracks success/failure statistics.
func (lc *lifecycleManager) tryOffload(ctx context.Context, s *sealed.Sealed) (*sealed.Remote, error) {
	if !lc.breaker.allowAttempt() {
		offloadingBreakerSkipped.Inc()
		return nil, errOffloadBreakerOpen
	}

	now := time.Now()
	r, err := lc.provider.Offload(ctx, s)
	offloadingDuration := time.Since(now).Seconds()

	if err != nil {
		offloadingTotal.WithLabelValues("failure").Inc()
		offloadingDurationSeconds.Observe(float64(offloadingDuration))
		lc.breaker.recordFailure()
		return nil, err
	}

	offloadingTotal.WithLabelValues("success").Inc()
	offloadingDurationSeconds.Observe(float64(offloadingDuration))
	lc.breaker.recordSuccess()

	return r, nil
}

// cleanRemote deletes outdated remote fractions based on retention policy.
func (lc *lifecycleManager) cleanRemote(retention time.Duration, sizeLimitS3 uint64) {
	toDelete := lc.registry.evictRemote(retention, sizeLimitS3)

	if len(toDelete) > 0 && !lc.flags.IsCapacityExceeded() {
		if err := lc.flags.setCapacityExceeded(true); err != nil {
			logger.Fatal("can't set capacity_exceeded flag", zap.Error(err))
		}
	}

	for _, remote := range toDelete {
		lc.cleaner.Add(remote)
	}
}

// cleanLocal deletes outdated local fractions when offloading is disabled.
func (lc *lifecycleManager) cleanLocal(sizeLimit uint64, wg *sync.WaitGroup) {
	toDelete, err := lc.registry.evictLocalForDelete(sizeLimit)
	if err != nil {
		logger.Fatal("error releasing old fractions:", zap.Error(err))
	}

	if len(toDelete) > 0 && !lc.flags.IsCapacityExceeded() {
		if err := lc.flags.setCapacityExceeded(true); err != nil {
			logger.Fatal("can't set capacity_exceeded flag", zap.Error(err))
		}
	}

	wg.Add(len(toDelete))
	for _, frac := range toDelete {
		go func() {
			defer wg.Done()
			info := frac.Info()
			lc.infoCache.Remove(info.Name())
			frac.Destroy()
			maintenanceTruncateTotal.Add(1)
			logger.Info("remove local fraction",
				zap.String("name", info.Name()),
				zap.String("reason", "occupied space limit exceeded"),
				zap.Time("created", time.UnixMilli(int64(info.CreationTime))))
		}()
	}
}

// updateOldestMetric updates the prometheus metric with oldest fraction timestamp.
func (lc *lifecycleManager) updateOldestMetric() {
	oldestFracTime.WithLabelValues("remote").Set((time.Duration(lc.registry.oldestTotal()) * time.Millisecond).Seconds())
	oldestFracTime.WithLabelValues("local").Set((time.Duration(lc.registry.oldestLocal()) * time.Millisecond).Seconds())
}

// removeOverflowedOffloads removes fractions from offloading queue that exceed size limit
// Stops ongoing offloading tasks and cleans up both local and remote resources.
func (lc *lifecycleManager) removeOverflowedOffloads(sizeLimit uint64, wg *sync.WaitGroup) {
	selected := lc.registry.selectOverflowedOffloads(sizeLimit)
	for _, s := range selected {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Cancel the offloading task - this operation may take significant time
			// hence executed in a separate goroutine to avoid blocking
			lc.tasks.Cancel(s.BaseFileName)
			s.Destroy()
			maintenanceTruncateTotal.Add(1)
			logger.Warn("remove local fraction",
				zap.String("name", s.Info().Name()),
				zap.String("reason", "offloading queue size exceeded"),
				zap.Time("created", time.UnixMilli(int64(s.Info().CreationTime))),
				util.ZapUint64AsSizeStr("size", s.Info().FullSize()))
		}()
	}
}
