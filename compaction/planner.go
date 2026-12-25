package compaction

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"math/bits"
	"slices"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/fracmanager"
	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/util"
)

type Config struct {
	Enabled bool

	MergeTrigger    int
	MergeFanIn      int
	MergeFanOutSize uint64

	BucketLowerbound float64
	BucketUpperbound float64

	Workers      int
	TimeWindow   time.Duration
	TickInterval time.Duration
}

type fraction interface {
	Info() *frac.Info
}

type bin struct {
	epoch  uint64
	window time.Time
}

type task struct {
	bin        bin
	bucketSize string

	replacement *fracmanager.Replacement

	onComplete func(*sealed.PreloadedData, error)
}

type skipMaskEnqueuer interface {
	EnqueuePendingMasks(info *frac.Info)
}

type planner struct {
	cfg Config

	ctx    context.Context
	cancel func()

	wg sync.WaitGroup

	fm    *fracmanager.FracManager
	tasks chan task

	skipMasks skipMaskEnqueuer
}

// NewPlanner creates a new compaction planner.
// skipMasks is notified about every produced fraction that successfully
// replaced its sources.
func NewPlanner(
	ctx context.Context,
	fm *fracmanager.FracManager,
	cfg Config,
	skipMasks skipMaskEnqueuer,
) *planner {
	ctx, cancel := context.WithCancel(ctx)

	p := planner{
		cfg: cfg,

		ctx:    ctx,
		cancel: cancel,

		fm:    fm,
		tasks: make(chan task),

		skipMasks: skipMasks,
	}

	if cfg.Enabled {
		p.init()
		return &p
	}

	return &p
}

func (p *planner) init() {
	p.wg.Go(func() {
		t := time.NewTicker(p.cfg.TickInterval)

		for {
			select {
			case <-p.ctx.Done():
				close(p.tasks)
				return

			case <-t.C:
				task, ok := p.pick()
				if !ok {
					compactionSkipped.Inc()
					continue
				}

				select {
				case p.tasks <- task:
				case <-time.NewTimer(time.Second).C:
					task.replacement.Release()
					// If all executor workers are busy for some long period of time,
					// we want to drop the task because it might contain stale decision.
					compactionSkipped.Inc()
				}
			}
		}
	})
}

func (p *planner) stop() {
	if !p.cfg.Enabled {
		close(p.tasks)
	}

	p.cancel()
	p.wg.Wait()
}

func (p *planner) pick() (task, bool) {
	fractions := p.fm.SealedFractionsSnapshot()
	snapshot := make([]fraction, len(fractions))

	for i := range fractions {
		snapshot[i] = fractions[i]
	}

	bins := p.distribute(p.cfg.TimeWindow, snapshot)
	compactionBins.Set(float64(len(bins)))
	ordered := p.prioritize(bins)

	for _, b := range ordered {
		picked := strategySTCS{
			mergeTrigger:     p.cfg.MergeTrigger,
			mergeFanIn:       p.cfg.MergeFanIn,
			mergeFanOutSize:  p.cfg.MergeFanOutSize,
			bucketLowerbound: p.cfg.BucketLowerbound,
			bucketUpperbound: p.cfg.BucketUpperbound,
		}.Pick(bins[b])

		if len(picked.fracs) == 0 {
			// No candidates were found.
			continue
		}

		if slices.ContainsFunc(picked.fracs, func(f fraction) bool {
			return f.Info().Epoch != b.epoch
		}) {
			logger.Warn(
				"skip compaction task with mixed epochs",
				zap.Uint64("epoch", b.epoch),
			)
			continue
		}

		bucketSize := util.SizeStr(ceilPowerOfTwo(picked.sizeAvg))
		sourceNames := names(picked.fracs)

		replacement, err := p.fm.StartReplacement(sourceNames)
		if err != nil {
			if errors.Is(err, fracmanager.ErrReplacementClaimFailed) {
				logger.Debug(
					"fraction replacement claim failed",
					zap.Error(err),
					zap.Strings("sources", sourceNames),
				)
			} else {
				logger.Warn(
					"failed to start fraction replacement",
					zap.Error(err),
					zap.Strings("sources", sourceNames),
				)
			}
			continue
		}

		return task{
			bin:        b,
			bucketSize: bucketSize,

			replacement: replacement,

			onComplete: func(s *sealed.PreloadedData, err error) {
				if err != nil {
					compactionResultTotal.WithLabelValues(bucketSize, "error").Inc()

					logger.Error(
						"failed to compact fractions",
						zap.Error(err),
						zap.Strings("sources", sourceNames),
					)

					replacement.Release()
					return
				}

				if s == nil {
					logger.Info(
						"compaction did not produce fraction",
						zap.Strings("sources", sourceNames),
					)

					replacement.Release()
					return
				}

				produced := p.fm.NewSealedPreloaded(replacement.ProducedPath(), s)
				if err := replacement.Commit(produced); err != nil {
					compactionResultTotal.WithLabelValues(bucketSize, "error").Inc()
					logger.Error(
						"failed to commit fraction replacement",
						zap.Error(err),
						zap.Strings("sources", sourceNames),
					)
					replacement.Release()
					return
				}

				p.skipMasks.EnqueuePendingMasks(produced.Info())

				compactionResultTotal.WithLabelValues(bucketSize, "success").Inc()
			},
		}, true
	}

	return task{}, false
}

func (p *planner) distribute(window time.Duration, fracs []fraction) map[bin][]fraction {
	bins := make(map[bin][]fraction)

	for _, f := range fracs {
		// TODO(dkharms): Group by time-range fraction cover.
		//
		// Once we implement timestamp-binning, we need to group fractions into bins
		// not by creation time, but by time-range they cover.
		creation := time.UnixMilli(int64(f.Info().CreationTime))

		b := bin{
			epoch:  f.Info().Epoch,
			window: creation.Truncate(window),
		}

		bins[b] = append(bins[b], f)
	}

	return bins
}

func (p *planner) prioritize(bins map[bin][]fraction) []bin {
	ordered := slices.Collect(maps.Keys(bins))

	// Prioritize bins with the most fractions above target since they hurt search the most.
	// Older bins are preferred on ties since they have been sitting above target longer.
	slices.SortFunc(ordered, func(x, y bin) int {
		return cmp.Or(
			-cmp.Compare(len(bins[x]), len(bins[y])),
			-x.window.Compare(y.window),
			-cmp.Compare(x.epoch, y.epoch),
		)
	})

	return ordered
}

func names[T fraction, S ~[]T](fracs S) []string {
	fnames := make([]string, len(fracs))
	for i := range fracs {
		fnames[i] = fracs[i].Info().Name()
	}
	return fnames
}

func ceilPowerOfTwo(v uint64) uint64 {
	if v == 0 {
		return 1
	}
	return 1 << bits.Len64(v-1)
}
