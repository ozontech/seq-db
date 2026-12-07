package skipindex

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/fracmanager"
	"github.com/ozontech/seq-db/logger"
)

type epochState uint8

const (
	epochReady epochState = iota
	epochBuilt
	epochSkipped
)

type epochIndex struct {
	state epochState
	size  uint64
}

type Builder struct {
	cfg Config

	ctx    context.Context
	cancel func()

	wg sync.WaitGroup

	fm       fractionSource
	epochs   map[uint64]epochIndex
	registry *registry
}

func NewBuilder(
	ctx context.Context,
	fm *fracmanager.FracManager,
	cfg Config,
) (*Builder, error) {
	return newBuilder(ctx, fracManagerSource{FracManager: fm}, cfg)
}

func newBuilder(ctx context.Context, fm fractionSource, cfg Config) (*Builder, error) {
	ctx, cancel := context.WithCancel(ctx)

	b := Builder{
		cfg: cfg,

		ctx:    ctx,
		cancel: cancel,

		fm:       fm,
		epochs:   make(map[uint64]epochIndex),
		registry: newRegistry(),
	}

	if cfg.Enabled {
		if err := b.load(); err != nil {
			cancel()
			b.registry.removeAll()
			return nil, err
		}
		b.init()
	}

	return &b, nil
}

func (b *Builder) Skipper() fracmanager.Skipper {
	return b.registry
}

func (b *Builder) init() {
	b.wg.Go(func() {
		t := time.NewTicker(b.cfg.TickInterval)
		defer t.Stop()

		for {
			select {
			case <-b.ctx.Done():
				return

			case now := <-t.C:
				b.tick(now)
			}
		}
	})
}

func (b *Builder) Stop() {
	b.cancel()
	b.wg.Wait()
	b.registry.removeAll()
}

func (b *Builder) tick(now time.Time) {
	closed := b.closedEpochs()
	b.evict(closed, now)

	for _, epoch := range b.ready(closed, now) {
		if b.ctx.Err() != nil {
			return
		}

		if !b.fits(epoch) {
			continue
		}

		b.buildEpoch(epoch)
		b.evict(closed, now)
	}

	b.updateMetrics()
}

func (b *Builder) closedEpochs() map[uint64]uint64 {
	bound := b.fm.OldestOpenEpoch()

	epochs := b.fm.Epochs()
	maps.DeleteFunc(epochs, func(epoch, _ uint64) bool {
		// If epoch is zero then epochs are disabled.
		return epoch == 0 || epoch >= bound
	})

	return epochs
}

func (b *Builder) evict(closed map[uint64]uint64, now time.Time) {
	epochs := slices.Sorted(maps.Keys(b.epochs))
	slices.Reverse(epochs)

	var usage uint64
	for _, epoch := range epochs {
		info := b.epochs[epoch]
		created, exists := closed[epoch]

		switch {
		case !exists:
			b.forget(epoch, info)

		case info.state != epochBuilt:
			continue

		case b.expired(created, now):
			b.skip(epoch, "retention")

		case b.cfg.TotalSize != 0 && usage+info.size > b.cfg.TotalSize:
			b.skip(epoch, "size")

		default:
			usage += info.size
		}
	}
}

// forget removes the skip-index of an epoch that has no fractions left.
func (b *Builder) forget(epoch uint64, info epochIndex) {
	if info.state == epochBuilt {
		b.registry.remove(epoch)
		removeFile(b.epochPath(epoch))
		evictedTotal.WithLabelValues("empty").Inc()
	}
	delete(b.epochs, epoch)
}

// skip removes the skip-index of an epoch and prevents
// builder from trying to build it again.
func (b *Builder) skip(epoch uint64, reason string) {
	b.registry.remove(epoch)
	removeFile(b.epochPath(epoch))
	b.epochs[epoch] = epochIndex{state: epochSkipped}
	evictedTotal.WithLabelValues(reason).Inc()
}

func (b *Builder) ready(closed map[uint64]uint64, now time.Time) []uint64 {
	var ready []uint64
	for epoch, created := range closed {
		if b.epochs[epoch].state != epochReady || b.expired(created, now) {
			continue
		}

		if age(created, now) >= b.cfg.BuildDelay {
			ready = append(ready, epoch)
		}
	}

	slices.Sort(ready)
	slices.Reverse(ready)

	return ready
}

func (b *Builder) fits(epoch uint64) bool {
	if b.cfg.TotalSize == 0 {
		return true
	}

	usage, count, oldest := b.usage()
	if count > 0 && epoch > oldest {
		return true
	}

	return count == 0 || usage+usage/count <= b.cfg.TotalSize
}

func (b *Builder) buildEpoch(epoch uint64) {
	sources, release, ok := b.fm.AcquireEpoch(epoch)
	defer release()

	if !ok || len(sources) == 0 {
		// NOTE(dkharms): Epoch might contain remote fractions
		// or have no fractions left so we skip it.
		b.epochs[epoch] = epochIndex{state: epochSkipped}
		return
	}

	var (
		size int64
		err  error
	)

	start := time.Now()
	size, err = b.build(epoch, sources)
	duration := time.Since(start)
	buildDurationSeconds.Observe(duration.Seconds())

	if err == nil {
		err = b.publish(epoch)
	}

	if err != nil {
		buildResultTotal.WithLabelValues("error").Inc()
		logger.Warn(
			"failed to build skip index",
			zap.Uint64("epoch", epoch),
			zap.Error(err),
		)
		return
	}

	b.epochs[epoch] = epochIndex{state: epochBuilt, size: uint64(size)}
	buildResultTotal.WithLabelValues("success").Inc()

	logger.Info(
		"built skip index",
		zap.Uint64("epoch", epoch),
		zap.Int("fractions", len(sources)),
		zap.Int64("bytes", size),
		zap.Duration("duration", duration),
	)
}

func (b *Builder) updateMetrics() {
	usage, count, _ := b.usage()
	diskUsageBytes.Set(float64(usage))
	indexes.Set(float64(count))
}

func (b *Builder) usage() (uint64, uint64, uint64) {
	var (
		usage  uint64
		count  uint64
		oldest uint64
	)

	for epoch, index := range b.epochs {
		if index.state != epochBuilt {
			continue
		}

		if count == 0 || epoch < oldest {
			oldest = epoch
		}

		usage += index.size
		count++
	}

	return usage, count, oldest
}

func (b *Builder) expired(created uint64, now time.Time) bool {
	return b.cfg.Retention > 0 && age(created, now) > b.cfg.Retention
}

func (b *Builder) load() error {
	if err := os.MkdirAll(b.cfg.DataDir, 0o755); err != nil {
		return err
	}

	entries, err := os.ReadDir(b.cfg.DataDir)
	if err != nil {
		return err
	}

	for _, entry := range entries {
		name := entry.Name()
		path := filepath.Join(b.cfg.DataDir, name)

		if strings.HasSuffix(name, consts.SkipIndexTmpFileSuffix) {
			removeFile(path)
			continue
		}

		epoch, ok := parseEpoch(name)
		if !ok {
			continue
		}

		if err := b.loadEpoch(epoch, path); err != nil {
			return err
		}
	}

	return nil
}

func (b *Builder) publish(epoch uint64) error {
	path := b.epochPath(epoch)

	index, err := Open(path)
	if err != nil {
		removeFile(path)
		return err
	}

	b.registry.publish(index)
	return nil
}

func (b *Builder) loadEpoch(epoch uint64, path string) error {
	index, err := Open(path)
	if err != nil {
		return err
	}

	if index.Epoch() != epoch {
		index.Close()
		return fmt.Errorf(
			"%w: header epoch %d differs from filename %q",
			errInvalidFile, index.Epoch(), path,
		)
	}

	b.epochs[epoch] = epochIndex{state: epochBuilt, size: index.Size()}
	b.registry.publish(index)

	return nil
}

func (b *Builder) epochBasePath(epoch uint64) string {
	name := epochFilePrefix + strconv.FormatUint(epoch, 10)
	return filepath.Join(b.cfg.DataDir, name)
}

func (b *Builder) epochPath(epoch uint64) string {
	return b.epochBasePath(epoch) + consts.SkipIndexFileSuffix
}

func LastEpoch(dir string) (uint64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil && !os.IsNotExist(err) {
		return 0, err
	}

	var last uint64
	for _, entry := range entries {
		if epoch, ok := parseEpoch(entry.Name()); ok {
			last = max(last, epoch)
		}
	}

	return last, nil
}

func parseEpoch(name string) (uint64, bool) {
	name, ok := strings.CutPrefix(name, epochFilePrefix)
	if !ok {
		return 0, false
	}

	name, ok = strings.CutSuffix(name, consts.SkipIndexFileSuffix)
	if !ok {
		return 0, false
	}

	epoch, err := strconv.ParseUint(name, 10, 64)
	if err != nil || epoch == 0 {
		return 0, false
	}

	return epoch, true
}

func age(created uint64, now time.Time) time.Duration {
	return now.Sub(time.UnixMilli(int64(created)))
}

func removeFile(path string) {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		logger.Warn(
			"failed to remove skip index",
			zap.String("path", path),
			zap.Error(err),
		)
	}
}
