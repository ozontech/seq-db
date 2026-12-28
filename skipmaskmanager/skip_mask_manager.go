package skipmaskmanager

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/processor"
	"github.com/ozontech/seq-db/fracmanager"
	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/seq"
)

const (
	defaultRetryDelay = time.Second
	maxRetryDelay     = time.Minute
)

type MappingProvider interface {
	GetMapping() seq.Mapping
}

type skipMaskCommitter interface {
	AcquireFractionByDataID(dataID string) (_ frac.Fraction, release func(), _ error)
	CommitSkipMask(dataID, maskID string, candidate []seq.LID) error
}

// Config holds configuration parameters for SkipMaskManager.
type Config struct {
	Workers int // Number of concurrent workers for processing
}

// SkipMaskManager calculates skip masks for sealed fractions and commits them
// as new fraction versions.
//
// Skip masks are organized by query parameters (query string, from/to MID range).
// On start the manager builds a queue of fraction and skip mask pairs that still
// have to be calculated and processes it with a pool of workers.
type SkipMaskManager struct {
	ctx       context.Context
	ctxCancel context.CancelFunc

	workers   int
	skipMasks map[string]*SkipMask
	mp        MappingProvider
	committer skipMaskCommitter

	backoff func(attempt int) time.Duration
	now     func() time.Time

	mu      sync.Mutex
	pending map[maskTask]maskTaskState
	running int
	busy    map[string]struct{}
	wake    chan struct{}

	wg sync.WaitGroup
}

type maskTask struct {
	dataID string
	maskID string
}

type maskTaskState struct {
	attempts int
	nextAt   time.Time
}

// New creates a new SkipMaskManager with the given configuration.
// If Workers is not set (0), it defaults to GOMAXPROCS.
func New(
	ctx context.Context,
	cfg Config,
	params []SkipMaskParams,
	mp MappingProvider,
) (*SkipMaskManager, error) {
	workers := cfg.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}

	skipMasksMap := make(map[string]*SkipMask, len(params))
	for i, p := range params {
		sm, err := newSkipMask(p)
		if err != nil {
			return nil, fmt.Errorf("skip mask %d (%s): %w", i, p.String(), err)
		}
		if _, ok := skipMasksMap[sm.MaskID()]; ok {
			return nil, fmt.Errorf("skip mask %d (%s) duplicates another skip mask", i, p.String())
		}
		skipMasksMap[sm.MaskID()] = sm
	}

	fmCtx, ctxCancel := context.WithCancel(ctx)

	return &SkipMaskManager{
		ctx:       fmCtx,
		ctxCancel: ctxCancel,
		workers:   workers,
		skipMasks: skipMasksMap,
		mp:        mp,
		backoff:   defaultBackoff,
		now:       time.Now,
		pending:   make(map[maskTask]maskTaskState),
		busy:      make(map[string]struct{}),
		wake:      make(chan struct{}, 1),
	}, nil
}

// Start initializes and starts the skip mask manager.
// It performs the following steps:
//   - Parses the query of each skip mask
//   - Builds the processing queue for all fractions that intersect with skip masks
//   - Begins asynchronous processing of the queue
//
// This method must be called before using the manager.
func (smm *SkipMaskManager) Start(committer skipMaskCommitter, fractions []frac.Fraction) error {
	mapping := smm.mp.GetMapping()
	for _, sm := range smm.skipMasks {
		if err := sm.parseAST(mapping); err != nil {
			return fmt.Errorf("skip mask %s: %w", sm.params.String(), err)
		}
	}

	smm.committer = committer
	stored.Set(float64(len(smm.skipMasks)))

	infos := make([]*frac.Info, 0, len(fractions))
	for _, f := range fractions {
		infos = append(infos, f.Info())
	}
	smm.enqueue(smm.loadPendingTasks(infos))

	return nil
}

func (smm *SkipMaskManager) EnqueuePendingMasks(info *frac.Info) {
	smm.enqueue(smm.loadPendingTasks([]*frac.Info{info}))
}

// Stop gracefully stops the skip mask manager.
// It cancels the context, waits for all background goroutines to complete,
// and logs a message when fully stopped.
func (smm *SkipMaskManager) Stop() {
	smm.ctxCancel()
	smm.wg.Wait()
	inProgress.Set(0)
	logger.Info("skip mask manager stopped")
}

// IsDone returns true when there are no pending, running or retrying skip mask tasks.
// This is useful for determining when initial skip mask computation is complete.
func (smm *SkipMaskManager) IsDone() bool {
	smm.mu.Lock()
	defer smm.mu.Unlock()

	return len(smm.pending) == 0
}

func (smm *SkipMaskManager) loadPendingTasks(infos []*frac.Info) []maskTask {
	var tasks []maskTask
	for _, head := range dataHeads(infos) {
		for _, rule := range smm.skipMasks {
			if head.SkipMasks[rule.MaskID()] == frac.SkipMaskComplete {
				continue
			}
			if !head.IsIntersecting(rule.params.From, rule.params.To) {
				continue
			}
			tasks = append(tasks, maskTask{dataID: head.DataID, maskID: rule.MaskID()})
		}
	}

	return tasks
}

func dataHeads(infos []*frac.Info) map[string]*frac.Info {
	heads := make(map[string]*frac.Info, len(infos))
	for _, info := range infos {
		if head, ok := heads[info.DataID]; !ok || info.Version > head.Version {
			heads[info.DataID] = info
		}
	}

	return heads
}

func (smm *SkipMaskManager) startWorkers(n int) {
	smm.running += n
	for range n {
		smm.wg.Go(smm.worker)
	}
}

func (smm *SkipMaskManager) worker() {
	defer smm.wakeWorkers()

	for smm.ctx.Err() == nil {
		task, wait, ok := smm.take()
		if !ok {
			if wait < 0 {
				return
			}

			smm.waitWake(wait)
			continue
		}

		smm.finish(task, smm.processTask(smm.ctx, task))
	}
}

func (smm *SkipMaskManager) processTask(ctx context.Context, task maskTask) error {
	f, release, err := smm.committer.AcquireFractionByDataID(task.dataID)
	if err != nil {
		return err
	}

	if f.Info().SkipMasks[task.maskID] == frac.SkipMaskComplete {
		release()
		return nil
	}

	maskedLIDs, err := processFrac(ctx, f, smm.skipMasks[task.maskID])
	release()
	if err != nil {
		return err
	}

	return smm.committer.CommitSkipMask(task.dataID, task.maskID, maskedLIDs)
}

func processFrac(ctx context.Context, f frac.Fraction, skipMask *SkipMask) ([]seq.LID, error) {
	qpr, err := f.Search(ctx, processor.SearchParams{
		AST:             skipMask.ast.Root,
		From:            skipMask.params.From,
		To:              skipMask.params.To,
		Limit:           math.MaxInt64,
		IgnoreSkipMasks: true,
	})
	if err != nil {
		return nil, err
	}

	ids := qpr.IDs.IDs()
	if len(ids) == 0 {
		return nil, nil
	}

	// TODO: here we doing part of the work twice:
	// first time we find LIDs inside f.Search() and then find IDs by these LIDs.
	// Then we again find LIDs by earlier found IDs in f.FindLIDs().
	// We did it like this because otherwise we had to do serious f.Search() rewrite.
	// For now we're ok with some performance penalty.
	return f.FindLIDs(ctx, ids)
}

func defaultBackoff(attempt int) time.Duration {
	delay := defaultRetryDelay << min(attempt-1, 6)
	return min(delay, maxRetryDelay)
}

func (smm *SkipMaskManager) enqueue(tasks []maskTask) {
	if smm.ctx.Err() != nil {
		return
	}

	smm.mu.Lock()
	defer smm.mu.Unlock()

	for _, task := range tasks {
		if _, ok := smm.pending[task]; !ok {
			smm.pending[task] = maskTaskState{}
		}
	}

	need := min(smm.workers, len(smm.pending)) - smm.running
	if need > 0 && smm.ctx.Err() == nil {
		smm.startWorkers(need)
	}

	inProgress.Set(float64(len(smm.pending)))
	smm.wakeWorkers()
}

// take returns the next task to process. Tasks of the same data ID are never
// processed concurrently, so the returned task is marked as busy.
// When there is nothing to process, it returns the duration until the earliest
// pending task becomes ready, or a negative duration when no tasks are pending
// at all: the caller must stop in that case.
func (smm *SkipMaskManager) take() (maskTask, time.Duration, bool) {
	smm.mu.Lock()
	defer smm.mu.Unlock()

	now := smm.now()
	next := time.Duration(-1)

	for candidate, state := range smm.pending {
		delay := state.nextAt.Sub(now)
		if next < 0 || delay < next {
			next = delay
		}

		_, busy := smm.busy[candidate.dataID]
		if busy || delay > 0 {
			continue
		}

		smm.busy[candidate.dataID] = struct{}{}
		return candidate, 0, true
	}

	if len(smm.pending) == 0 {
		smm.running--
		return maskTask{}, -1, false
	}

	return maskTask{}, max(next, 0), false
}

func (smm *SkipMaskManager) finish(task maskTask, err error) {
	smm.mu.Lock()
	defer smm.mu.Unlock()

	delete(smm.busy, task.dataID)
	defer smm.wakeWorkers()

	if smm.ctx.Err() != nil {
		return
	}

	switch {
	case err == nil:
		delete(smm.pending, task)
		tasks.WithLabelValues("committed").Inc()
	case errors.Is(err, fracmanager.ErrNoFractionForDataID):
		logger.Info("skip mask task is dropped, fraction is gone",
			zap.String("data_id", task.dataID),
			zap.String("mask_id", task.maskID),
			zap.Error(err),
		)
		delete(smm.pending, task)
		tasks.WithLabelValues("dropped").Inc()
	case errors.Is(err, fracmanager.ErrLegacyRemoteFraction),
		errors.Is(err, fracmanager.ErrRemoteStorageNotConfigured):
		logger.Warn("skip mask task is dropped, fraction can't be masked",
			zap.String("data_id", task.dataID),
			zap.String("mask_id", task.maskID),
			zap.Error(err),
		)
		delete(smm.pending, task)
		tasks.WithLabelValues("unsupported").Inc()
	case errors.Is(err, fracmanager.ErrFractionIsOffloading):
		smm.reschedule(task)

		logger.Info("skip mask task is waiting for fraction offloading",
			zap.String("data_id", task.dataID),
			zap.String("mask_id", task.maskID),
		)
	default:
		state := smm.reschedule(task)

		logger.Warn("skip mask task failed, retrying",
			zap.String("data_id", task.dataID),
			zap.String("mask_id", task.maskID),
			zap.Int("attempt", state.attempts),
			zap.Time("next_attempt", state.nextAt),
			zap.Error(err),
		)
		tasks.WithLabelValues("failed").Inc()
	}

	inProgress.Set(float64(len(smm.pending)))
}

// reschedule moves the task to its next attempt. Must be called under smm.mu.
func (smm *SkipMaskManager) reschedule(task maskTask) maskTaskState {
	state := smm.pending[task]
	state.attempts++
	state.nextAt = smm.now().Add(smm.backoff(state.attempts))
	smm.pending[task] = state

	return state
}

func (smm *SkipMaskManager) waitWake(wait time.Duration) {
	var timeout <-chan time.Time
	if wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		timeout = timer.C
	}

	select {
	case <-smm.ctx.Done():
	case <-smm.wake:
	case <-timeout:
	}
}

func (smm *SkipMaskManager) wakeWorkers() {
	select {
	case smm.wake <- struct{}{}:
	default:
	}
}
