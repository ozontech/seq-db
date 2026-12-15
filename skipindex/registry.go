package skipindex

import (
	"sync"
	"sync/atomic"

	"go.uber.org/zap"

	"github.com/ozontech/seq-db/fracmanager"
	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/parser"
)

type registry struct {
	mu     sync.RWMutex
	epochs map[uint64]*epochRef
}

type epochRef struct {
	file *EpochFile
	refs atomic.Int64
}

func newRegistry() *registry {
	return &registry{epochs: make(map[uint64]*epochRef)}
}

func (r *registry) publish(file *EpochFile) {
	ref := &epochRef{file: file}
	ref.refs.Store(1)

	r.mu.Lock()
	r.epochs[file.Epoch()] = ref
	r.mu.Unlock()
}

func (r *registry) remove(epoch uint64) {
	r.mu.Lock()
	ref, ok := r.epochs[epoch]
	delete(r.epochs, epoch)
	r.mu.Unlock()

	if ok {
		ref.release()
	}
}

func (r *registry) removeAll() {
	r.mu.Lock()
	epochs := r.epochs
	r.epochs = make(map[uint64]*epochRef)
	r.mu.Unlock()

	for _, ref := range epochs {
		ref.release()
	}
}

func (r *registry) acquire(epoch uint64) (*EpochFile, func(), bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	ref, ok := r.epochs[epoch]
	if !ok {
		return nil, nil, false
	}

	ref.refs.Add(1)
	return ref.file, ref.release, true
}

func (r *epochRef) release() {
	if r.refs.Add(-1) != 0 {
		return
	}

	if err := r.file.Close(); err != nil {
		logger.Warn(
			"failed to close skip index",
			zap.Uint64("epoch", r.file.Epoch()),
			zap.Error(err),
		)
	}
}

func (r *registry) Plan(root *parser.ASTNode) fracmanager.SkipPlan {
	plan := newQueryPlan(root)
	if plan == nil {
		return fracmanager.NoSkipPlan{}
	}

	return &skipPlan{
		plan:     plan,
		registry: r,
		verdicts: make(map[uint64]bool),
	}
}

type skipPlan struct {
	plan     *queryPlan
	registry *registry

	mu       sync.Mutex
	verdicts map[uint64]bool
}

func (p *skipPlan) Check(epoch uint64) bool {
	p.mu.Lock()
	skip, ok := p.verdicts[epoch]
	p.mu.Unlock()

	if ok {
		return skip
	}

	skip = p.check(epoch)

	p.mu.Lock()
	p.verdicts[epoch] = skip
	p.mu.Unlock()

	return skip
}

func (p *skipPlan) check(epoch uint64) bool {
	file, release, ok := p.registry.acquire(epoch)
	if !ok {
		return false
	}
	defer release()

	v, err := p.plan.check(file)
	if err != nil {
		logger.Warn(
			"failed to check skip index",
			zap.Uint64("epoch", epoch),
			zap.Error(err),
		)
		return false
	}

	return v.skip
}
