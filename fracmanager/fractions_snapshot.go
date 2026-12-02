package fracmanager

import (
	"context"
	"math"
	"sync"
	"sync/atomic"

	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/active"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/seq"
)

// RefCounter provides reference counting capability.
type RefCounter interface {
	Inc()
	Dec()
}

// fractionsSnapshot represents a point-in-time view of multiple fractions
// with associated reference counters to keep them alive.
type fractionsSnapshot struct {
	counters    []RefCounter    // Reference counters to keep fractions alive
	fractions   []frac.Fraction // The actual fractions
	names       map[string]int
	oldestLocal uint64
	oldestTotal uint64
}

func newFractionsSnapshot(capacity int) fractionsSnapshot {
	return fractionsSnapshot{
		counters:    make([]RefCounter, 0, capacity),
		fractions:   make([]frac.Fraction, 0, capacity),
		names:       make(map[string]int, capacity),
		oldestLocal: math.MaxUint64,
		oldestTotal: math.MaxUint64,
	}
}

func (fs *fractionsSnapshot) AddActive(a *syncAppender) {
	fs.names[a.Info().Name()] = len(fs.fractions)

	fs.counters = append(fs.counters, a)
	fs.fractions = append(fs.fractions, a)

	fs.oldestLocal = min(fs.oldestLocal, a.Info().CreationTime)
	fs.oldestTotal = min(fs.oldestTotal, fs.oldestLocal)
}

func (fs *fractionsSnapshot) AddSealed(s *refCountedSealed) {
	fs.names[s.Info().Name()] = len(fs.fractions)

	fs.counters = append(fs.counters, s)
	fs.fractions = append(fs.fractions, s)

	fs.oldestLocal = min(fs.oldestLocal, s.Info().CreationTime)
	fs.oldestTotal = min(fs.oldestTotal, fs.oldestLocal)
}

func (fs *fractionsSnapshot) AddRemote(r *refCountedRemote) {
	fs.names[r.Info().Name()] = len(fs.fractions)

	fs.counters = append(fs.counters, r)
	fs.fractions = append(fs.fractions, r)

	fs.oldestTotal = min(fs.oldestTotal, r.Info().CreationTime)
}

// AcquireAll returns the fractions and a release function.
// Caller must call the release function when done to decrement reference counts.
func (fs *fractionsSnapshot) AcquireAll() ([]frac.Fraction, func()) {
	for _, c := range fs.counters {
		c.Inc()
	}

	counters := fs.counters // make copy of counters
	return fs.fractions, func() {
		for _, c := range counters {
			c.Dec()
		}
	}
}

func (fs *fractionsSnapshot) AcquireInRange(from, to seq.MID) ([]frac.Fraction, func()) {
	fracs := make(List, 0)
	counters := make([]RefCounter, 0)

	for i := range len(fs.fractions) {
		f := fs.fractions[i]
		c := fs.counters[i]

		if f.IsIntersecting(from, to) {
			fracs = append(fracs, f)
			c.Inc()
			counters = append(counters, c)
		}
	}

	return fracs, func() {
		for _, c := range counters {
			c.Dec()
		}
	}
}

func (fs *fractionsSnapshot) Epochs() map[uint64]uint64 {
	epochs := make(map[uint64]uint64)
	for _, f := range fs.fractions {
		info := f.Info()
		epochs[info.Epoch] = max(epochs[info.Epoch], info.CreationTime)
	}
	return epochs
}

func (fs *fractionsSnapshot) AcquireEpoch(epoch uint64) ([]*sealed.Sealed, func(), bool) {
	var (
		fractions []*sealed.Sealed
		counters  []RefCounter
	)

	for i, f := range fs.fractions {
		if f.Info().Epoch != epoch {
			continue
		}

		// TODO(dkharms): Maybe we should add methods to [fractionSnapshot]
		// which will return fractions by the requested type?
		//
		// Meanwhile, this is a workaround which helps us to skip
		// active and remote fractions.
		s, ok := f.(*refCountedSealed)
		if !ok {
			return nil, func() {}, false
		}

		fractions = append(fractions, s.Sealed)
		counters = append(counters, fs.counters[i])
	}

	for _, c := range counters {
		c.Inc()
	}

	return fractions, func() {
		for _, c := range counters {
			c.Dec()
		}
	}, true
}

func (fs *fractionsSnapshot) AcquireOne(name string) (frac.Fraction, func(), bool) {
	i, ok := fs.names[name]
	if !ok {
		return nil, func() {}, false
	}

	c := fs.counters[i]
	f := fs.fractions[i]

	c.Inc()
	return f, c.Dec, true
}

type refCounterWg struct {
	wg sync.WaitGroup
}

func (p *refCounterWg) Inc() { p.wg.Add(1) }

func (p *refCounterWg) Dec() { p.wg.Done() }

// refCountedActive wraps active.Active with reference counting.
// Destroy releases the underlying Active after all references are gone.
type refCountedActive struct {
	refCounterWg
	*active.Active
}

// Destroy waits for all references to be released and then releases the Active.
func (p *refCountedActive) Destroy() {
	p.wg.Wait()
	p.Release()
}

// refCountedSealed wraps sealed.Sealed with reference counting.
type refCountedSealed struct {
	refCounterWg
	*sealed.Sealed
}

// Destroy waits for all references to be released and then destroys the Sealed.
func (p *refCountedSealed) Destroy() {
	p.wg.Wait()
	p.Suicide()
}

// refCountedRemote wraps sealed.Remote with reference counting.
type refCountedRemote struct {
	readers atomic.Int64
	*sealed.Remote
}

func (p *refCountedRemote) Inc() { p.readers.Add(1) }

func (p *refCountedRemote) Dec() { p.readers.Add(-1) }

func (p *refCountedRemote) TryDestroy(ctx context.Context) (bool, error) {
	if p.readers.Load() != 0 {
		return false, nil
	}
	err := p.Suicide(ctx)
	return err == nil, err
}
