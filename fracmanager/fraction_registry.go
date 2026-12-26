package fracmanager

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/active"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/util"
)

// fractionRegistry manages fraction queues at different lifecycle stages.
// Tracks fractions through different stages: active → sealing → sealed → offloading → remote
// The entire structure is thread-safe due to internal synchronization.
type fractionRegistry struct {
	mu sync.RWMutex // main mutex for protecting registry state

	sealing         map[string]*syncAppender                 // fractions being sealed (0-5 typical)
	sealed          PartitionedCollection[*refCountedSealed] // local sealed fractions (can be thousands)
	replacing       map[string]*refCountedSealed             // fractions being replaced
	replacingRemote map[string]*refCountedRemote             // remote fractions being replaced
	offloading      PartitionedCollection[*refCountedSealed] // fractions being offloaded (0-5 typical)
	remotes         PartitionedCollection[*refCountedRemote] // offloaded fractions (can be thousands)

	stats  registryStats // size statistics for monitoring
	epochs epochTracker

	muAppender sync.RWMutex
	sappender  *syncAppender // currently active writable fraction

	muSnapshot sync.RWMutex
	snapshot   fractionsSnapshot // all fractions
}

// NewFractionRegistry creates and initializes a new fraction registry instance.
// Populates the registry with existing active, sealed and remote fractions.
func NewFractionRegistry(
	a *active.Active, sealedFracs []*sealed.Sealed, remotes []*sealed.Remote, epochs epochTracker,
) (*fractionRegistry, error) {
	if a == nil {
		return nil, errors.New("active fraction must be specified")
	}

	creationTime := func(f frac.Fraction) uint64 { return f.Info().CreationTime }

	lastDocTime := func(f frac.Fraction) uint64 {
		aligned := f.Info().To.Time().
			Add(-time.Nanosecond).
			Truncate(time.Minute).
			Add(time.Minute)
		return uint64(aligned.UnixMilli())
	}

	reg := fractionRegistry{
		sappender: &syncAppender{refCountedActive: refCountedActive{Active: a}},
		epochs:    epochs,

		sealing:         map[string]*syncAppender{},
		sealed:          NewPartitionedCollection(func(rcs *refCountedSealed) uint64 { return creationTime(rcs) }),
		replacing:       map[string]*refCountedSealed{},
		replacingRemote: map[string]*refCountedRemote{},
		offloading:      NewPartitionedCollection(func(rcs *refCountedSealed) uint64 { return lastDocTime(rcs) }),
		remotes:         NewPartitionedCollection(func(rcr *refCountedRemote) uint64 { return lastDocTime(rcr) }),
	}

	// initialize local sealed fractions
	for _, s := range sealedFracs {
		reg.stats.sealed.Add(s.Info())
		reg.sealed.Add(s.Info().Name(), &refCountedSealed{Sealed: s})
	}

	// initialize remote fractions
	for _, r := range remotes {
		reg.stats.remotes.Add(r.Info())
		reg.remotes.Add(r.Info().Name(), &refCountedRemote{Remote: r})
	}

	reg.rebuildSnapshot()

	return &reg, nil
}

// appender returns the currently active writable fraction.
func (r *fractionRegistry) appender() *syncAppender {
	r.muAppender.RLock()
	defer r.muAppender.RUnlock()
	return r.sappender
}

func (r *fractionRegistry) acquireOneFraction(name string) (frac.Fraction, func(), bool) {
	r.muSnapshot.RLock()
	defer r.muSnapshot.RUnlock()

	return r.snapshot.AcquireOne(name)
}

// acquireAllFractions returns a read-only view of all fractions
func (r *fractionRegistry) acquireAllFractions() ([]frac.Fraction, func()) {
	r.muSnapshot.RLock()
	defer r.muSnapshot.RUnlock()

	return r.snapshot.AcquireAll()
}

// acquireFractionsInRange returns a read-only subset of fractions within the range
func (r *fractionRegistry) acquireFractionsInRange(from, to seq.MID) ([]frac.Fraction, func()) {
	r.muSnapshot.RLock()
	defer r.muSnapshot.RUnlock()

	return r.snapshot.AcquireInRange(from, to)
}

func (r *fractionRegistry) acquireFractionsFunc(pred func(frac.Fraction) bool) ([]frac.Fraction, []func()) {
	r.muSnapshot.RLock()
	defer r.muSnapshot.RUnlock()

	return r.snapshot.AcquireFunc(pred)
}

func (r *fractionRegistry) oldestOpenEpoch() uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()

	oldest := r.epochs.current
	for _, a := range r.sealing {
		oldest = min(oldest, a.Info().Epoch)
	}
	return oldest
}

func (r *fractionRegistry) rollEpoch(now time.Time) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.epochs.roll(now)
	return r.epochs.current
}

func (r *fractionRegistry) assignEpoch(now time.Time) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.epochs.assign(now)
}

// statistics returns current size statistics of the registry.
func (r *fractionRegistry) statistics() registryStats {
	r.mu.RLock()
	s := r.stats
	i := r.sappender.Info()
	r.mu.RUnlock()

	s.active.Set(i)
	return s
}

// oldestTotal returns the creation time of the oldest fraction in the registry.
func (r *fractionRegistry) oldestTotal() uint64 {
	r.muSnapshot.RLock()
	defer r.muSnapshot.RUnlock()
	return r.snapshot.oldestTotal
}

// oldestLocal returns the creation time of the oldest local fraction in the registry.
func (r *fractionRegistry) oldestLocal() uint64 {
	r.muSnapshot.RLock()
	defer r.muSnapshot.RUnlock()
	return r.snapshot.oldestLocal
}

type activeProvider interface {
	CreateActive() *active.Active
}

func (r *fractionRegistry) setAppender(appender *syncAppender) {
	r.muAppender.Lock()
	defer r.muAppender.Unlock()

	r.sappender = appender

	r.muSnapshot.Lock()
	defer r.muSnapshot.Unlock()

	r.snapshot.AddActive(appender)
}

// rotateIfFull completes the current active fraction and starts a new one.
// Moves previous active fraction to sealing queue.
// Should be called when the current active fraction reaches size limit and needs to be rotated
func (r *fractionRegistry) rotateIfFull(maxSize uint64, ap activeProvider) (*refCountedActive, func(), error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.sappender.Info().DocsOnDisk <= maxSize {
		return nil, nil, nil
	}

	old := r.sappender

	old.SetEpoch(r.epochs.assign(time.Now()))
	r.sealing[old.Info().Name()] = old

	r.setAppender(&syncAppender{Active: ap.CreateActive()})

	if err := old.finalize(); err != nil {
		return nil, nil, err
	}

	curInfo := old.Info()
	r.stats.sealing.Add(curInfo)

	r.sappender.suspend(old.isSuspended())

	wg := sync.WaitGroup{}
	wg.Add(1)
	// since old.WaitWriteIdle() can take some time, we don't want to do it under the lock
	// we will do it asynchronously in a goroutine
	go func() {
		defer wg.Done()

		old.waitWriteIdle() // can be long enough
		finalInfo := old.Info()

		r.mu.Lock()
		defer r.mu.Unlock()

		// curInfo and finalInfo differ because while we are waiting for old.WaitWriteIdle(),
		// the latest data is being written to the active fraction index
		r.stats.sealing.Sub(curInfo)
		r.stats.sealing.Add(finalInfo)
	}()

	return &old.refCountedActive, wg.Wait, nil
}

func (r *fractionRegistry) suspendIfOverCapacity(maxQueue, maxSize uint64, remoteOverflowed bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	suspended := r.sappender.isSuspended()

	if maxQueue > 0 && r.stats.sealing.count >= int(maxQueue) {
		if !suspended {
			logger.Warn("switching to read-only mode",
				zap.String("reason", "sealing queue size exceeded"),
				zap.Uint64("limit", maxQueue),
				zap.Int("queue_size", r.stats.sealing.count))
			r.sappender.suspend(true)
		}
		return
	}

	if remoteOverflowed {
		if !suspended {
			logger.Warn("switching to read-only mode",
				zap.String("reason", "remote deletion queue size exceeded"))
			r.sappender.suspend(true)
		}
		return
	}

	du := r.diskUsage()

	if maxSize > 0 && du > maxSize {
		if !suspended {
			logger.Warn("switching to read-only mode",
				zap.String("reason", "occupied space limit exceeded"),
				zap.Float64("queue_size_limit_gb", util.Float64ToPrec(util.SizeToUnit(maxSize, "gb"), 2)),
				zap.Float64("occupied_space_gb", util.Float64ToPrec(util.SizeToUnit(du, "gb"), 2)))
			r.sappender.suspend(true)
		}
		return
	}

	if suspended {
		logger.Warn("switching to write mode",
			zap.Float64("queue_size_limit_gb", util.Float64ToPrec(util.SizeToUnit(maxSize, "gb"), 2)),
			zap.Float64("occupied_space_gb", util.Float64ToPrec(util.SizeToUnit(du, "gb"), 2)),
			zap.Uint64("sealing_queue_size_limit", maxQueue),
			zap.Int("queue_size", r.stats.sealing.count))
		r.sappender.suspend(false)
	}
}

func (r *fractionRegistry) diskUsage() uint64 {
	return r.sappender.Info().FullSize() +
		r.stats.sealed.totalSizeOnDisk +
		r.stats.sealing.totalSizeOnDisk +
		r.stats.replacing.totalSizeOnDisk +
		r.stats.offloading.totalSizeOnDisk
}

func (r *fractionRegistry) fractionSizes() []uint64 {
	r.mu.RLock()
	defer r.mu.RUnlock()

	sizes := make([]uint64, 0,
		len(r.sealing)+len(r.replacing)+r.sealed.Len()+r.offloading.Len()+r.remotes.Len())

	for _, a := range r.sealing {
		sizes = append(sizes, a.Info().FullSize())
	}
	for _, s := range r.replacing {
		sizes = append(sizes, s.Info().FullSize())
	}
	for _, f := range r.replacingRemote {
		sizes = append(sizes, f.Info().FullSize())
	}
	for s := range r.offloading.All() {
		sizes = append(sizes, s.Info().FullSize())
	}
	for s := range r.sealed.All() {
		sizes = append(sizes, s.Info().FullSize())
	}
	for f := range r.remotes.All() {
		sizes = append(sizes, f.Info().FullSize())
	}
	return sizes
}

// evictLocalForDelete removes oldest local fractions to free disk space.
// Returns evicted fractions or error if insufficient space is released.
func (r *fractionRegistry) evictLocalForDelete(sizeLimit uint64) (evicted []*refCountedSealed, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if evicted, err = r.evictLocal(sizeLimit); err != nil {
		return nil, err
	}

	r.rebuildSnapshot()

	return evicted, nil
}

// evictLocalForOffload removes oldest local fractions to moves it to offloading queue.
// Returns evicted fractions or error if insufficient space is released.
func (r *fractionRegistry) evictLocalForOffload(sizeLimit uint64) ([]*refCountedSealed, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	evicted, err := r.evictLocal(sizeLimit)
	if err != nil {
		return nil, err
	}

	for _, s := range evicted {
		r.offloading.Add(s.Info().Name(), s)
		r.stats.offloading.Add(s.Info())
	}

	return evicted, nil
}

func (r *fractionRegistry) evictLocal(sizeLimit uint64) ([]*refCountedSealed, error) {
	var releasingSize uint64

	// calculate total used disk space
	totalUsedSize := r.stats.TotalSizeOnDiskLocal() + r.sappender.Info().FullSize()

	var evicted []*refCountedSealed
	for r.sealed.Len() > 0 && totalUsedSize-releasingSize > sizeLimit {
		for _, s := range r.sealed.GetByPartition(r.sealed.MinPartition()) {
			info := s.Info()
			releasingSize += info.FullSize()

			r.stats.sealed.Sub(info)
			r.sealed.Del(info.Name())

			evicted = append(evicted, s)

			if totalUsedSize-releasingSize <= sizeLimit {
				break
			}
		}
	}

	// check if enough space will be freed
	if totalUsedSize-releasingSize > sizeLimit {
		return nil, fmt.Errorf("insufficient space released: need to free %d more bytes "+
			"(total: %d, releasing: %d, limit: %d)",
			(totalUsedSize-releasingSize)-sizeLimit, totalUsedSize, releasingSize, sizeLimit)
	}

	return evicted, nil
}

// evictRemote removes oldest remote fractions based on
// retention policy and total size limit.
// Fractions older than retention period or that
// exceed the limit are permanently deleted.
// Returns removed fractions or empty slice if nothing to remove.
func (r *fractionRegistry) evictRemote(
	retention time.Duration,
	sizeLimit uint64,
) []*refCountedRemote {
	if retention == 0 && sizeLimit == 0 {
		return nil
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	var releasingSize uint64
	totalUsedSize := r.stats.TotalSizeOnDiskRemote() + r.stats.TotalSizeOnDiskOffloading()

	evicted := []*refCountedRemote{}
	for {
		if r.remotes.Len() == 0 {
			break
		}

		retentionOk := (retention == 0) ||
			(time.Since(time.UnixMilli(int64(r.remotes.MinPartition()))) <= retention)

		sizeLimitOk := (sizeLimit == 0) ||
			(totalUsedSize-releasingSize <= sizeLimit)

		if retentionOk && sizeLimitOk {
			break
		}

		for _, remote := range r.remotes.GetByPartition(r.remotes.MinPartition()) {
			info := remote.Info()
			releasingSize += info.FullSize()

			r.stats.remotes.Sub(info)
			evicted = append(evicted, remote)
			r.remotes.Del(info.Name())
		}
	}

	r.rebuildSnapshot()

	// check if enough space will be freed
	if totalUsedSize-releasingSize > sizeLimit {
		logger.Error(
			fmt.Sprintf(
				"insufficient size on s3: need to free %d more bytes (total: %d, releasing: %d, limit: %d)",
				totalUsedSize-releasingSize-sizeLimit,
				totalUsedSize,
				releasingSize,
				sizeLimit,
			),
		)
	}

	return evicted
}

// selectOverflowed selects oldest fractions from the offloading queue that exceed size limit.
// Used when offloading queue grows too large due to slow remote storage performance.
// Selection only: the fractions leave the queue in promoteToRemote
// when their canceled offloading tasks complete.
func (r *fractionRegistry) selectOverflowed(sizeLimit uint64) (selected []*refCountedSealed) {
	if sizeLimit == 0 {
		return nil
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	// Fast path: skip processing if within size limits
	if r.stats.offloading.totalSizeOnDisk <= sizeLimit {
		return nil
	}

	var releasingSize uint64

loop:
	for r.offloading.Len() > 0 {
		for _, s := range r.offloading.GetByPartition(r.offloading.MinPartition()) {
			selected = append(selected, s)
			releasingSize += s.Info().FullSize()
			if r.stats.offloading.totalSizeOnDisk-releasingSize <= sizeLimit {
				break loop
			}
		}
	}

	return selected
}

// promoteToSealed moves fractions from sealing to local queue when sealing completes.
func (r *fractionRegistry) promoteToSealed(a *refCountedActive, sealedFracs ...*sealed.Sealed) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, f := range sealedFracs {
		info := f.Info()
		r.sealed.Add(info.Name(), &refCountedSealed{Sealed: f})
		r.stats.sealed.Add(info)
	}

	r.stats.sealing.Sub(a.Info())
	delete(r.sealing, a.Info().Name())

	r.rebuildSnapshot()
}

func (r *fractionRegistry) replaceWithSealed(produced *sealed.Sealed, consumed ...*refCountedSealed) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, f := range consumed {
		info := f.Info()

		if _, ok := r.replacing[info.Name()]; !ok {
			panic("BUG: fraction state was changed during replacement")
		}

		r.stats.replacing.Sub(info)
		delete(r.replacing, info.Name())
	}

	info := produced.Info()
	r.stats.sealed.Add(info)
	r.sealed.Add(info.Name(), &refCountedSealed{Sealed: produced})

	r.rebuildSnapshot()
}

// promoteToRemote moves fractions from offloading to remote queue when offloading completes.
// Special case: handles fractions that don't require offloading (remote == nil).
func (r *fractionRegistry) promoteToRemote(s *refCountedSealed, remote *sealed.Remote) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if remote != nil {
		r.remotes.Add(remote.Info().Name(), &refCountedRemote{Remote: remote})
		r.stats.remotes.Add(remote.Info())
	}

	r.offloading.Del(s.Info().Name())
	r.stats.offloading.Sub(s.Info())

	r.rebuildSnapshot()
}

func (r *fractionRegistry) sealedSnapshot() []*sealed.Sealed {
	r.mu.RLock()
	defer r.mu.RUnlock()

	result := make([]*sealed.Sealed, 0, r.sealed.Len())
	for s := range r.sealed.All() {
		result = append(result, s.Sealed)
	}

	return result
}

func (r *fractionRegistry) acquireHeadByDataID(dataID string) (frac.Fraction, func(), error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	head := r.headForDataIDLocked(dataID)
	if head == nil {
		return nil, nil, fmt.Errorf("%w %q", ErrNoFractionForDataID, dataID)
	}

	name := head.Info().Name()
	if _, offloading := r.offloading.Get(name); offloading {
		return nil, nil, fmt.Errorf("%w %q", ErrFractionIsOffloading, dataID)
	}

	r.muSnapshot.RLock()
	defer r.muSnapshot.RUnlock()

	f, release, ok := r.snapshot.AcquireOne(name)
	if !ok {
		return nil, nil, fmt.Errorf("%w %q", ErrNoFractionForDataID, dataID)
	}

	return f, release, nil
}

// fractionSnapshot returns all sealed, offloading and remote fractions,
// including those being replaced. Active and sealing fractions are excluded.
func (r *fractionRegistry) fractionSnapshot() []frac.Fraction {
	r.mu.RLock()
	defer r.mu.RUnlock()

	result := make([]frac.Fraction, 0,
		r.sealed.Len()+len(r.replacing)+len(r.replacingRemote)+r.offloading.Len()+r.remotes.Len())

	for s := range r.sealed.All() {
		result = append(result, s)
	}
	for _, s := range r.replacing {
		result = append(result, s)
	}
	for _, f := range r.replacingRemote {
		result = append(result, f)
	}
	for s := range r.offloading.All() {
		result = append(result, s)
	}
	for f := range r.remotes.All() {
		result = append(result, f)
	}

	return result
}

// headForDataID returns the fraction with the highest Version of the given
// DataID among sealed, replacing, offloading and remote fractions, or nil if
// the DataID has no such fraction.
func (r *fractionRegistry) headForDataID(dataID string) frac.Fraction {
	r.mu.RLock()
	defer r.mu.RUnlock()

	return r.headForDataIDLocked(dataID)
}

func (r *fractionRegistry) headForDataIDLocked(dataID string) frac.Fraction {
	var head frac.Fraction

	consider := func(f frac.Fraction) {
		info := f.Info()
		if info.DataID != dataID {
			return
		}
		if head == nil || info.Version > head.Info().Version {
			head = f
		}
	}

	for s := range r.sealed.All() {
		consider(s.Sealed)
	}
	for _, s := range r.replacing {
		consider(s.Sealed)
	}
	for _, f := range r.replacingRemote {
		consider(f.Remote)
	}
	for s := range r.offloading.All() {
		consider(s.Sealed)
	}
	for f := range r.remotes.All() {
		consider(f.Remote)
	}

	return head
}

func (r *fractionRegistry) releaseReplacement(claimed []*refCountedSealed) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, f := range claimed {
		info := f.Info()

		if _, ok := r.replacing[info.Name()]; !ok {
			panic("BUG: fraction state was changed during replacement")
		}

		delete(r.replacing, info.Name())
		r.stats.replacing.Sub(info)

		r.sealed.Add(info.Name(), f)
		r.stats.sealed.Add(info)
	}

	// NOTE(dkharms): It is safe to skip snapshot rebuilding here, because for search
	// operations change of state (compacting to sealed) is not observable.
}

func (r *fractionRegistry) claimForReplacement(names []string) ([]*refCountedSealed, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, name := range names {
		// NOTE(dkharms): If offloading pressure is high on the oldest fractions,
		// replacement may repeatedly fail to claim them and get into livelock.
		_, ok := r.sealed.Get(name)
		if !ok {
			return nil, fmt.Errorf("fraction %q is not available for replacement", name)
		}
	}

	claimed := make([]*refCountedSealed, 0, len(names))
	for _, name := range names {
		s, _ := r.sealed.Get(name)

		r.sealed.Del(name)
		r.stats.sealed.Sub(s.Info())

		r.replacing[name] = s
		r.stats.replacing.Add(s.Info())

		claimed = append(claimed, s)
	}

	// NOTE(dkharms): It is safe to skip snapshot rebuilding here, because for search
	// operations change of state (sealed to compacting) is not observable.

	return claimed, nil
}

func (r *fractionRegistry) claimRemoteForReplacement(name string) (*refCountedRemote, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	f, ok := r.remotes.Get(name)
	if !ok {
		return nil, fmt.Errorf("fraction %q is not available for replacement", name)
	}

	r.remotes.Del(name)
	r.replacingRemote[name] = f

	return f, nil
}

func (r *fractionRegistry) releaseRemoteReplacement(f *refCountedRemote) {
	r.mu.Lock()
	defer r.mu.Unlock()

	info := f.Info()

	if _, ok := r.replacingRemote[info.Name()]; !ok {
		panic("BUG: fraction state was changed during replacement")
	}

	delete(r.replacingRemote, info.Name())
	r.remotes.Add(info.Name(), f)
}

func (r *fractionRegistry) replaceWithRemote(produced *sealed.Remote, consumed *refCountedRemote) {
	r.mu.Lock()
	defer r.mu.Unlock()

	info := consumed.Info()

	if _, ok := r.replacingRemote[info.Name()]; !ok {
		panic("BUG: fraction state was changed during replacement")
	}

	delete(r.replacingRemote, info.Name())
	r.stats.remotes.Sub(info)

	info = produced.Info()
	r.stats.remotes.Add(info)
	r.remotes.Add(info.Name(), &refCountedRemote{Remote: produced})

	r.rebuildSnapshot()
}

// rebuildSnapshot reconstructs the all fractions list
func (r *fractionRegistry) rebuildSnapshot() {
	capacity := r.remotes.Len() + r.offloading.Len() + r.sealed.Len() +
		len(r.replacing) + len(r.replacingRemote) + len(r.sealing) + 1

	// allocate extra capacity to accommodate appender rotation that may occur during snapshot lifetime
	all := newFractionsSnapshot(capacity + 1)

	for r := range r.remotes.All() {
		all.AddRemote(r)
	}

	for o := range r.offloading.All() {
		all.AddSealed(o)
	}

	for s := range r.sealed.All() {
		all.AddSealed(s)
	}

	for _, c := range r.replacing {
		all.AddSealed(c)
	}

	for _, f := range r.replacingRemote {
		all.AddRemote(f)
	}

	for _, a := range r.sealing {
		all.AddActive(a)
	}

	all.AddActive(r.sappender)

	r.muSnapshot.Lock()
	defer r.muSnapshot.Unlock()

	r.snapshot = all
}
