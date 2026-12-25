package asyncsearcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/ozontech/seq-db/bytespool"
	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/processor"
	"github.com/ozontech/seq-db/fracmanager"
	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/parser"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/util"
	"github.com/ozontech/seq-db/zstd"
)

const (
	asyncSearchExtInfo      = ".info"
	asyncSearchExtQPR       = ".qpr"
	asyncSearchExtMergedQPR = ".mqpr"
	asyncSearchTmpFile      = ".tmp"

	minRetention = 5 * time.Minute
	maxRetention = 30 * 24 * time.Hour // 30 days

	defaultSearchInterval = 5 * time.Minute
)

type infoVersion uint8

const (
	infoVersion1 infoVersion = iota + 1 // MIDs stored in milliseconds
	infoVersion2                        // MIDs stored in nanoseconds
	infoVersion3                        // one file per N-minute interval instead of per fraction
	infoVersion4                        // processor.AggQuery.GroupByFields
)

type searchInterval [2]seq.MID

type MappingProvider interface {
	GetMapping() seq.Mapping
}

type AsyncSearcher struct {
	config        AsyncSearcherConfig
	createDirOnce *sync.Once

	mp MappingProvider

	requestsMu *sync.RWMutex
	requests   map[string]asyncSearchInfo
	rateLimit  chan struct{}
	readOnly   atomic.Bool
	stopping   atomic.Bool

	processWg *sync.WaitGroup

	maintenanceCtx    context.Context
	maintenanceCancel context.CancelFunc
	maintenanceWg     *sync.WaitGroup
}

type AsyncSearcherConfig struct {
	DataDir string
	Workers int

	MaxSize           int
	MaxSizePerRequest int
	MaxQprMemory      int
}

type fractionAcquirer interface {
	AcquireFractionsInRange(from, to seq.MID) (_ fracmanager.List, release func())
}

func newAsync(config AsyncSearcherConfig, mp MappingProvider, fracProvider fractionAcquirer) *AsyncSearcher {
	if config.DataDir == "" {
		logger.Fatal("can't start async searcher: DataDir is empty")
	}

	asyncSearches, err := loadAsyncRequests(config.DataDir)
	if err != nil {
		logger.Fatal("failed to load previous async searches", zap.Error(err))
	}

	workers := config.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}

	maintenanceCtx, maintenanceCancel := context.WithCancel(context.Background())
	as := &AsyncSearcher{
		config:            config,
		mp:                mp,
		requestsMu:        &sync.RWMutex{},
		requests:          asyncSearches,
		rateLimit:         make(chan struct{}, workers),
		createDirOnce:     &sync.Once{},
		processWg:         &sync.WaitGroup{},
		maintenanceCtx:    maintenanceCtx,
		maintenanceCancel: maintenanceCancel,
		maintenanceWg:     &sync.WaitGroup{},
	}

	notProcessedIDs := notProcessedTasks(asyncSearches)
	for _, id := range notProcessedIDs {
		asyncSearchActiveSearches.Add(1)
		as.processWg.Go(func() {
			as.processRequest(id, fracProvider)
		})
	}

	// set limit metrics that allow us to calculate alerts' thresholds
	asyncSearchDiskUsageLimit.Set(float64(config.MaxSize))
	asyncSearchConcurrencyLimit.Set(float64(config.Workers))

	return as
}

func MustStartAsync(config AsyncSearcherConfig, mp MappingProvider, fracProvider fractionAcquirer) *AsyncSearcher {
	as := newAsync(config, mp, fracProvider)
	as.maintenanceWg.Go(func() {
		as.startMaintenance(as.maintenanceCtx)
	})
	return as
}

func (as *AsyncSearcher) Stop() {
	as.requestsMu.Lock()
	as.stopping.Store(true)
	for id := range as.requests {
		as.requests[id].cancel()
	}
	as.requestsMu.Unlock()

	as.maintenanceCancel()
	as.maintenanceWg.Wait()
	as.processWg.Wait()
}

type AsyncSearchRequest struct {
	ID        string `json:"-"`
	Params    processor.SearchParams
	Query     string
	Retention time.Duration
	WithDocs  bool
}

type asyncSearchInfo struct {
	Version infoVersion

	// Finished is true if there are no fracs waiting to be processed.
	//
	// An async search request is considered complete only when all fracs are processed,
	// or an error occurs during processing,
	// or the request is cancelled and processing has stopped.
	Finished bool
	// Error can be non-empty only if Finished is true
	Error string `json:",omitempty"`

	CanceledAt time.Time `json:",omitzero"`
	DoneAt     time.Time `json:",omitzero"`

	ctx    context.Context
	cancel func()

	Request   AsyncSearchRequest
	StartedAt time.Time

	// real search interval inside the dataset bounds, the original interval is kept in Request.Params
	SearchFrom seq.MID
	SearchTo   seq.MID

	// intervalsDone is the live counter of processed intervals, updated on every processed interval
	intervalsDone *atomic.Int64
	// merged is true if QPRs have been merged into a single one.
	merged *atomic.Bool
	// qprsSize is the total size of mqpr or qpr files on disk.
	qprsSize *atomic.Int64
	// infoSize is the total size of the info file on disk.
	infoSize *atomic.Int64
}

func newAsyncSearchInfo(r AsyncSearchRequest) asyncSearchInfo {
	ctx, cancel := context.WithCancel(context.Background())
	return asyncSearchInfo{
		Version:       infoVersion4,
		Finished:      false,
		Error:         "",
		CanceledAt:    time.Time{},
		ctx:           ctx,
		cancel:        cancel,
		Request:       r,
		StartedAt:     time.Now(),
		merged:        &atomic.Bool{},
		intervalsDone: &atomic.Int64{},
		qprsSize:      &atomic.Int64{},
		infoSize:      &atomic.Int64{},
	}
}

func (i *asyncSearchInfo) Canceled() bool {
	return !i.CanceledAt.IsZero()
}

func (i *asyncSearchInfo) Expired() bool {
	expiration := i.Expiration()
	return expiration.Before(time.Now())
}

func (i *asyncSearchInfo) Expiration() time.Time {
	return i.StartedAt.Add(i.Request.Retention)
}

func (i *asyncSearchInfo) Status() AsyncSearchStatus {
	status := AsyncSearchStatusInProgress
	if i.Finished {
		if i.Canceled() {
			status = AsyncSearchStatusCanceled
		} else if i.Error != "" {
			status = AsyncSearchStatusError
		} else {
			status = AsyncSearchStatusDone
		}
	}

	return status
}

func (as *AsyncSearcher) StartSearch(r AsyncSearchRequest, fracProvider fractionAcquirer) error {
	if as.stopping.Load() {
		return fmt.Errorf("cannot start search: async searcher is stopping")
	}

	if as.readOnly.Load() {
		return fmt.Errorf("cannot start search on read-only mode")
	}

	as.requestsMu.RLock()
	_, ok := as.requests[r.ID]
	as.requestsMu.RUnlock()
	if ok {
		logger.Warn("async search already started", zap.String("id", r.ID))
		return nil
	}

	if err := uuid.Validate(r.ID); err != nil {
		return fmt.Errorf("invalid id %q: %s", r.ID, err)
	}

	ast, err := parser.ParseSeqQL(r.Query, as.mp.GetMapping())
	if err != nil {
		return err
	}
	if err := ast.ValidateStreamPipes(); err != nil {
		return err
	}
	r.Params.AST = ast.Root

	// narrow search interval to the dataset bounds so we don't search intervals outside of the dataset.
	from, to := as.narrowSearchInterval(r.Params.From, r.Params.To, fracProvider)

	now := timeNow()
	if r.Retention < minRetention {
		return fmt.Errorf("retention time should be at least %s, got %s", minRetention, r.Retention)
	}
	if now.Add(r.Retention).After(now.Add(maxRetention)) {
		// Just check Retention is correct. Retention more than 90 days is not expected.
		// More fine-grained validation by specific user/tenant/environment shouldn't be implemented in seq-db.
		return fmt.Errorf("retention time should be less than %s, got %s", maxRetention, r.Retention)
	}

	as.requestsMu.Lock()
	defer as.requestsMu.Unlock()

	if as.stopping.Load() {
		return fmt.Errorf("cannot start search: async searcher is stopping")
	}

	if _, ok := as.requests[r.ID]; ok {
		return nil
	}

	info := newAsyncSearchInfo(r)
	info.SearchFrom = from
	info.SearchTo = to
	as.storeSearchInfoLocked(r.ID, info)

	asyncSearchActiveSearches.Add(1)
	as.processWg.Go(func() {
		as.processRequest(r.ID, fracProvider)
	})

	return nil
}

func (as *AsyncSearcher) narrowSearchInterval(from, to seq.MID, fracProvider fractionAcquirer) (seq.MID, seq.MID) {
	fracs, release := fracProvider.AcquireFractionsInRange(from, to)
	defer release()

	if len(fracs) == 0 {
		// no data in range, nothing to search
		return to, to
	}

	minFrom := seq.MID(math.MaxUint64)
	maxTo := seq.MID(0)
	for _, frac := range fracs {
		minFrom = min(minFrom, frac.Info().From)
		maxTo = max(maxTo, frac.Info().To)
	}
	return max(from, minFrom), min(to, maxTo)
}

func (as *AsyncSearcher) updateSearchInfo(id string, update func(info *asyncSearchInfo)) {
	as.requestsMu.Lock()
	defer as.requestsMu.Unlock()
	info, ok := as.requests[id]
	if !ok {
		return
	}
	update(&info)
	as.storeSearchInfoLocked(id, info)
}

func (as *AsyncSearcher) getSearchInfo(id string) (asyncSearchInfo, bool) {
	as.requestsMu.RLock()
	defer as.requestsMu.RUnlock()
	v, ok := as.requests[id]
	return v, ok
}

func (as *AsyncSearcher) storeSearchInfoLocked(id string, info asyncSearchInfo) {
	as.createDataDir()
	b, err := json.Marshal(info)
	if err != nil {
		panic(err)
	}
	fpath := path.Join(as.config.DataDir, id+asyncSearchExtInfo)
	util.MustWriteFileAtomic(fpath, b, 0o666, asyncSearchTmpFile)
	info.infoSize.Store(int64(len(b)))
	as.requests[id] = info
}

// createDataDir creates dir data lazily to avoid creating extra folders.
func (as *AsyncSearcher) createDataDir() {
	as.createDirOnce.Do(func() {
		if err := os.MkdirAll(as.config.DataDir, 0o777); err != nil {
			panic(err)
		}
	})
}

func (as *AsyncSearcher) processRequest(asyncSearchID string, fracProvider fractionAcquirer) {
	as.doSearch(asyncSearchID, fracProvider)
	asyncSearchActiveSearches.Add(-1)
}

// buildIntervals splits [from, to] into consecutive non-overlapping intervals.
// produces at least one interval, so dataset with from==to still gets searched.
func buildIntervals(from, to seq.MID) []searchInterval {
	splitInterval := seq.DurationToMID(defaultSearchInterval)

	var intervals []searchInterval
	start := from
	for {
		end := start + splitInterval
		if end >= to {
			intervals = append(intervals, searchInterval{start, to})
			return intervals
		}
		intervals = append(intervals, searchInterval{start, end - 1})
		start = end
	}
}

func countIntervals(from, to seq.MID) int {
	splitInterval := seq.DurationToMID(defaultSearchInterval)
	// return at least 1 to match buildIntervals
	return max(int((to-from+splitInterval-1)/splitInterval), 1)
}

func intervalName(interval searchInterval) string {
	return fmt.Sprintf("%d-%d", interval[0], interval[1])
}

func (as *AsyncSearcher) doSearch(id string, fracProvider fractionAcquirer) {
	qprPaths, err := as.findQPRs(id)
	if err != nil {
		panic(fmt.Errorf("can't find QPRs for id %q: %s", id, err))
	}

	processedIntervals := make(map[string]struct{})
	for _, qprPath := range qprPaths {
		intervalName, err := intervalNameFromQPRPath(qprPath)
		if err != nil {
			logger.Fatal("cannot find previous QPRs", zap.Error(err))
		}
		processedIntervals[intervalName] = struct{}{}
	}

	info, ok := as.getSearchInfo(id)
	if !ok {
		panic(fmt.Errorf("BUG: can't find async search request for id %s", id))
	}
	defer info.cancel()

	logger.Info("starting async search request",
		zap.String("id", id),
		zap.Any("query", info.Request.Query),
		zap.Object("params", info.Request.Params),
	)

	// restore count of processed intervals
	info.intervalsDone.Store(int64(len(processedIntervals)))

	// AST can be nil in case of restarts.
	if info.Request.Params.AST == nil {
		ast, err := parser.ParseSeqQL(info.Request.Query, as.mp.GetMapping())
		if err != nil {
			panic(fmt.Errorf("BUG: search query must be valid: %s", err))
		}
		if err := ast.ValidateStreamPipes(); err != nil {
			panic(fmt.Errorf("BUG: search query must be valid: %s", err))
		}
		info.Request.Params.AST = ast.Root
	}

	intervals := buildIntervals(info.SearchFrom, info.SearchTo)
	for _, interval := range intervals {
		if _, ok := processedIntervals[intervalName(interval)]; ok {
			continue
		}
		if as.shouldStopSearch(id) {
			as.markSearchStopped(id)
			return
		}

		select {
		case as.rateLimit <- struct{}{}:
		case <-info.ctx.Done():
			as.markSearchStopped(id)
			return
		}
		if err := as.acquireAndProcessFracsInInterval(interval, info, fracProvider); err != nil {
			<-as.rateLimit
			if info.ctx.Err() != nil && errors.Is(err, context.Canceled) {
				// request is cancelled so context.Canceled is not a real error, don't store it
				as.markSearchStopped(id)
				return
			}
			as.markSearchError(id, err)
			return
		}
		as.incrementIntervalsDone(id)
		<-as.rateLimit
	}

	as.markSearchFinished(id)
}

// shouldStopSearch reports whether the search phase must stop before all
// intervals are processed: the request was canceled, expired, or removed.
func (as *AsyncSearcher) shouldStopSearch(id string) bool {
	info, ok := as.getSearchInfo(id)
	return !ok || info.Canceled() || info.Expired()
}

// shouldDropResults reports whether result files of the request are no longer
// needed: the request expired or was removed.
func (as *AsyncSearcher) shouldDropResults(id string) bool {
	info, ok := as.getSearchInfo(id)
	return !ok || info.Expired()
}

var errRequestRemoved = errors.New("async search request removed")

// markSearchFinished records successful completion: all intervals processed.
func (as *AsyncSearcher) markSearchFinished(id string) {
	as.updateSearchInfo(id, func(info *asyncSearchInfo) {
		info.Finished = true
		info.DoneAt = time.Now()
	})
}

// markSearchStopped records that the search was interrupted before completing:
// canceled by the user or expired mid-way.
func (as *AsyncSearcher) markSearchStopped(id string) {
	as.updateSearchInfo(id, func(info *asyncSearchInfo) {
		if !info.Canceled() && !info.Expired() {
			return
		}
		info.Finished = true
		if info.CanceledAt.IsZero() {
			info.CanceledAt = time.Now()
		}
	})
}

// markSearchError records a processing failure: the request finishes with
// Error set, which also excludes it from merging.
func (as *AsyncSearcher) markSearchError(id string, err error) {
	as.updateSearchInfo(id, func(info *asyncSearchInfo) {
		info.Error = err.Error()
		info.Finished = true
	})
}

func (as *AsyncSearcher) CancelSearch(id string) {
	as.updateSearchInfo(id, func(info *asyncSearchInfo) {
		if info.Finished {
			return
		}
		if info.CanceledAt.IsZero() {
			info.CanceledAt = time.Now()
			info.cancel()
		}
	})
}

func (as *AsyncSearcher) DeleteSearch(id string) {
	as.CancelSearch(id)
	as.updateSearchInfo(id, func(info *asyncSearchInfo) {
		info.Request.Retention = 0
	})
}

func (as *AsyncSearcher) incrementIntervalsDone(id string) {
	info, ok := as.getSearchInfo(id)
	if !ok {
		return
	}
	info.intervalsDone.Add(1)
}

var qprMarshalBufPool util.BufferPool

func compressQPR(qpr *seq.QPR, cb func(compressed []byte) error) error {
	rawQPR := qprMarshalBufPool.Get()
	defer qprMarshalBufPool.Put(rawQPR)

	rawQPR.B = marshalQPR(qpr, rawQPR.B)

	compressed := bytespool.Acquire(len(rawQPR.B))
	defer bytespool.Release(compressed)

	level := getCompressLevel(len(rawQPR.B))
	compressed.B = zstd.CompressLevel(rawQPR.B, compressed.B, level)
	if err := cb(compressed.B); err != nil {
		return err
	}
	return nil
}

func (as *AsyncSearcher) acquireAndProcessFracsInInterval(
	interval searchInterval,
	searchInfo asyncSearchInfo,
	fracProvider fractionAcquirer,
) (err error) {
	params := searchInfo.Request.Params
	intervalName := intervalName(interval)

	fracs, release := fracProvider.AcquireFractionsInRange(interval[0], interval[1])
	defer release()

	qpr := &seq.QPR{}
	for _, f := range fracs {
		if err := searchInfo.ctx.Err(); err != nil {
			return err
		}
		fracQPR, err := as.processFrac(f, searchInfo, interval)
		if err != nil {
			return err
		}
		if fracQPR.Empty() {
			continue
		}
		seq.MergeQPRs(qpr, []*seq.QPR{fracQPR}, params.Limit, seq.MillisToMID(params.HistInterval), params.Order)
	}

	if qpr.Empty() {
		return nil
	}

	storeQPR := func(rawQPR []byte) error {
		du := int(searchInfo.qprsSize.Load() + searchInfo.infoSize.Load())
		if as.config.MaxSizePerRequest != 0 && du+len(rawQPR) > as.config.MaxSizePerRequest {
			return fmt.Errorf("cannot complete async search request since it requires more than %dMiB of memory", as.config.MaxSizePerRequest)
		}

		name := getQPRFilename(searchInfo.Request.ID, intervalName)
		fpath := path.Join(as.config.DataDir, name)
		util.MustWriteFileAtomic(fpath, rawQPR, 0o666, asyncSearchTmpFile)

		searchInfo.qprsSize.Add(int64(len(rawQPR)))
		return nil
	}
	if err := compressQPR(qpr, storeQPR); err != nil {
		return err
	}

	return nil
}

func (as *AsyncSearcher) processFrac(
	f frac.Fraction,
	info asyncSearchInfo,
	interval searchInterval,
) (qpr *seq.QPR, err error) {
	defer func() {
		if panicData := util.RecoverToError(recover(), asyncSearchPanics); panicData != nil {
			err = fmt.Errorf("async search panic during processFrac: %w", panicData)
		}
	}()

	// use interval's from and to
	info.Request.Params.From = interval[0]
	info.Request.Params.To = interval[1]
	return f.Search(info.ctx, info.Request.Params)
}

func getQPRFilename(id, intervalName string) string {
	// <request_id>.<intervalName>.qpr
	return id + "." + intervalName + asyncSearchExtQPR
}

func intervalNameFromQPRPath(qprPath string) (string, error) {
	filename := path.Base(qprPath)
	parts := strings.Split(filename, ".")
	if len(parts) != 3 {
		return "", fmt.Errorf("unknown qpr filename format: %s", qprPath)
	}
	// example path: a087f43f-40f6-49ae-8743-2fd7bef1dfd5.1769594748228000000-1769595048228000000.qpr
	// parts[0] is request ID
	// parts[1] is interval name
	// parts[2] is extension
	return parts[1], nil
}

func (as *AsyncSearcher) findQPRs(id string) ([]string, error) {
	des, err := os.ReadDir(as.config.DataDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading directory: %s", err)
	}
	var files []string
	appendQPRInfoFile := func(name string) error {
		if !strings.HasPrefix(name, id) {
			return nil
		}
		files = append(files, path.Join(as.config.DataDir, name))
		return nil
	}
	if err := util.VisitFilesWithExt(des, asyncSearchExtQPR, appendQPRInfoFile); err != nil {
		return nil, err
	}
	return files, nil
}

func loadAsyncRequests(dataDir string) (map[string]asyncSearchInfo, error) {
	des, err := os.ReadDir(dataDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return map[string]asyncSearchInfo{}, nil
		}
		return nil, err
	}

	areQPRsMerged := make(map[string]bool)
	loadMergedQPRsInfo := func(name string) error {
		parts := strings.Split(name, ".")
		if len(parts) != 2 {
			return fmt.Errorf("unknown mqpr filename format: %s", name)
		}
		requestID := parts[0]
		areQPRsMerged[requestID] = true
		return nil
	}
	if err := util.VisitFilesWithExt(des, asyncSearchExtMergedQPR, loadMergedQPRsInfo); err != nil {
		return nil, err
	}

	anyRemove := false
	removeMergedQPRs := func(name string) error {
		parts := strings.Split(name, ".")
		if len(parts) != 3 {
			return fmt.Errorf("unknown qpr filename format: %s", name)
		}
		requestID := parts[0]
		_, merged := areQPRsMerged[requestID]
		if !merged {
			return nil
		}
		fpath := path.Join(dataDir, name)
		util.RemoveFile(fpath)
		anyRemove = true
		return nil
	}
	if err := util.VisitFilesWithExt(des, asyncSearchExtQPR, removeMergedQPRs); err != nil {
		return nil, err
	}

	removeTmpFiles := func(name string) error {
		p := filepath.Join(dataDir, name)
		if err := os.Remove(p); err != nil {
			return fmt.Errorf("error removing temporary file: %s", err)
		}
		anyRemove = true
		return nil
	}
	if err := util.VisitFilesWithExt(des, asyncSearchTmpFile, removeTmpFiles); err != nil {
		return nil, err
	}
	if anyRemove {
		util.MustFsyncFile(dataDir)
	}

	qprsDuByID := make(map[string]int)
	infoDuByID := make(map[string]int)
	for _, de := range des {
		if de.IsDir() {
			continue
		}
		name := de.Name()
		ext := path.Ext(name)
		if ext != asyncSearchExtQPR && ext != asyncSearchExtMergedQPR && ext != asyncSearchExtInfo {
			continue
		}
		n := strings.IndexByte(name, '.')
		if n <= 0 {
			continue
		}
		id := name[:n]
		info, err := de.Info()
		if err != nil {
			return nil, fmt.Errorf("cannot get disk usage: %s", err)
		}
		size := int(info.Size())
		switch ext {
		case asyncSearchExtQPR, asyncSearchExtMergedQPR:
			qprsDuByID[id] += size
		case asyncSearchExtInfo:
			infoDuByID[id] = size
		default:
			panic("unreachable")
		}
	}

	requests := make(map[string]asyncSearchInfo)
	loadInfos := func(name string) error {
		parts := strings.Split(name, ".")
		if len(parts) != 2 {
			return fmt.Errorf("unknown info filename format: %s", name)
		}
		requestID := parts[0]
		b, err := os.ReadFile(path.Join(dataDir, name))
		if err != nil {
			return err
		}
		info := newAsyncSearchInfo(AsyncSearchRequest{})
		if err := json.Unmarshal(b, &info); err != nil {
			return fmt.Errorf("malformed async search info %q: %s", name, err)
		}

		if info.Version == 0 {
			info.Version = infoVersion1
		}
		if info.Version == infoVersion1 {
			info.Request.Params.From = seq.MillisToMID(uint64(info.Request.Params.From))
			info.Request.Params.To = seq.MillisToMID(uint64(info.Request.Params.To))
			info.Version = infoVersion2
		}
		if info.Version > infoVersion4 {
			return fmt.Errorf("unsupported async search info version %d in %q", info.Version, name)
		}

		if info.SearchFrom == 0 && info.SearchTo == 0 {
			// the search was created before SearchFrom and SearchTo fields were introduced, restore them
			info.SearchFrom = info.Request.Params.From
			info.SearchTo = info.Request.Params.To
		}

		info.merged.Store(areQPRsMerged[requestID])
		info.qprsSize.Store(int64(qprsDuByID[requestID]))
		info.infoSize.Store(int64(infoDuByID[requestID]))
		info.Request.ID = requestID
		requests[requestID] = info
		return nil
	}
	if err := util.VisitFilesWithExt(des, asyncSearchExtInfo, loadInfos); err != nil {
		return nil, err
	}

	return requests, nil
}

func notProcessedTasks(tasks map[string]asyncSearchInfo) []string {
	var toProcess []string
	for id := range tasks {
		task := tasks[id]
		if !task.Finished {
			toProcess = append(toProcess, id)
		}
	}

	// Sort tasks by start time, oldest first: they expire sooner and should be processed first.
	slices.SortFunc(toProcess, func(a, b string) int {
		left := tasks[a].StartedAt
		right := tasks[b].StartedAt
		if left.After(right) {
			return 1
		}
		if left.Equal(right) {
			return 0
		}
		return -1
	})

	return toProcess
}

type FetchSearchResultRequest struct {
	ID    string
	Limit int
	Order seq.DocsOrder
}

type AsyncSearchStatus byte

const (
	AsyncSearchStatusDone AsyncSearchStatus = iota
	AsyncSearchStatusInProgress
	AsyncSearchStatusError
	AsyncSearchStatusCanceled
)

type FetchSearchResultResponse struct {
	Status     AsyncSearchStatus
	QPR        seq.QPR
	CanceledAt time.Time
	Error      string

	StartedAt time.Time
	ExpiresAt time.Time
	DoneAt    time.Time

	IntervalsDone    int
	IntervalsInQueue int
	DiskUsage        int

	// Stuff that needed seq-db proxy to complete async search response.
	AggQueries   []processor.AggQuery
	HistInterval uint64

	Query     string
	From      seq.MID
	To        seq.MID
	Retention time.Duration
	WithDocs  bool
	Size      int64
}

func (as *AsyncSearcher) getRequestQPRsPaths(id string, info asyncSearchInfo) []string {
	if info.merged.Load() {
		return []string{path.Join(as.config.DataDir, id+asyncSearchExtMergedQPR)}
	}
	paths, err := as.findQPRs(id)
	if err != nil {
		logger.Fatal("can't load async search result", zap.String("id", id), zap.Error(err))
	}
	return paths
}

func (as *AsyncSearcher) FetchSearchResult(
	ctx context.Context,
	r FetchSearchResultRequest,
) (FetchSearchResultResponse, bool) {
	info, ok := as.getSearchInfo(r.ID)
	if !ok {
		return FetchSearchResultResponse{}, false
	}

	paths := as.getRequestQPRsPaths(r.ID, info)
	hist := seq.MillisToMID(info.Request.Params.HistInterval)
	qpr, _, loadErr := as.loadSearchResult(
		ctx, r.ID, paths, r.Limit, r.Order, hist, aggFuncs(info.Request.Params.AggQ),
	)

	intervalsDone, intervalsInQueue := getProgress(info)

	if info.Error != "" {
		qpr.Errors = append(qpr.Errors, seq.ErrorSource{
			ErrStr: info.Error,
		})
	}
	if loadErr != nil {
		qpr.Errors = append(qpr.Errors, seq.ErrorSource{
			ErrStr: loadErr.Error(),
		})
	}

	return FetchSearchResultResponse{
		Status:           info.Status(),
		QPR:              qpr,
		StartedAt:        info.StartedAt,
		ExpiresAt:        info.Expiration(),
		CanceledAt:       info.CanceledAt,
		DoneAt:           info.DoneAt,
		IntervalsDone:    intervalsDone,
		IntervalsInQueue: intervalsInQueue,
		DiskUsage:        int(info.infoSize.Load() + info.qprsSize.Load()),
		Error:            info.Error,
		AggQueries:       info.Request.Params.AggQ,
		HistInterval:     info.Request.Params.HistInterval,
		Query:            info.Request.Query,
		From:             info.Request.Params.From,
		To:               info.Request.Params.To,
		Retention:        info.Request.Retention,
		WithDocs:         info.Request.WithDocs,
		Size:             int64(info.Request.Params.Limit),
	}, true
}

func (as *AsyncSearcher) loadSearchResult(
	ctx context.Context,
	id string, qprsPaths []string, limit int, order seq.DocsOrder, histInterval seq.MID, aggFuncs []seq.AggFunc,
) (seq.QPR, int, error) {
	qpr := seq.QPR{}
	size := 0
	maxQprMemory := as.config.MaxQprMemory
	qprCompressionEstimated := false
	for _, qprPath := range qprsPaths {
		if ctx.Err() != nil {
			return seq.QPR{}, 0, ctx.Err()
		}
		if as.shouldDropResults(id) {
			return seq.QPR{}, 0, errRequestRemoved
		}
		compressedQPR, err := os.ReadFile(qprPath)
		if err != nil {
			if os.IsNotExist(err) {
				// the corresponding fraction may have been removed concurrently by retention,
				// so the qpr file may not exist
				continue
			}
			logger.Error("can't read async search result from file", zap.String("path", qprPath), zap.Error(err))
			return seq.QPR{}, 0, err
		}
		size += len(compressedQPR)
		qprRaw, err := zstd.Decompress(compressedQPR, nil)
		if err != nil {
			logger.Fatal("can't decompress async search result", zap.String("path", qprPath), zap.Error(err))
		}

		var tmp seq.QPR
		tail, err := unmarshalQPR(&tmp, qprRaw, limit, aggFuncs...)
		if err != nil {
			logger.Fatal("can't unmarshal async search result", zap.String("path", qprPath), zap.Error(err))
		}
		if len(tail) > 0 {
			logger.Fatal("unexpected tail when unmarshaling binary QPR", zap.String("path", qprPath))
		}
		seq.MergeQPRs(&qpr, []*seq.QPR{&tmp}, limit, histInterval, order)

		if maxQprMemory > 0 {
			memUsage := qpr.MemUsage()
			if memUsage > maxQprMemory && !qprCompressionEstimated {
				maxQprMemory = qpr.CompressForMemoryLimit(as.config.MaxQprMemory)
				qprCompressionEstimated = true
			}
			if memUsage > maxQprMemory {
				return seq.QPR{}, 0, fmt.Errorf(
					"%w: used %d bytes, limit %d",
					consts.ErrMemoryLimitExceeded,
					memUsage,
					maxQprMemory,
				)
			}
		}
	}
	return qpr, size, nil
}

func aggFuncs(queries []processor.AggQuery) []seq.AggFunc {
	result := make([]seq.AggFunc, len(queries))
	for i := range queries {
		result[i] = queries[i].Func
	}
	return result
}

var timeNow = time.Now

func (as *AsyncSearcher) startMaintenance(ctx context.Context) {
	const maintenanceInterval = 5 * time.Second
	util.RunEvery(ctx.Done(), maintenanceInterval, func() {
		logger.Info("async search maintenance iteration")
		now := timeNow()
		as.removeExpiredResults(now)
		as.merge(ctx)
		as.checkDiskUsage()
	})
}

func needMerge(info asyncSearchInfo) bool {
	return info.Finished && !info.merged.Load() && info.Error == ""
}

func (as *AsyncSearcher) merge(ctx context.Context) {
	var mergeJobs []mergeJob
	as.requestsMu.RLock()
	for id := range as.requests {
		info := as.requests[id]
		if !needMerge(info) {
			continue
		}
		if countIntervals(info.SearchFrom, info.SearchTo) < 2 {
			// Nothing to merge
			continue
		}
		mergeJobs = append(mergeJobs, mergeJob{
			ID:   id,
			Info: info,
		})
	}
	as.requestsMu.RUnlock()

	for id := range mergeJobs {
		if ctx.Err() != nil {
			return
		}
		job := mergeJobs[id]
		as.mergeQPRs(ctx, job)
	}
}

type mergeJob struct {
	ID   string
	Info asyncSearchInfo
}

func (as *AsyncSearcher) mergeQPRs(ctx context.Context, job mergeJob) {
	start := time.Now()

	paths, err := as.findQPRs(job.ID)
	if err != nil {
		as.markSearchError(job.ID, err)
		return
	}

	params := job.Info.Request.Params
	hist := seq.MillisToMID(params.HistInterval)

	qpr, sizeBefore, err := as.loadSearchResult(
		ctx, job.ID, paths, params.Limit, params.Order, hist, aggFuncs(params.AggQ),
	)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		if !errors.Is(err, errRequestRemoved) {
			as.markSearchError(job.ID, err)
		}
		return
	}
	mqprPath := path.Join(as.config.DataDir, job.ID+asyncSearchExtMergedQPR)
	var sizeAfter int
	storeMQPR := func(compressed []byte) error {
		sizeAfter = len(compressed)
		util.MustWriteFileAtomic(mqprPath, compressed, 0o666, asyncSearchTmpFile)
		return nil
	}
	if err := compressQPR(&qpr, storeMQPR); err != nil {
		logger.Error("can't merge async search result", zap.String("id", job.ID), zap.Error(err))
		return
	}

	if as.shouldDropResults(job.ID) {
		// the request has been removed concurrently, drop the just written result
		// so it doesn't become an orphan nobody will ever delete
		util.RemoveFile(mqprPath)
		return
	}

	job.Info.merged.Store(true)
	job.Info.qprsSize.Store(int64(sizeAfter))

	for _, qprPath := range paths {
		// Remove unnecessary QPRs since we have merged QPR result
		if err := os.Remove(qprPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			logger.Fatal("can't remove async search result", zap.Error(err))
		}
	}

	logger.Info("QPRs have been merged",
		zap.String("id", job.ID),
		zap.Float64("ratio", float64(sizeBefore)/float64(sizeAfter)),
		zap.Int("intervals", len(paths)),
		zap.Duration("took", time.Since(start)),
	)
}

func (as *AsyncSearcher) removeExpiredResults(now time.Time) {
	var toRemove, toCancel []string
	as.requestsMu.RLock()
	for id := range as.requests {
		r := as.requests[id]
		if !r.Expiration().Before(now) {
			continue
		}
		if r.Finished {
			// Request processing has been finished and the result should expire
			toRemove = append(toRemove, id)
			continue
		}
		// Edge case: we can't remove the request while the search is running,
		// so cancel this request and remove it later
		toCancel = append(toCancel, id)
	}
	as.requestsMu.RUnlock()

	for _, id := range toCancel {
		as.CancelSearch(id)
	}
	if len(toRemove) == 0 {
		return
	}

	as.requestsMu.Lock()
	// Exclude expired requests from Fetch
	for _, id := range toRemove {
		delete(as.requests, id)
	}
	as.requestsMu.Unlock()

	for _, id := range toRemove {
		qprPaths, err := as.findQPRs(id)
		if err != nil {
			logger.Fatal("can't load async search results", zap.String("id", id), zap.Error(err))
		}
		for _, qprPath := range qprPaths {
			util.RemoveFile(qprPath)
		}
		util.RemoveFile(path.Join(as.config.DataDir, id+asyncSearchExtMergedQPR))
		util.RemoveFile(path.Join(as.config.DataDir, id+asyncSearchExtInfo))
	}
	logger.Info("async search results have been removed", zap.Int("count", len(toRemove)), zap.Duration("took", time.Since(now)))
}

func (as *AsyncSearcher) checkDiskUsage() {
	as.requestsMu.RLock()
	defer as.requestsMu.RUnlock()

	infoDu := 0
	qprsDu := 0
	for id := range as.requests {
		r := as.requests[id]
		infoDu += int(r.infoSize.Load())
		qprsDu += int(r.qprsSize.Load())
	}
	asyncSearchDiskUsage.WithLabelValues("info").Set(float64(infoDu))
	asyncSearchDiskUsage.WithLabelValues("qpr").Set(float64(qprsDu))
	asyncSearchStoredRequests.Set(float64(len(as.requests)))

	du := infoDu + qprsDu
	if as.config.MaxSize != 0 && du >= as.config.MaxSize {
		as.readOnly.Store(true)
		logger.Error("disk usage limit exceeded, read-only mode enabled", zap.Int("current", du), zap.Int("limit", as.config.MaxSize))
		asyncSearchReadOnly.Set(1)
	} else {
		as.readOnly.Store(false)
		asyncSearchReadOnly.Set(0)
	}
}

type GetAsyncSearchesListRequest struct {
	Status *AsyncSearchStatus
	IDs    []string
}

type AsyncSearchesListItem struct {
	ID     string
	Status AsyncSearchStatus

	StartedAt  time.Time
	ExpiresAt  time.Time
	CanceledAt time.Time
	DoneAt     time.Time

	IntervalsDone    int
	IntervalsInQueue int
	DiskUsage        int

	// Search request info
	AggQueries   []processor.AggQuery
	HistInterval uint64
	Query        string
	From         seq.MID
	To           seq.MID
	Retention    time.Duration
	WithDocs     bool
	Size         int64
	Error        string
}

func (as *AsyncSearcher) GetAsyncSearchesList(r GetAsyncSearchesListRequest) []*AsyncSearchesListItem {
	idsMap := make(map[string]struct{})
	for _, id := range r.IDs {
		idsMap[id] = struct{}{}
	}

	as.requestsMu.RLock()
	defer as.requestsMu.RUnlock()

	var items []*AsyncSearchesListItem

	for id := range as.requests {
		info := as.requests[id]
		status := info.Status()

		// Filter by id
		if _, ok := idsMap[id]; !ok && len(idsMap) > 0 {
			continue
		}
		// Filter by status
		if r.Status != nil && status != *r.Status {
			continue
		}

		intervalsDone, intervalsInQueue := getProgress(info)

		items = append(items, &AsyncSearchesListItem{
			ID:               id,
			Status:           status,
			StartedAt:        info.StartedAt,
			ExpiresAt:        info.Expiration(),
			CanceledAt:       info.CanceledAt,
			DoneAt:           info.DoneAt,
			IntervalsDone:    intervalsDone,
			IntervalsInQueue: intervalsInQueue,
			DiskUsage:        int(info.infoSize.Load() + info.qprsSize.Load()),
			AggQueries:       info.Request.Params.AggQ,
			HistInterval:     info.Request.Params.HistInterval,
			Query:            info.Request.Query,
			From:             info.Request.Params.From,
			To:               info.Request.Params.To,
			Retention:        info.Request.Retention,
			WithDocs:         info.Request.WithDocs,
			Size:             int64(info.Request.Params.Limit),
			Error:            info.Error,
		})
	}

	// order by StartedAt DESC
	sort.Slice(items, func(i, j int) bool {
		return items[i].StartedAt.After(items[j].StartedAt)
	})

	return items
}

func getProgress(info asyncSearchInfo) (intervalsDone, intervalsInQueue int) {
	totalIntervals := countIntervals(info.SearchFrom, info.SearchTo)
	if info.Status() == AsyncSearchStatusDone || info.merged.Load() {
		return totalIntervals, 0
	}

	done := int(info.intervalsDone.Load())
	return done, max(totalIntervals-done, 0)
}
