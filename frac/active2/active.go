package active2

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/cespare/xxhash/v2"

	"github.com/ozontech/seq-db/cache"
	"github.com/ozontech/seq-db/config"
	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/active"
	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/metric/stopwatch"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
	"github.com/ozontech/seq-db/util"
)

// Active is the new active fraction: it appends raw documents and metadata
// blocks to disk, indexes metadata into in-memory indexes and merges them
// in the background.
type Active struct {
	BaseFileName string

	info *frac.Info

	Config *frac.Config

	docsFile *os.File
	walFile  *os.File
	writer   *active.ActiveWriter

	readLimiter *storage.ReadLimiter
	docsCache   *cache.ConcurrentCache[[]byte]
	walReader   *storage.WalReader

	bulkMu     sync.Mutex
	bulkHashes map[uint64]struct{} // payload hashes of the appended bulks

	indexer *Indexer
	indexes *memIndexPool
	merger  *mergeManager
}

func NewActive(
	baseFileName string,
	cfg *frac.Config,
	readLimiter *storage.ReadLimiter,
	docsCache *cache.ConcurrentCache[[]byte],
	indexerWorkers, mergerWorkers int,
) *Active {
	docsFile, docsSize := mustOpenFile(baseFileName + consts.DocsFileSuffix)
	walFile, walSize := mustOpenFile(baseFileName + consts.WalFileSuffix)

	f := &Active{
		BaseFileName: baseFileName,

		info: frac.NewInfo(baseFileName, docsSize, walSize),

		Config: cfg,

		docsFile: docsFile,
		walFile:  walFile,
		writer:   active.NewActiveWriter(docsFile, walFile, int64(docsSize), int64(walSize), config.SkipFsync),

		readLimiter: readLimiter,
		docsCache:   docsCache,
	}
	walReader, err := storage.NewWalReader(f.readLimiter, walFile, baseFileName)
	if err != nil {
		logger.Fatal("failed to initialize WAL reader", zap.String("fraction", baseFileName), zap.Error(err))
	}
	f.walReader = walReader
	f.indexes = NewIndexPool(f.info)
	f.indexer = NewIndexer(NewWorkersLimiter(indexerWorkers), f.indexes.AllocBlock)
	f.merger = newMergeManager(f.indexes, NewWorkersLimiter(mergerWorkers))
	f.bulkHashes = make(map[uint64]struct{}, 1000)

	logger.Info("active fraction created", zap.String("fraction", baseFileName))

	return f
}

// Append writes the document and metadata blocks of a bulk to disk and
// starts asynchronous indexing of the metadata; wg is released by the
// indexing callback.
func (f *Active) Append(docs, meta []byte, wg *sync.WaitGroup) error {
	sw := stopwatch.New()
	ma := sw.Start("append")

	if !validWalBlock(meta) {
		ma.Stop()
		return errors.New("cannot append an invalid wal block")
	}

	// identical bulks are dropped before writing and indexing
	if !f.addBulkHash(xxhash.Sum64(storage.WalBlock(meta).Payload())) {
		logger.Warn("a duplicate bulk has been detected", zap.String("fraction", f.info.Name()))
		ma.Stop()
		wg.Done()
		return nil
	}

	if err := f.writer.Write(storage.DocBlock(docs), storage.WalBlock(meta), sw); err != nil {
		ma.Stop()
		return err
	}

	mi := sw.Start("send_to_indexer")
	f.indexer.Index(storage.WalBlock(meta), func(idx *memIndex, err error) {
		f.AddIndex(idx, uint64(len(docs)), uint64(len(meta)), err)
		wg.Done()
	})
	mi.Stop()

	ma.Stop()
	sw.Export(active.BulkStagesSeconds)
	return nil
}

// addBulkHash registers the bulk payload hash and reports whether the bulk
// is new; duplicates must not be written or indexed.
func (f *Active) addBulkHash(hash uint64) bool {
	f.bulkMu.Lock()
	defer f.bulkMu.Unlock()

	if _, ok := f.bulkHashes[hash]; ok {
		return false
	}
	f.bulkHashes[hash] = struct{}{}
	return true
}

func (f *Active) AddIndex(idx *memIndex, docsLen, metaLen uint64, err error) {
	if err != nil {
		logger.Fatal("bulk indexing error", zap.Error(err))
	}
	f.indexes.Add(idx, docsLen, metaLen)
	f.merger.requestMerge()
}

// Replay re-indexes metadata blocks from the wal file after a restart.
func (f *Active) Replay(ctx context.Context) error {
	logger.Info("start replaying WAL file...", zap.String("name", f.info.Name()))

	t := time.Now()

	// the pool updates the shared info concurrently, so read its fields
	// once: meta on disk comes from the files and does not grow during replay
	metaOnDisk := f.indexes.Info().MetaOnDisk
	step := metaOnDisk / 10
	next := step

	wg := sync.WaitGroup{}
	var corruptions uint64

	for entry := range f.walReader.Entries() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		if entry.Err != nil {
			return entry.Err
		}
		corruptions = entry.Corruptions

		if entry.ContainsData {
			// duplicated wal entries are re-indexed as any other bulk source
			if !f.addBulkHash(xxhash.Sum64(entry.Data.Payload())) {
				continue
			}

			if uint64(entry.Offset) > next {
				next += step
				progress := float64(uint64(entry.Offset)) / float64(metaOnDisk) * 100
				logger.Info("replaying batch, meta",
					zap.String("name", f.info.Name()),
					zap.Int64("from", entry.Offset),
					zap.Int64("to", entry.Offset+entry.Size),
					zap.Uint64("target", metaOnDisk),
					util.ZapFloat64WithPrec("progress_percentage", progress, 2),
				)
			}

			wg.Add(1)
			// docs and meta sizes are already accounted in info from the
			// files on disk, only the index has to be rebuilt
			f.indexer.Index(entry.Data, func(idx *memIndex, err error) {
				f.AddIndex(idx, 0, 0, err)
				wg.Done()
			})
		}
	}

	wg.Wait()
	if corruptions > 0 {
		if err := f.backupCorruptedFiles(); err != nil {
			logger.Error("failed to copy a corrupted WAL file",
				zap.String("name", f.info.Name()),
				zap.Error(err),
			)
		}
	}

	info := f.indexes.Info()
	tookSeconds := util.DurationToUnit(time.Since(t), "s")
	throughputRaw := util.SizeToUnit(info.DocsRaw, "mb") / tookSeconds
	throughputMeta := util.SizeToUnit(info.MetaOnDisk, "mb") / tookSeconds
	logger.Info("active fraction replayed",
		zap.String("name", f.info.Name()),
		zap.Uint32("docs_total", info.DocsTotal),
		util.ZapUint64AsSizeStr("docs_size", info.DocsOnDisk),
		util.ZapFloat64WithPrec("took_s", tookSeconds, 1),
		util.ZapFloat64WithPrec("throughput_raw_mb_sec", throughputRaw, 1),
		util.ZapFloat64WithPrec("throughput_meta_mb_sec", throughputMeta, 1),
	)
	return nil
}

// backupCorruptedFiles saves wal and docs file in a directory with corrupted
// files for later analysis.
func (f *Active) backupCorruptedFiles() error {
	brokenDir := filepath.Join(filepath.Dir(f.BaseFileName), consts.BrokenDir)
	if err := os.MkdirAll(brokenDir, 0o777); err != nil && !os.IsExist(err) {
		return fmt.Errorf("create dir %s, err: %w", brokenDir, err)
	}

	fracName := filepath.Base(f.BaseFileName)

	walSrc := f.BaseFileName + consts.WalFileSuffix
	walDst := filepath.Join(brokenDir, fracName+consts.WalFileSuffix)
	if err := util.CopyFile(walSrc, walDst); err != nil {
		return fmt.Errorf("copy from %s to %s, err: %w", walSrc, walDst, err)
	}

	docSrc := f.BaseFileName + consts.DocsFileSuffix
	docDst := filepath.Join(brokenDir, fracName+consts.DocsFileSuffix)
	if err := util.CopyFile(docSrc, docDst); err != nil {
		return fmt.Errorf("copy from %s to %s, err: %w", docSrc, docDst, err)
	}

	return nil
}

// SetEpoch sets the fraction epoch, the caller assigns it before sealing.
func (f *Active) SetEpoch(epoch uint64) {
	f.indexes.SetEpoch(epoch)
}

// Release stops background workers and frees resources, keeping the docs
// file for reuse by the sealed fraction. The wal file is removed unless
// Config.KeepWalFile is set.
// The caller must wait for all pending Appends before releasing.
func (f *Active) Release() {
	f.releaseMem()

	if !f.Config.KeepWalFile {
		util.RemoveFile(f.walFile.Name())
	}
}

// Suicide stops the fraction and removes all its files.
func (f *Active) Suicide() {
	f.releaseMem()

	util.RemoveFile(f.walFile.Name())
	util.RemoveFile(f.docsFile.Name())
	util.RemoveFile(f.BaseFileName + consts.SdocsFileSuffix)
}

func (f *Active) releaseMem() {
	f.merger.Stop()
	f.writer.Stop()
	f.indexes.Release()

	f.walFile.Close()
	f.docsFile.Close()
}

func validWalBlock(data []byte) bool {
	return storage.IsWalBlock(data) && storage.WalBlock(data).IsCorrect()
}

var _ frac.Fraction = (*Active)(nil)

func (f *Active) Info() *frac.Info {
	return f.indexes.Info()
}

func (f *Active) Contains(mid seq.MID) bool {
	return f.indexes.Info().IsIntersecting(mid, mid)
}

func (f *Active) IsIntersecting(from, to seq.MID) bool {
	return f.indexes.Info().IsIntersecting(from, to)
}

func (f *Active) FindLIDs(_ context.Context, _ []seq.ID) ([]seq.LID, error) {
	return nil, nil
}

func (f *Active) NewSealingSource() (*SealingSource, func()) {
	f.merger.ForceMergeAll()

	snap, release := f.indexes.Snapshot()
	if len(snap.indexes) == 0 {
		release()
		return nil, func() {}
	}

	info := *snap.info
	src := NewSealingSource(&info, snap.indexes[0], snap.blocksOffsets)
	src.docsReader = storage.NewDocsReader(f.readLimiter, f.docsFile, nil, snap.blocksOffsets)
	return src, release
}

func mustOpenFile(name string) (*os.File, uint64) {
	file, err := os.OpenFile(name, os.O_CREATE|os.O_RDWR, 0o776)
	if err != nil {
		logger.Fatal("cannot open file", zap.String("file", name), zap.Error(err))
	}
	stat, err := file.Stat()
	if err != nil {
		logger.Fatal("cannot stat file", zap.String("file", name), zap.Error(err))
	}
	return file, uint64(stat.Size())
}
