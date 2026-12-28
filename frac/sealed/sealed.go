package sealed

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"

	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"

	"github.com/ozontech/seq-db/cache"
	"github.com/ozontech/seq-db/config"
	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/processor"
	"github.com/ozontech/seq-db/frac/sealed/lids"
	"github.com/ozontech/seq-db/frac/sealed/seqids"
	"github.com/ozontech/seq-db/frac/sealed/token"
	"github.com/ozontech/seq-db/frac/skipmask"
	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
	"github.com/ozontech/seq-db/util"
)

var _ frac.Fraction = (*Sealed)(nil)

type Sealed struct {
	Config *frac.Config

	BaseFileName string

	info *frac.Info

	docsFile  *os.File
	docsCache *cache.ConcurrentCache[[]byte]

	// Per-section index files and their readers (new split format only).
	tokenFile   *os.File
	offsetsFile *os.File
	idFile      *os.File
	lidFile     *os.File

	legacyFile *os.File

	skipMaskFile *os.File

	blocksData BlocksData
	indexCache *IndexCache

	initMu   *sync.RWMutex
	isInited bool

	readLimiter *storage.ReadLimiter

	// shit for testing
	PartialSuicideMode PSD
}

type PSD int // emulates hard shutdown on different stages of fraction deletion, used for tests

const (
	Off PSD = iota
	HalfRename
	HalfRemove
)

func NewSealed(
	baseFile string,
	readLimiter *storage.ReadLimiter,
	indexCache *IndexCache,
	docsCache *cache.ConcurrentCache[[]byte],
	info *frac.Info,
	cfg *frac.Config,
) *Sealed {
	f := &Sealed{
		initMu: &sync.RWMutex{},

		readLimiter: readLimiter,
		docsCache:   docsCache,
		indexCache:  indexCache,

		info:         info,
		BaseFileName: baseFile,
		Config:       cfg,

		PartialSuicideMode: Off,
	}

	// Fast path: if info cache has valid index size, skip opening the info file now.
	if info != nil && info.IndexOnDisk > 0 {
		return f
	}

	f.loadInfo()
	f.computeIndexSize()

	return f
}

func NewSealedPreloaded(
	baseFile string,
	preloaded *PreloadedData,
	rl *storage.ReadLimiter,
	indexCache *IndexCache,
	docsCache *cache.ConcurrentCache[[]byte],
	cfg *frac.Config,
) *Sealed {
	f := &Sealed{
		blocksData: preloaded.BlocksData,
		docsCache:  docsCache,
		indexCache: indexCache,

		initMu:   &sync.RWMutex{},
		isInited: true,

		readLimiter: rl,

		info:         preloaded.Info,
		BaseFileName: baseFile,
		Config:       cfg,
	}

	// Put token table built during sealing into the cache.
	_, _ = indexCache.TokenTable.Get(
		token.CacheKeyTable,
		cache.LoaderFunc[token.Table](func(uint32) (token.Table, int, error) {
			return preloaded.TokenTable, preloaded.TokenTable.Size(), nil
		}),
	)

	docsCountK := float64(f.info.DocsTotal) / 1000
	logger.Info("sealed fraction created from active",
		zap.String("frac", f.info.Name()),
		util.ZapMsTsAsESTimeStr("creation_time", f.info.CreationTime),
		zap.String("from", f.info.From.String()),
		zap.String("to", f.info.To.String()),
		util.ZapFloat64WithPrec("docs_k", docsCountK, 1),
	)

	f.info.MetaOnDisk = 0
	return f
}

func (f *Sealed) IsSingleIndex() bool {
	return f.info.BinaryDataVer < config.BinaryDataV3
}

func (f *Sealed) openIndexLegacy() {
	if f.legacyFile == nil {
		f.legacyFile = f.openFile(consts.IndexFileSuffix)
	}
}

func (f *Sealed) openIndex() {
	if f.IsSingleIndex() {
		// We have exactly one `.index` file for legacy sealed fractions.
		// So opening only this file is sufficient.
		f.openIndexLegacy()
		return
	}

	if f.tokenFile == nil {
		f.tokenFile = f.openFile(consts.TokenFileSuffix)
	}

	if f.offsetsFile == nil {
		f.offsetsFile = f.openFile(consts.OffsetsFileSuffix)
	}

	if f.idFile == nil {
		f.idFile = f.openFile(consts.IDFileSuffix)
	}

	if f.lidFile == nil {
		f.lidFile = f.openFile(consts.LIDFileSuffix)
	}
}

func (f *Sealed) openFile(suffix string) *os.File {
	name := f.BaseFileName + suffix

	file, err := os.Open(name)
	if err != nil {
		logger.Fatal(
			"cannot open file",
			zap.String("file", name),
			zap.Error(err),
		)
	}

	return file
}

func (f *Sealed) openDocs() {
	if f.docsFile != nil {
		return
	}

	var err error
	f.docsFile, err = os.Open(f.BaseFileName + consts.SdocsFileSuffix)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			logger.Fatal(
				"can't open sdocs file",
				zap.String("frac", f.BaseFileName),
				zap.Error(err),
			)
		}

		f.docsFile, err = os.Open(f.BaseFileName + consts.DocsFileSuffix)
		if err != nil {
			logger.Fatal(
				"can't open docs file",
				zap.String("frac", f.BaseFileName),
				zap.Error(err),
			)
		}
	}
}

func (f *Sealed) loadInfo() {
	if err := f.tryLoadInfo(); err != nil {
		logger.Warn(
			"cannot open single info file, falling back to legacy index",
			zap.String("fraction", f.BaseFileName),
			zap.Error(err),
		)
		f.tryLoadLegacyInfo()
	}
}

func (f *Sealed) tryLoadInfo() error {
	infoFile, err := os.Open(f.BaseFileName + consts.InfoFileSuffix)
	if err != nil {
		return err
	}
	defer infoFile.Close()

	if f.info, err = loadInfo(infoFile); err != nil {
		logger.Fatal("error loading info", zap.String("fraction", f.BaseFileName), zap.Error(err))
	}
	return nil
}

func (f *Sealed) tryLoadLegacyInfo() {
	f.openIndexLegacy()

	reader := storage.NewIndexReader(
		f.readLimiter, f.legacyFile.Name(), f.legacyFile,
		cache.NewSession(f.indexCache.LegacyRegistry),
	)

	var err error
	if f.info, err = loadInfoLegacy(reader); err != nil {
		logger.Fatal("error loading legacy info", zap.String("fraction", f.BaseFileName), zap.Error(err))
	}
}

func (f *Sealed) init(full bool) error {
	f.initMu.Lock()
	defer f.initMu.Unlock()

	f.openDocs()
	f.openIndex()

	if err := f.openSkipMask(); err != nil {
		return err
	}

	if f.isInited || !full {
		return nil
	}

	if f.IsSingleIndex() {
		(&LegacyLoader{}).Load(
			&f.blocksData, f.info,
			storage.NewIndexReader(
				f.readLimiter, f.legacyFile.Name(), f.legacyFile,
				cache.NewSession(f.indexCache.LegacyRegistry),
			),
		)

		f.isInited = true
		return nil
	}

	(&Loader{}).Load(&f.blocksData, f.info, f.indexReaders())
	f.isInited = true

	return nil
}

func (f *Sealed) openSkipMask() error {
	if f.skipMaskFile != nil || len(f.info.SkipMasks) == 0 {
		return nil
	}

	file, err := os.Open(f.BaseFileName + consts.SkipMaskFileSuffix)
	if err != nil {
		return fmt.Errorf("open skip mask file: %w", err)
	}

	f.skipMaskFile = file
	return nil
}

// Offload saves all index files and docs to remote storage.
func (f *Sealed) Offload(ctx context.Context, u storage.Uploader) error {
	if err := f.init(false); err != nil {
		return err
	}

	files := map[RemoteFileRole]storage.ImmutableFile{
		RemoteFileDocs: f.docsFile,
	}

	if f.skipMaskFile != nil {
		files[RemoteFileSkipmask] = f.skipMaskFile
	}

	if f.IsSingleIndex() {
		files[RemoteFileIndex] = f.legacyFile
		return f.offloadFiles(ctx, u, files)
	}

	infoFile, err := os.Open(f.BaseFileName + consts.InfoFileSuffix)
	if err != nil {
		return err
	}
	defer infoFile.Close()

	files[RemoteFileInfo] = infoFile
	files[RemoteFileTokens] = f.tokenFile
	files[RemoteFileOffsets] = f.offsetsFile
	files[RemoteFileIDs] = f.idFile
	files[RemoteFileLIDs] = f.lidFile

	return f.offloadFiles(ctx, u, files)
}

func (f *Sealed) offloadFiles(ctx context.Context, u storage.Uploader, files map[RemoteFileRole]storage.ImmutableFile) error {
	writer, err := newRemoteVersionWriter(f.BaseFileName, f.info, nil, files)
	if err != nil {
		return err
	}

	g, gctx := errgroup.WithContext(ctx)
	for role := range files {
		g.Go(func() error { return writer.upload(gctx, u, role) })
	}
	if err := g.Wait(); err != nil {
		return err
	}

	return writer.Publish()
}

func (f *Sealed) Release() {
	_ = f.init(false)

	indexFiles := []*os.File{
		f.docsFile,
		f.tokenFile,
		f.offsetsFile,
		f.idFile,
		f.lidFile,
		f.skipMaskFile,
	}

	if f.IsSingleIndex() {
		indexFiles = []*os.File{
			f.docsFile,
			f.legacyFile,
			f.skipMaskFile,
		}
	}

	for _, file := range indexFiles {
		if file != nil {
			if err := file.Close(); err != nil {
				logger.Error(
					"can't close file",
					zap.String("file", file.Name()),
					zap.Error(err),
				)
			}
		}
	}

	f.docsCache.Release()
	f.indexCache.Release()
}

func (f *Sealed) Suicide() {
	f.Release()

	// Rename docs atomically first — this commits the intent to delete.
	oldPath := f.BaseFileName + consts.DocsFileSuffix
	newPath := f.BaseFileName + consts.DocsDelFileSuffix
	if err := os.Rename(oldPath, newPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		logger.Error(
			"can't rename docs file",
			zap.String("old", oldPath),
			zap.String("new", newPath),
			zap.Error(err),
		)
	}

	oldPath = f.BaseFileName + consts.SdocsFileSuffix
	newPath = f.BaseFileName + consts.SdocsDelFileSuffix
	if err := os.Rename(oldPath, newPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		logger.Error(
			"can't rename sdocs file",
			zap.String("old", oldPath),
			zap.String("new", newPath),
			zap.Error(err),
		)
	}

	if f.PartialSuicideMode == HalfRename {
		return
	}

	// Delete all index files directly (they are regenerable; no atomic rename needed).
	indexSuffixes := []string{
		consts.InfoFileSuffix,
		consts.TokenFileSuffix,
		consts.OffsetsFileSuffix,
		consts.IDFileSuffix,
		consts.LIDFileSuffix,
		consts.SkipMaskFileSuffix,
	}

	if f.IsSingleIndex() {
		indexSuffixes = []string{
			consts.IndexFileSuffix,
			consts.SkipMaskFileSuffix,
		}
	}

	for _, suffix := range indexSuffixes {
		if err := os.Remove(f.BaseFileName + suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
			logger.Error(
				"can't remove index file",
				zap.String("file", f.BaseFileName+suffix),
				zap.Error(err),
			)
		}
	}

	if err := os.Remove(f.BaseFileName + consts.DocsDelFileSuffix); err != nil && !errors.Is(err, os.ErrNotExist) {
		logger.Error(
			"can't remove docs del file",
			zap.String("frac", f.BaseFileName),
			zap.Error(err),
		)
	}

	if f.PartialSuicideMode == HalfRemove {
		return
	}

	if err := os.Remove(f.BaseFileName + consts.SdocsDelFileSuffix); err != nil && !errors.Is(err, os.ErrNotExist) {
		logger.Error(
			"can't remove sdocs del file",
			zap.String("frac", f.BaseFileName),
			zap.Error(err),
		)
	}

}

func (f *Sealed) String() string {
	return frac.FractionToString(f, "sealed")
}

func (f *Sealed) Fetch(ctx context.Context, ids []seq.ID, noSkipMasks bool) ([][]byte, error) {
	dp, err := f.createDataProvider(ctx)
	if err != nil {
		return nil, err
	}
	defer dp.release()
	return dp.Fetch(ids, noSkipMasks)
}

func (f *Sealed) Search(ctx context.Context, params processor.SearchParams) (*seq.QPR, error) {
	dp, err := f.createDataProvider(ctx)
	if err != nil {
		return nil, err
	}
	defer dp.release()
	return dp.Search(params)
}

func (f *Sealed) FindLIDs(ctx context.Context, ids []seq.ID) ([]seq.LID, error) {
	dp, err := f.createDataProvider(ctx)
	if err != nil {
		return nil, err
	}
	defer dp.release()

	return dp.FindLIDs(ids)
}

func (f *Sealed) createDataProvider(ctx context.Context) (*sealedDataProvider, error) {
	if err := f.init(true); err != nil {
		return nil, fmt.Errorf("can't init fraction: %w", err)
	}

	ir := f.indexReaders()
	dp := &sealedDataProvider{
		ctx:               ctx,
		exprTIDsCache:     cache.NewSession(f.indexCache.ExprTIDs),
		fractionTypeLabel: "sealed",

		info:       f.info,
		config:     f.Config,
		docsReader: f.docsReader(),

		lidsTable:  f.blocksData.LIDsTable,
		lidsLoader: lids.NewLoader(f.info.BinaryDataVer, &ir.LID, cache.NewSession(f.indexCache.LIDs)),

		tokenBlockLoader: token.NewBlockLoader(f.BaseFileName, f.Info().BinaryDataVer, &ir.Token, cache.NewSession(f.indexCache.Tokens)),
		tokenTableLoader: token.NewTableLoader(f.BaseFileName, f.Info().BinaryDataVer, f.IsSingleIndex(), &ir.Token, cache.NewSession(f.indexCache.TokenTable)),

		idsTable: &f.blocksData.IDsTable,
		idsProvider: seqids.NewProvider(
			&ir.ID,
			cache.NewSession(f.indexCache.MIDs),
			cache.NewSession(f.indexCache.RIDs),
			cache.NewSession(f.indexCache.Params),
			&f.blocksData.IDsTable,
			f.info.BinaryDataVer,
		),
	}

	if len(f.info.SkipMasks) > 0 {
		loader := skipmask.NewLoader(f.skipMaskFile, f.readLimiter, f.indexCache.SkipMaskHeaders, f.indexCache.SkipMaskLIDs)
		if _, err := loader.GetHeaders(); err != nil {
			return nil, fmt.Errorf("can't load skip mask union: %w", err)
		}
		dp.skipMaskLoader = loader
	}

	return dp, nil
}

func (f *Sealed) Info() *frac.Info {
	return f.info
}

// SkipMaskLIDs returns the committed skipmask union of the fraction.
//
// The skipmask file is opened lazily, and the method may be called before the
// first search (e.g. by a skip mask commit), so it calls openSkipMask instead
// of the full init: docs and index tables are not needed to read the union.
// openSkipMask runs under initMu, so the file is opened once and does not
// race with init. The file is read outside the lock: reading it must not
// hold init, which the searches of the same fraction wait for.
func (f *Sealed) SkipMaskLIDs() ([]seq.LID, error) {
	f.initMu.Lock()
	err := f.openSkipMask()
	file := f.skipMaskFile
	f.initMu.Unlock()

	if err != nil {
		return nil, err
	}
	if file == nil {
		return nil, nil
	}

	return skipmask.ReadAll(file, f.readLimiter)
}

func (f *Sealed) Contains(id seq.MID) bool {
	return f.info.IsIntersecting(id, id)
}

func (f *Sealed) IsIntersecting(from, to seq.MID) bool {
	return f.info.IsIntersecting(from, to)
}

func (f *Sealed) indexReaders() IndexReaders {
	if f.IsSingleIndex() {
		r := storage.NewIndexReader(
			f.readLimiter, f.legacyFile.Name(), f.legacyFile,
			cache.NewSession(f.indexCache.LegacyRegistry),
		)
		return IndexReaders{Token: r, Offsets: r, ID: r, LID: r}
	}

	return IndexReaders{
		Token: storage.NewIndexReader(
			f.readLimiter, f.tokenFile.Name(), f.tokenFile,
			cache.NewSession(f.indexCache.TokenRegistry),
		),

		Offsets: storage.NewIndexReader(
			f.readLimiter, f.offsetsFile.Name(), f.offsetsFile,
			cache.NewSession(f.indexCache.OffsetsRegistry),
		),

		ID: storage.NewIndexReader(
			f.readLimiter, f.idFile.Name(), f.idFile,
			cache.NewSession(f.indexCache.IDRegistry),
		),

		LID: storage.NewIndexReader(
			f.readLimiter, f.lidFile.Name(), f.lidFile,
			cache.NewSession(f.indexCache.LIDRegistry),
		),
	}
}

func (f *Sealed) docsReader() storage.DocsReader {
	return storage.NewDocsReader(
		f.readLimiter, f.docsFile,
		f.docsCache, f.blocksData.BlocksOffsets,
	)
}

// skipMaskSize returns the size of the skip mask union file of the fraction,
// or zero if the fraction has none.
func (f *Sealed) skipMaskSize() int64 {
	st, err := os.Stat(f.BaseFileName + consts.SkipMaskFileSuffix)
	if errors.Is(err, os.ErrNotExist) {
		return 0
	}
	if err != nil {
		logger.Fatal(
			"can't stat skip mask file",
			zap.String("file", f.BaseFileName+consts.SkipMaskFileSuffix),
			zap.Error(err),
		)
	}

	return st.Size()
}

// computeIndexOnDisk returns the total on-disk size of index files for a local fraction.
func (f *Sealed) computeIndexSize() {
	f.openIndex()

	f.info.IndexOnDisk = f.info.InfoOnDisk
	files := []*os.File{
		f.tokenFile,
		f.offsetsFile,
		f.idFile,
		f.lidFile,
	}

	if f.IsSingleIndex() {
		f.info.IndexOnDisk = 0
		files = []*os.File{
			f.legacyFile,
		}
	}

	for _, file := range files {
		st, err := file.Stat()
		if err != nil {
			logger.Fatal(
				"can't stat index file",
				zap.String("file", file.Name()),
				zap.Error(err),
			)
		}

		f.info.IndexOnDisk += uint64(st.Size())
	}

	f.info.IndexOnDisk += uint64(f.skipMaskSize())
}

func loadInfoLegacy(infoReader storage.IndexReader) (*frac.Info, error) {
	block, _, err := infoReader.ReadIndexBlock(0, nil)
	if err != nil {
		return nil, fmt.Errorf("cannot read info block: %w", err)
	}

	var bi BlockInfo
	if err := bi.Unpack(block); err != nil {
		return nil, fmt.Errorf("cannot unpack info block: %w", err)
	}

	return bi.Info, nil
}

func loadInfo(r interface {
	io.ReaderAt
	Stat() (os.FileInfo, error)
},
) (*frac.Info, error) {
	stat, err := r.Stat()
	if err != nil {
		return nil, fmt.Errorf("cannot stat info file: %w", err)
	}

	block := make([]byte, stat.Size())
	if _, err := r.ReadAt(block, io.SeekStart); err != nil {
		return nil, fmt.Errorf("cannot read info block: %w", err)
	}

	var bi BlockInfo
	if err := bi.Unpack(block); err != nil {
		return nil, fmt.Errorf("cannot unpack info block: %w", err)
	}

	return bi.Info, nil
}
