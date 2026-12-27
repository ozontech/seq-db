package sealed

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"go.uber.org/zap"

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
	"github.com/ozontech/seq-db/storage/s3"
	"github.com/ozontech/seq-db/util"
)

var _ frac.Fraction = (*Remote)(nil)

// Remote fraction is a fraction that is backed by remote storage.
//
// Structure of [Remote] fraction is almost identical to the [Sealed] one.
// In fact, they share the same on-disk binary layout, access methods and any other logic,
// but having [Remote] fraction allows us to easily distinguish between local and remote fractions.
type Remote struct {
	ctx context.Context

	Config *frac.Config

	BaseFileName string

	info *frac.Info

	manifest *remoteManifest

	docsFile  storage.ImmutableFile
	docsCache *cache.ConcurrentCache[[]byte]

	// Per-section index files (new split format only).
	tokenFile   storage.ImmutableFile
	offsetsFile storage.ImmutableFile
	idFile      storage.ImmutableFile
	lidFile     storage.ImmutableFile

	legacyFile storage.ImmutableFile

	skipMaskFile storage.ImmutableFile

	indexCache *IndexCache

	initMu     *sync.RWMutex
	isInited   bool
	blocksData BlocksData

	s3cli       *s3.Client
	readLimiter *storage.ReadLimiter
}

func NewRemote(
	ctx context.Context,
	baseFile string,
	readLimiter *storage.ReadLimiter,
	indexCache *IndexCache,
	docsCache *cache.ConcurrentCache[[]byte],
	info *frac.Info,
	cfg *frac.Config,
	s3cli *s3.Client,
) *Remote {
	f := &Remote{
		ctx: ctx,

		initMu: &sync.RWMutex{},

		readLimiter: readLimiter,
		docsCache:   docsCache,
		indexCache:  indexCache,

		info:         info,
		BaseFileName: baseFile,
		Config:       cfg,

		s3cli: s3cli,
	}

	// A remote manifest is authoritative even when the fraction-info cache has a valid index size.
	// Cached info can skip loading legacy metadata.
	cached := info != nil && info.IndexOnDisk > 0
	loaded, err := f.tryLoadLocal(cached)
	if err != nil {
		logger.Fatal(
			"cannot load local remote fraction metadata",
			zap.String("fraction", filepath.Base(f.BaseFileName)),
			zap.Error(err),
		)
	}
	if loaded {
		if f.manifest == nil && f.info.IndexOnDisk == 0 {
			f.computeIndexSize()
		}
		return f
	}

	if err := f.loadInfo(); err != nil {
		// FIXME(dkharms): For now almost any availability issues with S3 will cause seq-db to panic
		// during initialisation phase. I wrote a small proposal on how we can reduce impact of such
		// events. https://github.com/ozontech/seq-db/issues/92
		logger.Fatal(
			"cannot open info file: any subsequent operation will fail",
			zap.String("fraction", filepath.Base(f.BaseFileName)),
			zap.Error(err),
		)
	}
	f.computeIndexSize()

	return f
}

// NewRemoteZombie creates a stub for a fraction pending remote deletion
// (offloading interrupted before commit, or deletion interrupted mid-way).
// It uses a local manifest when available, otherwise legacy object keys,
// and never reaches S3 during initialization.
func NewRemoteZombie(
	ctx context.Context,
	baseFile string,
	s3cli *s3.Client,
) *Remote {
	f := &Remote{
		ctx:          ctx,
		initMu:       &sync.RWMutex{},
		docsCache:    cache.NewConcurrentCache[[]byte](nil, nil),
		indexCache:   NewIndexCache(),
		info:         &frac.Info{Path: baseFile},
		BaseFileName: baseFile,
		s3cli:        s3cli,
	}
	f.tryLoadZombieManifest()
	return f
}

func (f *Remote) tryLoadZombieManifest() {
	for _, suffix := range []string{
		consts.RemoteFractionDeletingSuffix,
		consts.RemoteFractionTmpSuffix,
	} {
		data, err := os.ReadFile(f.BaseFileName + suffix)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				logger.Warn(
					"cannot read local remote zombie metadata",
					zap.String("fraction", filepath.Base(f.BaseFileName)),
					zap.Error(err),
				)
			}
			continue
		}

		if !hasRemoteManifestMagic(data) {
			continue
		}

		manifest, err := parseRemoteManifest(data)
		if err != nil {
			logger.Warn(
				"cannot parse local remote zombie manifest",
				zap.String("fraction", filepath.Base(f.BaseFileName)),
				zap.Error(err),
			)
			continue
		}
		if manifest.Info.Name() != filepath.Base(f.BaseFileName) {
			logger.Warn(
				"remote zombie manifest fraction name does not match",
				zap.String("fraction", filepath.Base(f.BaseFileName)),
				zap.String("manifest_fraction", manifest.Info.Name()),
			)
			continue
		}

		f.manifest = manifest
		f.info = manifest.Info
		return
	}
}

func (f *Remote) Contains(mid seq.MID) bool {
	return f.info.IsIntersecting(mid, mid)
}

func (f *Remote) Fetch(ctx context.Context, ids []seq.ID, noSkipMasks bool) ([][]byte, error) {
	dp, err := f.createDataProvider(ctx)
	if err != nil {
		return nil, err
	}
	defer dp.release()

	return dp.Fetch(ids, noSkipMasks)
}

func (f *Remote) Search(ctx context.Context, params processor.SearchParams) (*seq.QPR, error) {
	dp, err := f.createDataProvider(ctx)
	if err != nil {
		return &seq.QPR{Aggs: make([]seq.AggregatableSamples, len(params.AggQ))}, err
	}
	defer dp.release()

	return dp.Search(params)
}

func (f *Remote) FindLIDs(ctx context.Context, ids []seq.ID) ([]seq.LID, error) {
	dp, err := f.createDataProvider(ctx)
	if err != nil {
		return nil, err
	}
	defer dp.release()

	return dp.FindLIDs(ids)
}

func (f *Remote) createDataProvider(ctx context.Context) (*sealedDataProvider, error) {
	if err := f.init(); err != nil {
		logger.Error(
			"will create empty data provider: cannot load remote fraction",
			zap.String("fraction", f.Info().Name()),
			zap.Error(err),
		)
		return nil, err
	}

	ir := f.indexReaders()
	dp := &sealedDataProvider{
		ctx:               ctx,
		exprTIDsCache:     cache.NewSession(f.indexCache.ExprTIDs),
		fractionTypeLabel: "remote",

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
		loader := skipmask.NewLoader(f.skipMaskFile, f.indexCache.SkipMaskHeaders, f.indexCache.SkipMaskLIDs)
		if _, err := loader.GetHeaders(); err != nil {
			return nil, fmt.Errorf("can't load skip mask union: %w", err)
		}
		dp.skipMaskLoader = loader
	}

	return dp, nil
}

// SkipMaskLIDs returns the committed skipmask union of the fraction.
//
// The skipmask file is opened lazily, and the method may be called before the
// first search (e.g. by a skip mask commit), so it calls openSkipMask instead
// of the full init: docs and index tables are not needed to read the union.
// openSkipMask runs under initMu, so the file is opened once and does not
// race with init. The file is read outside the lock: reading it must not
// hold init, which the searches of the same fraction wait for.
func (f *Remote) SkipMaskLIDs() ([]seq.LID, error) {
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

	return skipmask.ReadUnion(file, f.info)
}

func (f *Remote) indexReaders() IndexReaders {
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

func (f *Remote) docsReader() storage.DocsReader {
	return storage.NewDocsReader(
		f.readLimiter, f.docsFile,
		f.docsCache, f.blocksData.BlocksOffsets,
	)
}

func (f *Remote) Info() *frac.Info {
	return f.info
}

func (f *Remote) IsIntersecting(from, to seq.MID) bool {
	return f.info.IsIntersecting(from, to)
}

func (f *Remote) Suicide(ctx context.Context) error {
	// Rename the marker to .remote.del first: it commits the deletion
	// intent, so a crash at any point after it leaves a recoverable state -
	// the loader recognizes the fraction as pending remote deletion.
	deletingMarker := f.BaseFileName + consts.RemoteFractionDeletingSuffix
	remoteMarker := f.BaseFileName + consts.RemoteFractionSuffix

	if err := util.DurableRenameFile(remoteMarker, deletingMarker); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("can't rename remote marker to deleting marker: %w", err)
	}

	files := f.remoteKeys()

	err := f.s3cli.Remove(ctx, files...)
	if err != nil {
		return fmt.Errorf("failed to delete files from s3 during suicide: %w", err)
	}

	for _, marker := range []string{
		f.BaseFileName + consts.RemoteFractionTmpSuffix,
		deletingMarker,
		f.BaseFileName + consts.RemoteFractionRetiredSuffix,
	} {
		util.MustRemoveFileByPath(marker)
	}

	f.docsCache.Release()
	f.indexCache.Release()

	return nil
}

func (f *Remote) isRetired() bool {
	return util.FileExists(f.BaseFileName + consts.RemoteFractionRetiredSuffix)
}

func (f *Remote) remoteKeys() []string {
	// A retired version shares its docs and index objects with the version
	// that replaced it: only the objects it owns are deleted.
	if f.isRetired() {
		return []string{
			filepath.Base(f.BaseFileName) + consts.InfoFileSuffix,
			filepath.Base(f.BaseFileName) + consts.SkipMaskFileSuffix,
		}
	}
	if f.manifest != nil {
		return f.manifest.keys()
	}
	return []string{
		filepath.Base(f.BaseFileName) + consts.DocsFileSuffix,
		filepath.Base(f.BaseFileName) + consts.SdocsFileSuffix,
		// Legacy single-file format.
		filepath.Base(f.BaseFileName) + consts.IndexFileSuffix,
		// New split format.
		filepath.Base(f.BaseFileName) + consts.InfoFileSuffix,
		filepath.Base(f.BaseFileName) + consts.TokenFileSuffix,
		filepath.Base(f.BaseFileName) + consts.OffsetsFileSuffix,
		filepath.Base(f.BaseFileName) + consts.IDFileSuffix,
		filepath.Base(f.BaseFileName) + consts.LIDFileSuffix,
	}
}

func (f *Remote) String() string {
	return frac.FractionToString(f, "remote")
}

func (f *Remote) IsSingleIndex() bool {
	return f.info.BinaryDataVer < config.BinaryDataV3
}

// loadInfo loads legacy remote fraction information from S3 in priority order:
//  1. Remote .info file.
//  2. Legacy .index file.
//
// Manifests and local SEQM info are handled by tryLoadLocal before this fallback.
func (f *Remote) loadInfo() error {
	err := f.tryLoadInfoRemote()
	if err == nil {
		return nil
	}

	logger.Warn(
		"cannot open remote info file, falling back to legacy index",
		zap.String("fraction", f.BaseFileName),
		zap.Error(err),
	)

	return f.loadInfoLegacy()
}

// tryLoadLocal loads the fraction manifest or legacy info from the local .remote file.
// A remote manifest is authoritative. Cached info skips legacy metadata loading.
// The result reports whether initialization can stop here.
func (f *Remote) tryLoadLocal(cached bool) (bool, error) {
	data, err := os.ReadFile(f.BaseFileName + consts.RemoteFractionSuffix)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("read local remote fraction metadata: %w", err)
	}
	if len(data) == 0 {
		return cached, nil
	}

	if hasRemoteManifestMagic(data) {
		manifest, err := parseRemoteManifest(data)
		if err != nil {
			return false, fmt.Errorf("parse local remote manifest: %w", err)
		}
		if manifest.Info.Name() != filepath.Base(f.BaseFileName) {
			return false, fmt.Errorf(
				"remote manifest fraction name %q does not match %q",
				manifest.Info.Name(),
				filepath.Base(f.BaseFileName),
			)
		}
		f.manifest = manifest
		f.info = manifest.Info
		return true, nil
	}

	if cached {
		return true, nil
	}

	const legacyInfoMagic = SeqDBMagic
	if len(data) < len(legacyInfoMagic) || string(data[:len(legacyInfoMagic)]) != legacyInfoMagic {
		return false, errors.New("unknown local remote fraction metadata format")
	}

	var blockInfo BlockInfo
	if err := blockInfo.Unpack(data); err != nil {
		return false, fmt.Errorf("unpack local legacy remote info: %w", err)
	}
	f.info = blockInfo.Info

	return true, nil
}

// tryLoadInfoRemote attempts to load fraction information from a remote .info file
// located on S3. This is an intermediate fallback: it is used when the local
// .remote is empty, but an .info file still exists on S3 (maintained for
// backward compatibility).
func (f *Remote) tryLoadInfoRemote() error {
	infoFile, err := f.openRemoteFile(consts.InfoFileSuffix, true)
	if err == nil {
		f.info, err = loadInfo(infoFile)
	}
	return err
}

// loadInfoLegacy loads fraction information from the legacy index stored on S3.
// This is the oldest fallback, used when only an empty *.remote file exists locally
// and a single *.index file resides on S3 containing all necessary data.
func (f *Remote) loadInfoLegacy() (err error) {
	if err := f.openIndexLegacyRemote(); err != nil {
		return err
	}

	reader := storage.NewIndexReader(
		f.readLimiter, f.legacyFile.Name(), f.legacyFile,
		cache.NewSession(f.indexCache.LegacyRegistry),
	)

	f.info, err = loadInfoLegacy(reader)
	return err
}

func (f *Remote) init() error {
	f.initMu.Lock()
	defer f.initMu.Unlock()

	if err := f.openDocs(); err != nil {
		return err
	}

	if err := f.openIndex(); err != nil {
		return err
	}

	if err := f.openSkipMask(); err != nil {
		return err
	}

	if f.isInited {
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

func (f *Remote) openSkipMask() (err error) {
	if f.skipMaskFile != nil || len(f.info.SkipMasks) == 0 {
		return nil
	}

	file, err := f.openRemoteFile(consts.SkipMaskFileSuffix, true)
	if err != nil {
		return fmt.Errorf("open skip mask file: %w", err)
	}

	f.skipMaskFile = file
	return nil
}

func (f *Remote) openIndexLegacyRemote() (err error) {
	if f.legacyFile == nil {
		f.legacyFile, err = f.openRemoteFile(consts.IndexFileSuffix, true)
	}
	return err
}

func (f *Remote) openIndex() error {
	if f.IsSingleIndex() {
		return f.openIndexLegacyRemote()
	}

	var err error

	if f.tokenFile == nil {
		if f.tokenFile, err = f.openRemoteFile(consts.TokenFileSuffix, true); err != nil {
			return err
		}
	}

	if f.offsetsFile == nil {
		if f.offsetsFile, err = f.openRemoteFile(consts.OffsetsFileSuffix, true); err != nil {
			return err
		}
	}

	if f.idFile == nil {
		if f.idFile, err = f.openRemoteFile(consts.IDFileSuffix, true); err != nil {
			return err
		}
	}

	if f.lidFile == nil {
		if f.lidFile, err = f.openRemoteFile(consts.LIDFileSuffix, true); err != nil {
			return err
		}
	}

	return nil
}

// openRemoteFile returns (nil, nil) if the file is missing and mustExist is false.
func (f *Remote) openRemoteFile(suffix string, mustExist bool) (storage.ImmutableFile, error) {
	if f.manifest != nil {
		file, ok := f.manifest.fileByRole(remoteFileRoleBySuffix(suffix))
		if !ok {
			if mustExist {
				return nil, fmt.Errorf("remote manifest is missing %q file", suffix)
			}
			return nil, nil
		}
		return s3.NewReaderWithSize(f.ctx, f.s3cli, file.Key, file.Size), nil
	}

	name := filepath.Base(f.BaseFileName) + suffix
	ok, err := f.s3cli.Exists(f.ctx, name)
	if err != nil {
		return nil, fmt.Errorf(
			"cannot check existence of %q file: %w",
			suffix, err,
		)
	}

	if !ok {
		if mustExist {
			return nil, fmt.Errorf("missing %q file", suffix)
		}
		return nil, nil
	}

	return s3.NewReader(f.ctx, f.s3cli, name), nil
}

func remoteFileRoleBySuffix(suffix string) remoteFileRole {
	switch suffix {
	case consts.DocsFileSuffix, consts.SdocsFileSuffix:
		return remoteFileDocs
	case consts.InfoFileSuffix:
		return remoteFileInfo
	case consts.TokenFileSuffix:
		return remoteFileTokens
	case consts.OffsetsFileSuffix:
		return remoteFileOffsets
	case consts.IDFileSuffix:
		return remoteFileIDs
	case consts.LIDFileSuffix:
		return remoteFileLIDs
	case consts.IndexFileSuffix:
		return remoteFileIndex
	case consts.SkipMaskFileSuffix:
		return remoteFileSkipmask
	default:
		return ""
	}
}

// FileRefs returns the objects backing the fraction files, keyed by the suffix
// of the fraction file. For a fraction without a remote manifest the references
// are derived from the object keys of the legacy layout.
func (f *Remote) FileRefs() (map[string]RemoteFileRef, error) {
	if f.manifest != nil {
		refs := make(map[string]RemoteFileRef, len(f.manifest.Files))
		for role, file := range f.manifest.Files {
			refs[remoteFileSuffix(role)] = file
		}
		return refs, nil
	}

	// find legacy refs with no manifest
	refs := make(map[string]RemoteFileRef)
	for _, candidate := range []struct {
		role     remoteFileRole
		suffixes []string
	}{
		{remoteFileDocs, []string{consts.SdocsFileSuffix, consts.DocsFileSuffix}},
		{remoteFileInfo, []string{consts.InfoFileSuffix}},
		{remoteFileTokens, []string{consts.TokenFileSuffix}},
		{remoteFileOffsets, []string{consts.OffsetsFileSuffix}},
		{remoteFileIDs, []string{consts.IDFileSuffix}},
		{remoteFileLIDs, []string{consts.LIDFileSuffix}},
		{remoteFileIndex, []string{consts.IndexFileSuffix}},
		{remoteFileSkipmask, []string{consts.SkipMaskFileSuffix}},
	} {
		for _, suffix := range candidate.suffixes {
			file, err := f.openRemoteFile(suffix, false)
			if err != nil {
				return nil, err
			}
			if file == nil {
				continue
			}

			stat, err := file.Stat()
			if err != nil {
				return nil, err
			}
			refs[remoteFileSuffix(candidate.role)] = RemoteFileRef{Key: file.Name(), Size: stat.Size()}
			break
		}
	}

	return refs, nil
}

func remoteFileSuffix(role remoteFileRole) string {
	switch role {
	case remoteFileDocs:
		return consts.SdocsFileSuffix
	case remoteFileInfo:
		return consts.InfoFileSuffix
	case remoteFileTokens:
		return consts.TokenFileSuffix
	case remoteFileOffsets:
		return consts.OffsetsFileSuffix
	case remoteFileIDs:
		return consts.IDFileSuffix
	case remoteFileLIDs:
		return consts.LIDFileSuffix
	case remoteFileIndex:
		return consts.IndexFileSuffix
	case remoteFileSkipmask:
		return consts.SkipMaskFileSuffix
	default:
		return ""
	}
}

func (f *Remote) openDocs() error {
	if f.docsFile != nil {
		return nil
	}

	docsFile, err := f.openRemoteFile(consts.DocsFileSuffix, false)
	if err != nil {
		return err
	}

	if docsFile == nil {
		docsFile, err = f.openRemoteFile(consts.SdocsFileSuffix, false)
		if err != nil {
			return err
		}
		if docsFile == nil {
			return fmt.Errorf("missing %q and %q files", consts.DocsFileSuffix, consts.SdocsFileSuffix)
		}
	}

	f.docsFile = docsFile
	return nil
}

func (f *Remote) computeIndexSize() {
	if err := f.openIndex(); err != nil {
		logger.Error(
			"cannot open index file",
			zap.Error(err),
		)
		return
	}

	f.info.IndexOnDisk = f.info.InfoOnDisk
	files := []storage.ImmutableFile{
		f.tokenFile,
		f.offsetsFile,
		f.idFile,
		f.lidFile,
	}

	if f.IsSingleIndex() {
		f.info.IndexOnDisk = 0
		files = []storage.ImmutableFile{
			f.legacyFile,
		}
	}

	if err := f.openSkipMask(); err != nil {
		logger.Error(
			"cannot open skip mask file",
			zap.Error(err),
		)
	}
	if f.skipMaskFile != nil {
		files = append(files, f.skipMaskFile)
	}

	for _, file := range files {
		st, err := file.Stat()
		if err != nil {
			logger.Error(
				"can't stat index file",
				zap.String("file", file.Name()),
				zap.Error(err),
			)
			continue
		}

		f.info.IndexOnDisk += uint64(st.Size())
	}
}
