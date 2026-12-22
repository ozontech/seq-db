package fracmanager

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/alecthomas/units"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/processor"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/frac/skipmask"
	"github.com/ozontech/seq-db/parser"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/util"
)

func TestCommitSkipMask(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourcePath := addMaskedSource(t, fm, 10, "mask-1", []seq.LID{1, 3, 5})
	dataID := filepath.Base(sourcePath)

	sourceInfoStat, err := os.Stat(sourcePath + consts.DocsFileSuffix)
	require.NoError(t, err)

	require.NoError(t, fm.CommitSkipMask(dataID, "mask-2", []seq.LID{7, 9}))

	head := fm.lc.registry.headForDataID(dataID)
	require.NotNil(t, head)

	info := head.Info()
	require.Equal(t, dataID, info.DataID)
	require.Equal(t, uint64(1), info.Version)
	require.Equal(t, dataID, info.ParentVersionID)
	require.Equal(t, frac.SkipMaskComplete, info.SkipMasks["mask-1"])
	require.Equal(t, frac.SkipMaskComplete, info.SkipMasks["mask-2"])
	require.Equal(t, uint32(10), info.DocsTotal)

	producedPath := info.Path
	require.Equal(t, []seq.LID{1, 3, 5, 7, 9}, readUnionLIDs(t, producedPath))

	diskInfo := readInfoFromDisk(t, producedPath)
	require.Equal(t, dataID, diskInfo.DataID)
	require.Equal(t, uint64(1), diskInfo.Version)
	require.Equal(t, frac.SkipMaskComplete, diskInfo.SkipMasks["mask-2"])

	producedInfoStat, err := os.Stat(producedPath + consts.DocsFileSuffix)
	require.NoError(t, err)
	require.True(t, os.SameFile(sourceInfoStat, producedInfoStat))

	require.NoFileExists(t, sourcePath+consts.DocsFileSuffix)
	require.NoFileExists(t, sourcePath+consts.SkipMaskFileSuffix)
	_, release, ok := fm.AcquireFraction(dataID)
	require.False(t, ok)
	release()

	_, ok = fm.lc.infoCache.Get(dataID)
	require.False(t, ok)
	_, ok = fm.lc.infoCache.Get(filepath.Base(producedPath))
	require.True(t, ok)

	masked := searchSealed(t, head, nil)
	raw := searchSealed(t, head, func(p *processor.SearchParams) { p.IgnoreSkipMasks = true })
	require.Len(t, masked.IDs, 5)
	require.Len(t, raw.IDs, 10)
}

func TestCommitSkipMaskNoop(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourcePath := addMaskedSource(t, fm, 10, "mask-1", []seq.LID{1, 3, 5})
	dataID := filepath.Base(sourcePath)

	require.NoError(t, fm.CommitSkipMask(dataID, "mask-1", []seq.LID{1, 3, 5}))
	require.NoError(t, fm.CommitSkipMask(dataID, "mask-1", []seq.LID{}))

	head := fm.lc.registry.headForDataID(dataID)
	require.NotNil(t, head)
	require.Equal(t, uint64(0), head.Info().Version)
	require.Equal(t, sourcePath, head.Info().Path)
	require.Equal(t, []seq.LID{1, 3, 5}, readUnionLIDs(t, sourcePath))
}

func TestCommitSkipMaskConcurrentSameMask(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourcePath := addMaskedSource(t, fm, 10, "mask-1", []seq.LID{1, 3, 5})
	dataID := filepath.Base(sourcePath)

	errs := commitMasksConcurrently(t, fm, dataID,
		maskCommit{maskID: "mask-2", candidate: []seq.LID{7, 9}},
		maskCommit{maskID: "mask-2", candidate: []seq.LID{7, 9}},
	)
	require.NoError(t, errs)

	head := fm.lc.registry.headForDataID(dataID)
	require.NotNil(t, head)
	require.Equal(t, uint64(1), head.Info().Version)
	require.Equal(t, []seq.LID{1, 3, 5, 7, 9}, readUnionLIDs(t, head.Info().Path))
	require.Len(t, sealedFractionsForDataID(t, fm, dataID), 1)
}

func TestCommitSkipMaskConcurrentDifferentMasks(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourcePath := addMaskedSource(t, fm, 10, "mask-1", []seq.LID{1, 3, 5})
	dataID := filepath.Base(sourcePath)

	errs := commitMasksConcurrently(t, fm, dataID,
		maskCommit{maskID: "mask-2", candidate: []seq.LID{7, 9}},
		maskCommit{maskID: "mask-3", candidate: []seq.LID{2, 4}},
	)
	require.NoError(t, errs)

	head := fm.lc.registry.headForDataID(dataID)
	require.NotNil(t, head)
	require.Equal(t, []seq.LID{1, 2, 3, 4, 5, 7, 9}, readUnionLIDs(t, head.Info().Path))
	require.Equal(t, frac.SkipMaskComplete, head.Info().SkipMasks["mask-2"])
	require.Equal(t, frac.SkipMaskComplete, head.Info().SkipMasks["mask-3"])
	require.Len(t, sealedFractionsForDataID(t, fm, dataID), 1)
}

func TestCommitSkipMaskSourceClaimed(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourcePath := addMaskedSource(t, fm, 10, "mask-1", []seq.LID{1, 3, 5})
	dataID := filepath.Base(sourcePath)

	r, err := fm.StartReplacement([]string{dataID})
	require.NoError(t, err)
	defer r.Release()

	err = fm.CommitSkipMask(dataID, "mask-2", []seq.LID{7, 9})
	require.ErrorIs(t, err, ErrReplacementClaimFailed)
}

func TestCommitSkipMaskNoFraction(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	err := fm.CommitSkipMask("seq-db-unknown", "mask-1", []seq.LID{7, 9})
	require.ErrorIs(t, err, ErrNoSealedFractionForDataID)
	require.ErrorContains(t, err, "seq-db-unknown")
}

func TestAcquireFractionByDataID(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	_, _, ok := fm.AcquireFractionByDataID("seq-db-unknown")
	require.False(t, ok)

	sourcePath := addMaskedSource(t, fm, 10, "mask-1", []seq.LID{1})
	dataID := filepath.Base(sourcePath)

	f, release, ok := fm.AcquireFractionByDataID(dataID)
	require.True(t, ok)
	head := f.Info()
	sourceVersion := head.Version
	require.Equal(t, frac.SkipMaskComplete, head.SkipMasks["mask-1"])
	require.Empty(t, head.SkipMasks["mask-2"])
	release()

	require.NoError(t, fm.CommitSkipMask(dataID, "mask-2", []seq.LID{7}))

	f, release, ok = fm.AcquireFractionByDataID(dataID)
	require.True(t, ok)
	head = f.Info()
	require.Equal(t, sourceVersion+1, head.Version)
	require.Equal(t, frac.SkipMaskComplete, head.SkipMasks["mask-2"])
	release()
}

func TestCommitSkipMaskRejectsOrphanUnion(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	dataID := addReplacementSource(t, fm, 10)

	f, release, ok := fm.AcquireFraction(dataID)
	require.True(t, ok)
	sourcePath := f.Info().Path
	release()

	writeUnionFile(t, sourcePath, []seq.LID{3, 7})

	err := fm.CommitSkipMask(dataID, "mask-1", []seq.LID{9})
	require.ErrorContains(t, err, "has no records in fraction info")

	f, release, ok = fm.AcquireFractionByDataID(dataID)
	require.True(t, ok)
	require.Equal(t, sourcePath, f.Info().Path)
	require.Empty(t, f.Info().SkipMasks)
	release()

	f, release, ok = fm.AcquireFraction(dataID)
	require.True(t, ok)
	require.Len(t, searchSealed(t, f, nil).IDs, 10, "orphan union must not hide documents")
	release()
}

func TestCommitSkipMaskKeepsSourceForReader(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourcePath := addMaskedSource(t, fm, 10, "mask-1", []seq.LID{1, 3, 5})
	dataID := filepath.Base(sourcePath)

	source, releaseReader, ok := fm.AcquireFraction(dataID)
	require.True(t, ok)

	committed := make(chan error, 1)
	go func() {
		committed <- fm.CommitSkipMask(dataID, "mask-2", []seq.LID{7, 9})
	}()

	published := assert.Eventually(t, func() bool {
		head := fm.lc.registry.headForDataID(dataID)
		return head != nil && head.Info().Version == 1
	}, time.Second, time.Millisecond)

	require.Never(t, func() bool {
		return !util.FileExists(sourcePath + consts.DocsFileSuffix)
	}, 50*time.Millisecond, time.Millisecond)

	require.Len(t, searchSealed(t, source, nil).IDs, 7)
	require.Len(t, searchSealed(t, fm.lc.registry.headForDataID(dataID), nil).IDs, 5)

	_, release, ok := fm.AcquireFraction(dataID)
	require.False(t, ok)
	release()

	releaseReader()
	require.True(t, published)
	require.NoError(t, <-committed)

	require.NoFileExists(t, sourcePath+consts.DocsFileSuffix)
}

func TestCommitSkipMaskCrashRecovery(t *testing.T) {
	for _, stage := range []string{"union", "hardlinks", "info"} {
		t.Run(stage, func(t *testing.T) {
			cfg := &Config{
				FracSize:  1 * uint64(units.MiB),
				TotalSize: 1 * uint64(units.MiB),
				Fraction:  frac.Config{},
			}
			cfg, fm, stop := setupFracManager(t, cfg)

			sourcePath := addMaskedSource(t, fm, 10, "mask-1", []seq.LID{1, 3, 5})
			dataID := filepath.Base(sourcePath)

			maskCommitWriteHook = func(s string) error {
				if s == stage {
					panic("simulated crash")
				}
				return nil
			}

			func() {
				defer func() { _ = recover() }()
				_ = fm.CommitSkipMask(dataID, "mask-2", []seq.LID{7, 9})
			}()

			maskCommitWriteHook = nil
			stop()

			_, fm2, stop2 := setupFracManager(t, cfg)
			defer stop2()

			head := fm2.lc.registry.headForDataID(dataID)
			require.NotNil(t, head)

			if stage == "info" {
				require.Equal(t, uint64(1), head.Info().Version)
				require.Equal(t, []seq.LID{1, 3, 5, 7, 9}, readUnionLIDs(t, head.Info().Path))
				require.NoFileExists(t, sourcePath+consts.DocsFileSuffix)
			} else {
				require.Equal(t, uint64(0), head.Info().Version)
				require.Equal(t, sourcePath, head.Info().Path)
				require.Equal(t, []seq.LID{1, 3, 5}, readUnionLIDs(t, sourcePath))
			}

			masked := searchSealed(t, head, nil)
			if stage == "info" {
				require.Len(t, masked.IDs, 5)
			} else {
				require.Len(t, masked.IDs, 7)
			}
		})
	}
}

func TestCommitSkipMaskEmptyComplete(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourcePath := addReplacementSource(t, fm, 10)
	dataID := filepath.Base(sourcePath)

	require.NoError(t, fm.CommitSkipMask(dataID, "mask-1", []seq.LID{}))

	head := fm.lc.registry.headForDataID(dataID)
	require.NotNil(t, head)
	require.NotEqual(t, sourcePath, head.Info().Path)
	require.Equal(t, uint64(1), head.Info().Version)
	require.Equal(t, frac.SkipMaskComplete, head.Info().SkipMasks["mask-1"])
	require.Empty(t, readUnionLIDs(t, head.Info().Path))

	masked := searchSealed(t, head, nil)
	require.Len(t, masked.IDs, 10)
}

func TestCommitSkipMaskWriterError(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourcePath := addMaskedSource(t, fm, 10, "mask-1", []seq.LID{1, 3, 5})
	dataID := filepath.Base(sourcePath)

	maskCommitWriteHook = func(stage string) error {
		if stage == maskWriteStageHardLinks {
			return errors.New("simulated writer error")
		}
		return nil
	}
	defer func() { maskCommitWriteHook = nil }()

	require.Error(t, fm.CommitSkipMask(dataID, "mask-2", []seq.LID{7, 9}))

	f, release, ok := fm.AcquireFraction(dataID)
	require.True(t, ok)
	require.Equal(t, sourcePath, f.Info().Path)
	release()

	require.Empty(t, fm.lc.registry.replacing)

	unions, err := filepath.Glob(filepath.Dir(sourcePath) + "/*" + consts.SkipMaskFileSuffix)
	require.NoError(t, err)
	require.Len(t, unions, 1)
}

func addMaskedSource(t *testing.T, fm *FracManager, docCount int, maskID string, hiddenLIDs []seq.LID) string {
	t.Helper()

	sourceName := addReplacementSource(t, fm, docCount)

	f, release, ok := fm.AcquireFraction(sourceName)
	require.True(t, ok)
	defer release()

	name := f.Info().Path
	writeUnionFile(t, name, hiddenLIDs)

	info := f.Info()
	if info.SkipMasks == nil {
		info.SkipMasks = make(map[string]frac.SkipMaskState)
	}
	info.SkipMasks[maskID] = frac.SkipMaskComplete
	writeInfoFile(t, info)
	fm.lc.infoCache.Add(info)

	return name
}

func writeUnionFile(t *testing.T, fracName string, lids []seq.LID) {
	t.Helper()

	lids = append([]seq.LID(nil), lids...)
	slices.Sort(lids)

	payload := skipmask.MarshalSkipMask(nil, &skipmask.SkipMaskBinIn{LIDs: lids})

	util.MustWriteFileAtomic(fracName+consts.SkipMaskFileSuffix, payload, 0o644, consts.SkipMaskTmpFileSuffix)
}

func writeInfoFile(t *testing.T, info *frac.Info) {
	t.Helper()

	bi := sealed.BlockInfo{Info: info}
	util.MustWriteFileAtomic(info.Path+consts.InfoFileSuffix, bi.Pack(nil), 0o644, consts.InfoTmpFileSuffix)
}

func readUnionLIDs(t *testing.T, fracName string) []seq.LID {
	t.Helper()

	data, err := os.ReadFile(fracName + consts.SkipMaskFileSuffix)
	require.NoError(t, err)

	var out skipmask.SkipMaskBinOut
	_, err = skipmask.UnmarshalSkipMask(&out, data)
	require.NoError(t, err)
	return out.LIDs
}

func readInfoFromDisk(t *testing.T, fracName string) *frac.Info {
	t.Helper()

	data, err := os.ReadFile(fracName + consts.InfoFileSuffix)
	require.NoError(t, err)

	var bi sealed.BlockInfo
	require.NoError(t, bi.Unpack(data))
	return bi.Info
}

func searchSealed(t *testing.T, f frac.Fraction, tune func(*processor.SearchParams)) *seq.QPR {
	t.Helper()

	ast, err := parser.ParseSeqQL("*", seq.Mapping{})
	require.NoError(t, err)

	params := processor.SearchParams{
		AST:   ast.Root,
		From:  seq.MID(0),
		To:    seq.MID(math.MaxUint64),
		Limit: math.MaxInt32,
	}
	if tune != nil {
		tune(&params)
	}

	qpr, err := f.Search(t.Context(), params)
	require.NoError(t, err)
	return qpr
}

func commitMasksConcurrently(t *testing.T, fm *FracManager, dataID string, commits ...maskCommit) error {
	t.Helper()

	errs := make([]error, len(commits))
	var wg sync.WaitGroup
	for i, c := range commits {
		wg.Add(1)
		go func(i int, c maskCommit) {
			defer wg.Done()
			errs[i] = fm.CommitSkipMask(dataID, c.maskID, c.candidate)
			for errors.Is(errs[i], ErrReplacementClaimFailed) {
				errs[i] = fm.CommitSkipMask(dataID, c.maskID, c.candidate)
			}
		}(i, c)
	}
	wg.Wait()

	return errors.Join(errs...)
}

type maskCommit struct {
	maskID    string
	candidate []seq.LID
}

func sealedFractionsForDataID(t *testing.T, fm *FracManager, dataID string) []*sealed.Sealed {
	t.Helper()

	var result []*sealed.Sealed
	for _, f := range fm.lc.registry.sealedSnapshot() {
		if f.Info().DataID == dataID {
			result = append(result, f)
		}
	}
	return result
}
