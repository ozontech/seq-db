package fracmanager

import (
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/alecthomas/units"

	"github.com/ozontech/seq-db/cache"
	"github.com/ozontech/seq-db/config"
	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/processor"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/frac/skipmask"
	"github.com/ozontech/seq-db/parser"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage/s3"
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
	require.ErrorIs(t, err, ErrNoFractionForDataID)
	require.ErrorContains(t, err, "seq-db-unknown")
}

func TestAcquireFractionByDataIDOffloading(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourcePath := addReplacementSource(t, fm, 10)
	dataID := filepath.Base(sourcePath)

	offloadFraction(t, fm, dataID, false)

	_, release, err := fm.AcquireFractionByDataID(dataID)
	require.ErrorIs(t, err, ErrFractionIsOffloading, "fraction being offloaded must not be handed out for mask calculation")
	require.Nil(t, release)

	fractions, releaseFractions := fm.AcquireFractionsFunc(func(f frac.Fraction) bool {
		return f.Info().Name() == dataID
	})
	require.Len(t, fractions, 1)
	require.Len(t, searchSealed(t, fractions[0], nil).IDs, 10, "fraction being offloaded must stay searchable")
	for _, release := range releaseFractions {
		release()
	}

	registry := fm.lc.registry
	registry.mu.RLock()
	head := registry.headForDataIDLocked(dataID)
	registry.mu.RUnlock()
	require.IsType(t, &sealed.Sealed{}, head, "fraction being offloaded is still a local head")

	err = fm.CommitSkipMask(dataID, "mask-1", []seq.LID{1})
	require.ErrorIs(t, err, ErrReplacementClaimFailed, "mask commit must wait for the offloading fraction")

	require.Len(t, fm.FractionsSnapshot(), 1)
	require.Equal(t, dataID, fm.FractionsSnapshot()[0].Info().DataID)
}

func TestAcquireFractionByDataIDRemote(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourcePath := addReplacementSource(t, fm, 10)
	dataID := filepath.Base(sourcePath)

	remote := offloadFraction(t, fm, dataID, true)

	f, release, err := fm.AcquireFractionByDataID(dataID)
	require.NoError(t, err, "remote head must be acquired by data id")
	require.IsType(t, &refCountedRemote{}, f)
	require.Len(t, searchSealed(t, f, nil).IDs, 10, "remote head must be readable")
	release()

	fractions := fm.FractionsSnapshot()
	require.Len(t, fractions, 1)
	require.Equal(t, dataID, fractions[0].Info().DataID)
	require.IsType(t, &refCountedRemote{}, fractions[0])

	registry := fm.lc.registry
	registry.mu.RLock()
	head := registry.headForDataIDLocked(dataID)
	registry.mu.RUnlock()
	require.Same(t, remote, head, "remote head must be the remote fraction itself")

	_, _, err = fm.AcquireFractionByDataID("seq-db-unknown")
	require.ErrorIs(t, err, ErrNoFractionForDataID)
}

// offloadFraction moves the sealed fraction with the given name out of the
// sealed queue. The offloading is left in flight unless committed is true.
func offloadFraction(t *testing.T, fm *FracManager, name string, committed bool) *sealed.Remote {
	t.Helper()

	registry := fm.lc.registry

	toOffload, err := registry.evictLocalForOffload(0)
	require.NoError(t, err)
	require.Len(t, toOffload, 1)
	require.Equal(t, name, toOffload[0].Info().Name())

	if !committed {
		return nil
	}

	remote, err := fm.lc.provider.Offload(t.Context(), toOffload[0].Sealed)
	require.NoError(t, err)
	registry.promoteToRemote(toOffload[0], remote)

	// An offloaded fraction leaves no local files behind, as in the offloading worker.
	toOffload[0].Destroy()

	return remote
}

func TestCommitSkipMaskRemote(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourcePath := addReplacementSource(t, fm, 10)
	dataID := filepath.Base(sourcePath)

	source := offloadFraction(t, fm, dataID, true)
	sourceRefs, err := source.FileRefs()
	require.NoError(t, err)
	require.NotContains(t, sourceRefs, consts.SkipMaskFileSuffix)

	require.NoError(t, fm.CommitSkipMask(dataID, "mask-1", []seq.LID{2, 4}))

	produced := remoteHead(t, fm, dataID)
	require.NotSame(t, source, produced)
	require.NotEqual(t, source.BaseFileName, produced.BaseFileName)

	info := produced.Info()
	require.Equal(t, dataID, info.DataID)
	require.Equal(t, source.Info().Version+1, info.Version)
	require.Equal(t, dataID, info.ParentVersionID)
	require.Equal(t, frac.SkipMaskComplete, info.SkipMasks["mask-1"])

	lids, err := produced.SkipMaskLIDs()
	require.NoError(t, err)
	require.Equal(t, []seq.LID{2, 4}, lids, "union must be read from the produced version")

	head, release, err := fm.AcquireFractionByDataID(dataID)
	require.NoError(t, err)
	require.Len(t, searchSealed(t, head, nil).IDs, 8, "remote mask must hide documents")
	require.Len(t, searchSealed(t, head, func(p *processor.SearchParams) { p.IgnoreSkipMasks = true }).IDs, 10)
	release()

	producedRefs, err := produced.FileRefs()
	require.NoError(t, err)
	for suffix, ref := range sourceRefs {
		if suffix == consts.InfoFileSuffix {
			continue
		}
		require.Equal(t, ref, producedRefs[suffix], "docs and index must be reused by reference: %s", suffix)
	}
	require.Equal(t, sealed.RemoteFileRef{
		Key:  filepath.Base(produced.BaseFileName) + consts.SkipMaskFileSuffix,
		Size: int64(len(skipmask.MarshalSkipMask(nil, &skipmask.SkipMaskBinIn{LIDs: []seq.LID{2, 4}}))),
	}, producedRefs[consts.SkipMaskFileSuffix])
	require.Equal(t, sealed.RemoteFileRef{
		Key:  filepath.Base(produced.BaseFileName) + consts.InfoFileSuffix,
		Size: producedRefs[consts.InfoFileSuffix].Size,
	}, producedRefs[consts.InfoFileSuffix])

	require.FileExists(t, produced.BaseFileName+consts.RemoteFractionSuffix)
	require.NoFileExists(t, produced.BaseFileName+consts.SkipMaskFileSuffix, "uploaded files must not stay on disk")
	require.NoFileExists(t, produced.BaseFileName+consts.InfoFileSuffix, "uploaded files must not stay on disk")
	require.Len(t, fm.FractionsSnapshot(), 1, "data id must have a single fraction after the commit")
	require.Equal(t, 1, fm.lc.registry.statistics().remotes.count)

	s3cli := fm.lc.provider.s3cli
	requireRetired(t, s3cli, source, sourceRefs)
	require.NoFileExists(t, produced.BaseFileName+consts.ReplacementPlan,
		"plan must be removed by the commit: the retired source carries its own marker")

	producedRefs, err = produced.FileRefs()
	require.NoError(t, err)

	require.NoError(t, fm.CommitSkipMask(dataID, "mask-2", []seq.LID{6}))

	chained := remoteHead(t, fm, dataID)
	require.Equal(t, info.Version+1, chained.Info().Version)
	require.Equal(t, produced.Info().Name(), chained.Info().ParentVersionID)
	require.Equal(t, frac.SkipMaskComplete, chained.Info().SkipMasks["mask-2"])

	lids, err = chained.SkipMaskLIDs()
	require.NoError(t, err)
	require.Equal(t, []seq.LID{2, 4, 6}, lids, "new version must inherit the union of the previous one")

	require.NoError(t, fm.CommitSkipMask(dataID, "mask-1", []seq.LID{2}))
	require.Same(t, chained, remoteHead(t, fm, dataID), "complete mask without new lids must not publish a version")

	requireRetired(t, s3cli, produced, producedRefs)
}

// requireRetired waits until the version gives up its own objects and local
// files, and checks that the objects referenced by refs are still in place.
func requireRetired(t *testing.T, s3cli *s3.Client, version *sealed.Remote, shared map[string]sealed.RemoteFileRef) {
	t.Helper()

	base := filepath.Base(version.BaseFileName)
	require.Eventually(t, func() bool {
		// The markers are removed only after the objects are deleted.
		return !util.FileExists(version.BaseFileName+consts.RemoteFractionSuffix) &&
			!util.FileExists(version.BaseFileName+consts.RemoteFractionDeletingSuffix) &&
			!util.FileExists(version.BaseFileName+consts.RemoteFractionRetiredSuffix)
	}, 5*time.Second, 5*time.Millisecond, "retired version must leave local discovery")

	ctx := t.Context()
	for _, suffix := range []string{consts.InfoFileSuffix, consts.SkipMaskFileSuffix} {
		exists, err := s3cli.Exists(ctx, base+suffix)
		require.NoError(t, err)
		require.False(t, exists, "retired version must delete its own %s object", suffix)
	}

	for suffix := range shared {
		if suffix == consts.InfoFileSuffix || suffix == consts.SkipMaskFileSuffix {
			continue
		}
		exists, err := s3cli.Exists(ctx, shared[suffix].Key)
		require.NoError(t, err)
		require.True(t, exists, "retired version must keep the shared %s object", suffix)
	}
}

// remoteHead returns the current remote head of the data id.
func remoteHead(t *testing.T, fm *FracManager, dataID string) *sealed.Remote {
	t.Helper()

	registry := fm.lc.registry
	registry.mu.RLock()
	head := registry.headForDataIDLocked(dataID)
	registry.mu.RUnlock()

	remote, ok := head.(*sealed.Remote)
	require.True(t, ok, "head of data id must be remote, got %T", head)

	return remote
}

func TestCommitSkipMaskRemoteClaim(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourcePath := addReplacementSource(t, fm, 10)
	dataID := filepath.Base(sourcePath)

	offloadFraction(t, fm, dataID, true)

	r, err := fm.StartRemoteReplacement(dataID)
	require.NoError(t, err)

	_, err = fm.StartReplacement([]string{dataID})
	require.ErrorIs(t, err, ErrReplacementClaimFailed, "remote fraction is not a compaction source")

	registry := fm.lc.registry
	require.Empty(t, registry.evictRemote(0, 1), "claimed remote fraction must not be deleted")
	require.Equal(t, 1, registry.statistics().remotes.count, "claimed remote fraction keeps its remote size")

	f, release, err := fm.AcquireFractionByDataID(dataID)
	require.NoError(t, err, "claimed remote fraction must stay readable")
	require.Equal(t, dataID, f.Info().Name())
	release()

	_, err = fm.StartRemoteReplacement(dataID)
	require.ErrorIs(t, err, ErrReplacementClaimFailed, "claimed remote fraction must not be claimed twice")

	r.Release()
	require.Empty(t, registry.replacingRemote)

	evicted := registry.evictRemote(0, 1)
	require.Len(t, evicted, 1, "released remote fraction must be available for deletion again")
	registry.remotes.Add(dataID, evicted[0])
	registry.stats.remotes.Add(evicted[0].Info())
	registry.rebuildSnapshot()
}

func TestCommitSkipMaskRemoteUploadFailure(t *testing.T) {
	fm, stop, outage := newRemoteReplacementStore(t)
	defer stop()

	sourcePath := addReplacementSource(t, fm, 10)
	dataID := filepath.Base(sourcePath)

	source := offloadFraction(t, fm, dataID, true)

	outage.uploadsDown.Store(true)
	err := fm.CommitSkipMask(dataID, "mask-1", []seq.LID{2})
	require.Error(t, err, "commit must fail when remote storage is unavailable")
	require.NotErrorIs(t, err, ErrNoFractionForDataID)
	outage.uploadsDown.Store(false)

	require.Same(t, source, remoteHead(t, fm, dataID), "failed commit must keep the source head")

	head, release, err := fm.AcquireFractionByDataID(dataID)
	require.NoError(t, err)
	require.Len(t, searchSealed(t, head, nil).IDs, 10, "source must stay readable after a failed commit")
	release()

	dataDir := fm.lc.provider.config.DataDir
	for _, suffix := range []string{
		consts.ReplacementPlan, consts.ReplacementPlanTmp,
		consts.RemoteFractionTmpSuffix,
		consts.SkipMaskFileSuffix, consts.SkipMaskTmpFileSuffix,
		consts.InfoTmpFileSuffix,
	} {
		require.Empty(t, mustGlob(t, filepath.Join(dataDir, "*"+suffix)),
			"failed commit must not leave %s files", suffix)
	}
	require.Equal(t, []string{filepath.Join(dataDir, dataID+consts.RemoteFractionSuffix)},
		mustGlob(t, filepath.Join(dataDir, "*"+consts.RemoteFractionSuffix)))

	require.Empty(t, fm.lc.registry.replacingRemote)
	require.NoError(t, fm.CommitSkipMask(dataID, "mask-1", []seq.LID{2}), "commit must succeed on retry")
	require.Equal(t, source.Info().Version+1, remoteHead(t, fm, dataID).Info().Version)
}

func TestCommitSkipMaskLegacyRemote(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourcePath := addReplacementSource(t, fm, 10)
	dataID := filepath.Base(sourcePath)

	offloaded := offloadFraction(t, fm, dataID, true)
	offloadedRefs, err := offloaded.FileRefs()
	require.NoError(t, err)

	// The fraction predates remote manifests: its files are resolved by derived keys.
	require.NoError(t, os.Remove(offloaded.BaseFileName+consts.RemoteFractionSuffix))
	source := fm.lc.provider.NewRemote(t.Context(), offloaded.BaseFileName, nil)

	registry := fm.lc.registry
	registry.mu.Lock()
	registry.remotes.Del(dataID)
	registry.remotes.Add(dataID, &refCountedRemote{Remote: source})
	registry.rebuildSnapshot()
	registry.mu.Unlock()

	require.NoError(t, fm.CommitSkipMask(dataID, "mask-1", []seq.LID{2, 4}))

	produced := remoteHead(t, fm, dataID)
	require.Equal(t, uint64(1), produced.Info().Version)

	producedRefs, err := produced.FileRefs()
	require.NoError(t, err)
	for suffix, ref := range offloadedRefs {
		if suffix == consts.InfoFileSuffix {
			continue
		}
		require.Equal(t, ref, producedRefs[suffix], "legacy remote must be referenced by its original keys: %s", suffix)
	}
	require.Equal(t, sealed.RemoteFileRef{
		Key:  filepath.Base(produced.BaseFileName) + consts.SkipMaskFileSuffix,
		Size: int64(len(skipmask.MarshalSkipMask(nil, &skipmask.SkipMaskBinIn{LIDs: []seq.LID{2, 4}}))),
	}, producedRefs[consts.SkipMaskFileSuffix])

	head, release, err := fm.AcquireFractionByDataID(dataID)
	require.NoError(t, err)
	require.Len(t, searchSealed(t, head, nil).IDs, 8, "mask must be applied to a version of a legacy remote fraction")
	release()
}

func TestCommitSkipMaskRemoteTerminal(t *testing.T) {
	assertNothingChanged := func(t *testing.T, fm *FracManager, dataID string, source *sealed.Remote, err error, want error) {
		t.Helper()

		require.ErrorIs(t, err, want)
		require.Same(t, source, remoteHead(t, fm, dataID), "source must stay the head")
		require.Empty(t, mustGlob(t, filepath.Join(fm.lc.provider.config.DataDir, "*"+consts.ReplacementPlan)),
			"terminal commit must not start a replacement")
		require.Empty(t, fm.lc.registry.replacingRemote)
	}

	t.Run("legacy_binary_format", func(t *testing.T) {
		fm, tearDown := setupReplacementTest(t)
		defer tearDown()

		sourcePath := addReplacementSource(t, fm, 10)
		dataID := filepath.Base(sourcePath)
		offloaded := offloadFraction(t, fm, dataID, true)

		// The fraction keeps the single .index layout: its manifest has no .info.
		// The commit is refused before any object is read, so a stub key is enough.
		data, err := os.ReadFile(offloaded.BaseFileName + consts.RemoteFractionSuffix)
		require.NoError(t, err)

		var manifest map[string]any
		require.NoError(t, json.Unmarshal(data[len("SEQR"):], &manifest))
		manifest["info"].(map[string]any)["binary_data_ver"] = config.BinaryDataV2
		manifest["files"] = map[string]any{
			"docs":  manifest["files"].(map[string]any)["docs"],
			"index": map[string]any{"key": filepath.Base(offloaded.BaseFileName) + consts.IndexFileSuffix, "size": 1},
		}

		data, err = json.Marshal(manifest)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(offloaded.BaseFileName+consts.RemoteFractionSuffix, append([]byte("SEQR"), data...), defaultFilePermission))

		source := fm.lc.provider.NewRemote(t.Context(), offloaded.BaseFileName, nil)
		require.True(t, source.IsSingleIndex())

		registry := fm.lc.registry
		registry.mu.Lock()
		registry.remotes.Del(dataID)
		registry.remotes.Add(dataID, &refCountedRemote{Remote: source})
		registry.rebuildSnapshot()
		registry.mu.Unlock()

		assertNothingChanged(t, fm, dataID, source,
			fm.CommitSkipMask(dataID, "mask-1", []seq.LID{2, 4}), ErrLegacyRemoteFraction)
	})

	t.Run("remote_storage_not_configured", func(t *testing.T) {
		fm, tearDown := setupReplacementTest(t)
		defer tearDown()

		sourcePath := addReplacementSource(t, fm, 10)
		dataID := filepath.Base(sourcePath)
		source := offloadFraction(t, fm, dataID, true)

		s3cli := fm.lc.provider.s3cli
		fm.lc.provider.s3cli = nil
		defer func() { fm.lc.provider.s3cli = s3cli }()

		assertNothingChanged(t, fm, dataID, source,
			fm.CommitSkipMask(dataID, "mask-1", []seq.LID{2, 4}), ErrRemoteStorageNotConfigured)
	})
}

func TestCommitSkipMaskRemoteKeepsSourceForReader(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourcePath := addReplacementSource(t, fm, 10)
	dataID := filepath.Base(sourcePath)

	source := offloadFraction(t, fm, dataID, true)
	sourceRefs, err := source.FileRefs()
	require.NoError(t, err)

	reader, releaseReader, err := fm.AcquireFractionByDataID(dataID)
	require.NoError(t, err)

	require.NoError(t, fm.CommitSkipMask(dataID, "mask-1", []seq.LID{2, 4}))
	produced := remoteHead(t, fm, dataID)
	require.NotSame(t, source, produced)

	require.Equal(t, dataID, reader.Info().Name())
	require.Len(t, searchSealed(t, reader, nil).IDs, 10,
		"reader of the old version must see it without the new mask")

	s3cli := fm.lc.provider.s3cli
	require.Never(t, func() bool {
		exists, err := s3cli.Exists(t.Context(), dataID+consts.InfoFileSuffix)
		return err == nil && !exists
	}, 50*time.Millisecond, 5*time.Millisecond, "objects of the old version must stay while it has readers")

	releaseReader()

	requireRetired(t, s3cli, source, sourceRefs)
	require.NoFileExists(t, produced.BaseFileName+consts.ReplacementPlan)
}

// localIndexSize returns the total size of the index files of a local fraction.
func localIndexSize(t *testing.T, base string) int64 {
	t.Helper()

	var size int64
	for _, suffix := range []string{
		consts.InfoFileSuffix,
		consts.TokenFileSuffix,
		consts.OffsetsFileSuffix,
		consts.IDFileSuffix,
		consts.LIDFileSuffix,
	} {
		st, err := os.Stat(base + suffix)
		require.NoError(t, err)
		size += st.Size()
	}

	return size
}

func sealedHead(t *testing.T, fm *FracManager, dataID string) *sealed.Sealed {
	t.Helper()

	registry := fm.lc.registry
	registry.mu.RLock()
	head := registry.headForDataIDLocked(dataID)
	registry.mu.RUnlock()

	sealedHead, ok := head.(*sealed.Sealed)
	require.True(t, ok, "head of data id must be sealed, got %T", head)

	return sealedHead
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()

	st, err := os.Stat(path)
	require.NoError(t, err)

	return st.Size()
}

// remoteSkipMaskSize returns the size of the skip mask union object of a
// remote fraction.
func remoteSkipMaskSize(t *testing.T, remote *sealed.Remote) int64 {
	t.Helper()

	refs, err := remote.FileRefs()
	require.NoError(t, err)

	return refs[consts.SkipMaskFileSuffix].Size
}

// remoteIndexSize returns the total size of the index objects of a remote
// fraction, its info file included.
func remoteIndexSize(t *testing.T, remote *sealed.Remote) int64 {
	t.Helper()

	refs, err := remote.FileRefs()
	require.NoError(t, err)

	var size int64
	for suffix, ref := range refs {
		if suffix == consts.SdocsFileSuffix || suffix == consts.DocsFileSuffix {
			continue
		}
		size += ref.Size
	}

	return size
}

// TestSkipMaskSizeAccounting checks that the index size of a fraction version
// is the size of its files, and that it is the same wherever it is computed:
// at the commit, after a reload from disk, after the offloading and in the next
// remote version.
func TestSkipMaskSizeAccounting(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourcePath := addReplacementSource(t, fm, 10)
	dataID := filepath.Base(sourcePath)

	source := sealedHead(t, fm, dataID)
	require.Equal(t, localIndexSize(t, source.BaseFileName), int64(source.Info().IndexOnDisk),
		"a fraction without masks must report the size of its index files")
	require.NoFileExists(t, source.BaseFileName+consts.SkipMaskFileSuffix)

	require.NoError(t, fm.CommitSkipMask(dataID, "mask-1", []seq.LID{2}))

	first := sealedHead(t, fm, dataID)
	firstUnion := fileSize(t, first.BaseFileName+consts.SkipMaskFileSuffix)
	require.Positive(t, firstUnion)
	require.Equal(t, localIndexSize(t, first.BaseFileName)+firstUnion, int64(first.Info().IndexOnDisk),
		"a mask version must report its index files and its union")

	require.NoError(t, fm.CommitSkipMask(dataID, "mask-2", []seq.LID{4, 6, 8}))

	second := sealedHead(t, fm, dataID)
	secondUnion := fileSize(t, second.BaseFileName+consts.SkipMaskFileSuffix)
	require.Greater(t, secondUnion, firstUnion)
	require.Equal(t, localIndexSize(t, second.BaseFileName)+secondUnion, int64(second.Info().IndexOnDisk),
		"a version must count only its own union, not the union it replaced")

	// The size is the same when the fraction is loaded from disk without the info cache.
	reloaded := sealed.NewSealed(
		second.BaseFileName, nil, sealed.NewIndexCache(), cache.NewConcurrentCache[[]byte](nil, nil), nil, &frac.Config{},
	)
	require.Equal(t, second.Info().IndexOnDisk, reloaded.Info().IndexOnDisk,
		"a reload from disk must not change the fraction size")
	reloaded.Release()

	remote := offloadFraction(t, fm, filepath.Base(second.BaseFileName), true)
	require.Equal(t, second.Info().IndexOnDisk, remote.Info().IndexOnDisk,
		"an offloading must not change the fraction size")
	require.Equal(t, secondUnion, remoteSkipMaskSize(t, remote))

	require.NoError(t, fm.CommitSkipMask(dataID, "mask-3", []seq.LID{10}))

	third := remoteHead(t, fm, dataID)
	require.Equal(t, remoteIndexSize(t, third), int64(third.Info().IndexOnDisk),
		"a remote mask version must report the reused index and its own union")
}

func TestCommitSkipMaskRemoteConcurrent(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourcePath := addReplacementSource(t, fm, 10)
	dataID := filepath.Base(sourcePath)

	source := offloadFraction(t, fm, dataID, true)
	sourceRefs, err := source.FileRefs()
	require.NoError(t, err)

	err = commitMasksConcurrently(t, fm, dataID,
		maskCommit{maskID: "mask-1", candidate: []seq.LID{2}},
		maskCommit{maskID: "mask-2", candidate: []seq.LID{2, 4}},
		maskCommit{maskID: "mask-1", candidate: []seq.LID{6}},
		maskCommit{maskID: "mask-3"},
		maskCommit{maskID: "mask-3", candidate: []seq.LID{8}},
	)
	require.NoError(t, err)

	// Each mask needs its own version. A repeated mask publishes one only if
	// its candidate is not covered by the union yet: depending on the order of
	// the commits there are from three to five versions.
	head := remoteHead(t, fm, dataID)
	require.GreaterOrEqual(t, head.Info().Version, source.Info().Version+3)
	require.LessOrEqual(t, head.Info().Version, source.Info().Version+5)
	require.Equal(t, dataID, head.Info().DataID)
	for _, maskID := range []string{"mask-1", "mask-2", "mask-3"} {
		require.Equal(t, frac.SkipMaskComplete, head.Info().SkipMasks[maskID], maskID)
	}

	lids, err := head.SkipMaskLIDs()
	require.NoError(t, err)
	require.Equal(t, []seq.LID{2, 4, 6, 8}, lids)

	headFraction, release, err := fm.AcquireFractionByDataID(dataID)
	require.NoError(t, err)
	require.Len(t, searchSealed(t, headFraction, nil).IDs, 6)
	release()

	require.Len(t, fm.FractionsSnapshot(), 1, "data id must have a single fraction")

	// every version but the head gives up its own objects
	dataDir := fm.lc.provider.config.DataDir
	require.Empty(t, mustGlob(t, filepath.Join(dataDir, "*"+consts.ReplacementPlan)),
		"plans must be removed by the commits")
	s3cli := fm.lc.provider.s3cli
	requireRetired(t, s3cli, source, sourceRefs)
	require.Eventually(t, func() bool {
		return len(mustGlob(t, filepath.Join(dataDir, "*"+consts.RemoteFractionSuffix))) == 1 &&
			len(mustGlob(t, filepath.Join(dataDir, "*"+consts.RemoteFractionRetiredSuffix))) == 0
	}, 5*time.Second, 5*time.Millisecond, "superseded versions must be cleaned up")
	require.Empty(t, mustGlob(t, filepath.Join(dataDir, "*"+consts.RemoteFractionDeletingSuffix)))

	headRefs, err := head.FileRefs()
	require.NoError(t, err)
	for suffix, ref := range headRefs {
		exists, err := s3cli.Exists(t.Context(), ref.Key)
		require.NoError(t, err)
		require.True(t, exists, "head must keep its %s object", suffix)
	}
}

func TestCommitSkipMaskRemoteAgainstDeletion(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourcePath := addReplacementSource(t, fm, 10)
	dataID := filepath.Base(sourcePath)

	offloadFraction(t, fm, dataID, true)
	registry := fm.lc.registry

	// the deletion request comes while the version is claimed by a commit
	r, err := fm.StartRemoteReplacement(dataID)
	require.NoError(t, err)
	require.Empty(t, registry.evictRemote(0, 1), "claimed version must not be deleted")
	r.Release()

	// the deletion wins: there is nothing left to commit into
	evicted := registry.evictRemote(0, 1)
	require.Len(t, evicted, 1)

	err = fm.CommitSkipMask(dataID, "mask-1", []seq.LID{2})
	require.ErrorIs(t, err, ErrNoFractionForDataID)

	registry.remotes.Add(dataID, evicted[0])
	registry.stats.remotes.Add(evicted[0].Info())
	registry.rebuildSnapshot()

	// the commit wins: the new version is deleted as a whole, together with its mask
	require.NoError(t, fm.CommitSkipMask(dataID, "mask-1", []seq.LID{2}))

	head := remoteHead(t, fm, dataID)
	headRefs, err := head.FileRefs()
	require.NoError(t, err)

	evicted = registry.evictRemote(0, 1)
	require.Len(t, evicted, 1)
	require.Equal(t, head.Info().Name(), evicted[0].Info().Name())
	require.NoError(t, evicted[0].Suicide(t.Context()))

	s3cli := fm.lc.provider.s3cli
	for suffix, ref := range headRefs {
		exists, err := s3cli.Exists(t.Context(), ref.Key)
		require.NoError(t, err)
		require.False(t, exists, "deleted data id must not keep its %s object", suffix)
	}

	_, _, err = fm.AcquireFractionByDataID(dataID)
	require.ErrorIs(t, err, ErrNoFractionForDataID)

	dataDir := fm.lc.provider.config.DataDir
	require.Eventually(t, func() bool {
		return len(mustGlob(t, filepath.Join(dataDir, "*"+consts.RemoteFractionSuffix))) == 0 &&
			len(mustGlob(t, filepath.Join(dataDir, "*"+consts.RemoteFractionDeletingSuffix))) == 0
	}, 5*time.Second, 5*time.Millisecond, "deleted data id must not leave remote versions")
}

func TestCommitSkipMaskRemoteRetirementSurvivesRestart(t *testing.T) {
	s3cli, stopS3 := setupS3Client(t)
	defer stopS3()

	cfg := &Config{
		DataDir:                t.TempDir(),
		FracSize:               1 * uint64(units.MiB),
		TotalSize:              uint64(units.GiB),
		Fraction:               frac.Config{},
		OffloadingEnabled:      true,
		OffloadingRetryDelay:   time.Millisecond,
		RemoteRemoveRetryDelay: time.Hour,
	}
	fm, stop, err := New(t.Context(), cfg, s3cli)
	require.NoError(t, err)

	sourcePath := addReplacementSource(t, fm, 10)
	dataID := filepath.Base(sourcePath)
	source := offloadFraction(t, fm, dataID, true)
	sourceRefs, err := source.FileRefs()
	require.NoError(t, err)

	require.NoError(t, fm.CommitSkipMask(dataID, "mask-1", []seq.LID{2, 4}))
	head := remoteHead(t, fm, dataID)

	// The cleaner does not run before the stop: the commit has retired the
	// source version, but its objects are not deleted yet.
	marker := filepath.Join(cfg.DataDir, dataID+consts.RemoteFractionRetiredSuffix)
	require.FileExists(t, marker)
	require.NoFileExists(t, filepath.Join(cfg.DataDir, dataID+consts.RemoteFractionSuffix))
	require.NoFileExists(t, filepath.Join(cfg.DataDir, head.Info().Name()+consts.ReplacementPlan))

	stop()

	// The first restart finds the retired version, but the cleaner does not
	// run before the next stop: the marker must keep the version unloaded.
	cfg.RemoteRemoveRetryDelay = time.Hour
	fm2, stop2, err := New(t.Context(), cfg, s3cli)
	require.NoError(t, err)

	recovered := remoteHead(t, fm2, dataID)
	require.Equal(t, head.Info().Name(), recovered.Info().Name())
	require.Len(t, fm2.FractionsSnapshot(), 1, "replaced version must not be loaded")
	require.FileExists(t, marker, "marker must stay until the retirement is finished")
	stop2()

	cfg.RemoteRemoveRetryDelay = time.Millisecond
	fm3, stop3, err := New(t.Context(), cfg, s3cli)
	require.NoError(t, err)
	defer stop3()

	recovered = remoteHead(t, fm3, dataID)
	require.Equal(t, head.Info().Name(), recovered.Info().Name())
	require.Equal(t, uint64(1), recovered.Info().Version)

	headFraction, release, err := fm3.AcquireFractionByDataID(dataID)
	require.NoError(t, err)
	require.Len(t, searchSealed(t, headFraction, nil).IDs, 8)
	release()

	requireRetired(t, s3cli, source, sourceRefs)
	require.Len(t, fm3.FractionsSnapshot(), 1)
}

func TestCommitSkipMaskRemoteAbort(t *testing.T) {
	for _, stage := range []string{
		maskWriteStageRemotePlan, maskWriteStageRemoteManifest, maskWriteStageRemoteUnion,
		maskWriteStageRemoteInfo, maskWriteStageRemotePublished,
	} {
		t.Run(stage, func(t *testing.T) {
			fm, tearDown := setupReplacementTest(t)
			defer tearDown()

			sourcePath := addReplacementSource(t, fm, 10)
			dataID := filepath.Base(sourcePath)
			source := offloadFraction(t, fm, dataID, true)
			sourceRefs, err := source.FileRefs()
			require.NoError(t, err)

			dataDir := fm.lc.provider.config.DataDir
			var abortedBase string
			errAborted := errors.New("aborted by hook")
			maskCommitWriteHook = func(s string) error {
				if s != stage {
					return nil
				}
				plans := mustGlob(t, filepath.Join(dataDir, "*"+consts.ReplacementPlan))
				require.Len(t, plans, 1)
				abortedBase = strings.TrimSuffix(plans[0], consts.ReplacementPlan)
				return errAborted
			}

			err = fm.CommitSkipMask(dataID, "mask-1", []seq.LID{2})
			maskCommitWriteHook = nil
			require.ErrorIs(t, err, errAborted)

			require.Same(t, source, remoteHead(t, fm, dataID), "aborted commit must keep the source head")

			head, release, err := fm.AcquireFractionByDataID(dataID)
			require.NoError(t, err)
			require.Len(t, searchSealed(t, head, nil).IDs, 10, "source must stay readable")
			release()

			require.Eventually(t, func() bool {
				for _, suffix := range []string{
					consts.ReplacementPlan, consts.RemoteFractionTmpSuffix, consts.RemoteFractionDeletingSuffix,
					consts.RemoteFractionRetiredSuffix,
					consts.SkipMaskFileSuffix, consts.SkipMaskTmpFileSuffix,
				} {
					if len(mustGlob(t, filepath.Join(dataDir, "*"+suffix))) > 0 {
						return false
					}
				}
				return true
			}, 5*time.Second, 5*time.Millisecond, "aborted commit must not leave local files")
			require.Equal(t, []string{filepath.Join(dataDir, dataID+consts.RemoteFractionSuffix)},
				mustGlob(t, filepath.Join(dataDir, "*"+consts.RemoteFractionSuffix)),
				"aborted commit must not publish a new version")
			require.Empty(t, fm.lc.registry.replacingRemote)

			s3cli := fm.lc.provider.s3cli
			ctx := t.Context()
			require.Eventually(t, func() bool {
				for _, suffix := range []string{consts.InfoFileSuffix, consts.SkipMaskFileSuffix} {
					exists, err := s3cli.Exists(ctx, filepath.Base(abortedBase)+suffix)
					if err != nil || exists {
						return false
					}
				}
				return true
			}, 5*time.Second, 5*time.Millisecond, "objects uploaded by the aborted commit must be deleted")

			for suffix, ref := range sourceRefs {
				exists, err := s3cli.Exists(ctx, ref.Key)
				require.NoError(t, err)
				require.True(t, exists, "aborted commit must not touch inherited %s object", suffix)
			}
		})
	}
}

func TestCommitSkipMaskRemoteCrashRecovery(t *testing.T) {
	s3cli, stopS3 := setupS3Client(t)
	defer stopS3()

	for _, stage := range []string{
		maskWriteStageRemotePlan, maskWriteStageRemoteManifest, maskWriteStageRemotePublished,
	} {
		t.Run(stage, func(t *testing.T) {
			cfg := &Config{
				DataDir:                t.TempDir(),
				FracSize:               1 * uint64(units.MiB),
				TotalSize:              uint64(units.GiB),
				Fraction:               frac.Config{},
				OffloadingEnabled:      true,
				OffloadingRetryDelay:   time.Millisecond,
				RemoteRemoveRetryDelay: time.Millisecond,
			}
			fm, stop, err := New(t.Context(), cfg, s3cli)
			require.NoError(t, err)

			sourcePath := addReplacementSource(t, fm, 10)
			dataID := filepath.Base(sourcePath)
			source := offloadFraction(t, fm, dataID, true)
			sourceRefs, err := source.FileRefs()
			require.NoError(t, err)

			maskCommitWriteHook = func(s string) error {
				if s == stage {
					panic("simulated crash")
				}
				return nil
			}

			func() {
				defer func() { _ = recover() }()
				_ = fm.CommitSkipMask(dataID, "mask-1", []seq.LID{2, 4})
			}()

			maskCommitWriteHook = nil

			plans := mustGlob(t, filepath.Join(cfg.DataDir, "*"+consts.ReplacementPlan))
			require.Len(t, plans, 1)
			producedBase := strings.TrimSuffix(plans[0], consts.ReplacementPlan)
			producedName := filepath.Base(producedBase)

			stop()

			fm2, stop2, err := New(t.Context(), cfg, s3cli)
			require.NoError(t, err)
			defer stop2()

			head := remoteHead(t, fm2, dataID)

			require.NoFileExists(t, producedBase+consts.ReplacementPlan,
				"recovery must resolve the plan: retired versions carry their own markers")

			if stage == maskWriteStageRemotePublished {
				require.Equal(t, producedName, head.Info().Name())
				require.Equal(t, uint64(1), head.Info().Version)
				require.Equal(t, frac.SkipMaskComplete, head.Info().SkipMasks["mask-1"])

				lids, err := head.SkipMaskLIDs()
				require.NoError(t, err)
				require.Equal(t, []seq.LID{2, 4}, lids)

				require.Len(t, searchSealed(t, head, nil).IDs, 8)
				require.Len(t, searchSealed(t, head, func(p *processor.SearchParams) { p.IgnoreSkipMasks = true }).IDs, 10)

				requireRetired(t, s3cli, source, sourceRefs)
			} else {
				require.Equal(t, dataID, head.Info().Name())
				require.Equal(t, uint64(0), head.Info().Version)
				require.Empty(t, head.Info().SkipMasks)
				require.Len(t, searchSealed(t, head, nil).IDs, 10, "rolled back mask must not hide anything")

				lids, err := head.SkipMaskLIDs()
				require.NoError(t, err)
				require.Empty(t, lids)

				require.FileExists(t, filepath.Join(cfg.DataDir, dataID+consts.RemoteFractionSuffix))

				require.Eventually(t, func() bool {
					for _, suffix := range []string{consts.InfoFileSuffix, consts.SkipMaskFileSuffix} {
						exists, err := s3cli.Exists(t.Context(), producedName+suffix)
						if err != nil || exists {
							return false
						}
					}
					return true
				}, 5*time.Second, 5*time.Millisecond, "objects of the rolled back version must be deleted")

				require.Empty(t, mustGlob(t, producedBase+"*"), "rolled back version must not leave files")
			}

			for suffix, ref := range sourceRefs {
				if suffix == consts.InfoFileSuffix {
					continue
				}
				exists, err := s3cli.Exists(t.Context(), ref.Key)
				require.NoError(t, err)
				require.True(t, exists, "docs and index objects must survive the recovery: %s", suffix)
			}

			require.Len(t, fm2.FractionsSnapshot(), 1, "data id must have a single fraction after the recovery")
		})
	}
}

func TestAcquireFractionByDataID(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	_, _, err := fm.AcquireFractionByDataID("seq-db-unknown")
	require.ErrorIs(t, err, ErrNoFractionForDataID)

	sourcePath := addMaskedSource(t, fm, 10, "mask-1", []seq.LID{1})
	dataID := filepath.Base(sourcePath)

	f, release, err := fm.AcquireFractionByDataID(dataID)
	require.NoError(t, err)
	head := f.Info()
	sourceVersion := head.Version
	require.Equal(t, frac.SkipMaskComplete, head.SkipMasks["mask-1"])
	require.Empty(t, head.SkipMasks["mask-2"])
	release()

	require.NoError(t, fm.CommitSkipMask(dataID, "mask-2", []seq.LID{7}))

	f, release, err = fm.AcquireFractionByDataID(dataID)
	require.NoError(t, err)
	head = f.Info()
	require.Equal(t, sourceVersion+1, head.Version)
	require.Equal(t, frac.SkipMaskComplete, head.SkipMasks["mask-2"])
	release()
}

func TestCommitSkipMaskRejectsOrphanUnion(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	dataID := addReplacementSource(t, fm, 10)

	f, release, err := fm.AcquireFractionByDataID(dataID)
	require.NoError(t, err)
	sourcePath := f.Info().Path
	release()

	writeUnionFile(t, sourcePath, []seq.LID{3, 7})

	err = fm.CommitSkipMask(dataID, "mask-1", []seq.LID{9})
	require.ErrorContains(t, err, "has no records in fraction info")

	f, release, err = fm.AcquireFractionByDataID(dataID)
	require.NoError(t, err)
	require.Equal(t, sourcePath, f.Info().Path)
	require.Empty(t, f.Info().SkipMasks)
	release()

	fracs, releaseFracs := fm.AcquireFractionsFunc(func(f frac.Fraction) bool {
		return f.Info().Name() == dataID
	})
	require.Len(t, fracs, 1)
	require.Len(t, searchSealed(t, fracs[0], nil).IDs, 10, "orphan union must not hide documents")
	for _, release := range releaseFracs {
		release()
	}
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

func TestMergeMaskLIDs(t *testing.T) {
	tests := []struct {
		name      string
		union     []seq.LID
		candidate []seq.LID

		want    []seq.LID
		changed bool
	}{
		{
			name: "empty",
		},
		{
			name:      "first_mask",
			candidate: []seq.LID{2, 5, 9},
			want:      []seq.LID{2, 5, 9},
			changed:   true,
		},
		{
			name:      "interleaved",
			union:     []seq.LID{3, 7, 11},
			candidate: []seq.LID{2, 4, 8, 12},
			want:      []seq.LID{2, 3, 4, 7, 8, 11, 12},
			changed:   true,
		},
		{
			name:      "candidate_is_subset",
			union:     []seq.LID{3, 7, 11},
			candidate: []seq.LID{3, 7, 11},
			want:      []seq.LID{3, 7, 11},
		},
		{
			name:      "candidate_is_smaller",
			union:     []seq.LID{5, 6},
			candidate: []seq.LID{1, 2},
			want:      []seq.LID{1, 2, 5, 6},
			changed:   true,
		},
		{
			name:      "candidate_is_greater",
			union:     []seq.LID{1, 2},
			candidate: []seq.LID{5, 6},
			want:      []seq.LID{1, 2, 5, 6},
			changed:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			candidate := slices.Clone(tt.candidate)

			got, changed := mergeMaskLIDs(tt.union, tt.candidate)

			if tt.want == nil {
				require.Empty(t, got)
			} else {
				require.Equal(t, tt.want, got)
			}
			require.Equal(t, tt.changed, changed)
			require.Equal(t, candidate, tt.candidate, "candidate must not be modified")
			require.True(t, slices.IsSorted(got))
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

func TestCommitSkipMaskRemoteDeletionDuringRetirement(t *testing.T) {
	s3cli, stopS3 := setupS3Client(t)
	defer stopS3()

	cfg := &Config{
		DataDir:                t.TempDir(),
		FracSize:               1 * uint64(units.MiB),
		TotalSize:              uint64(units.GiB),
		Fraction:               frac.Config{},
		OffloadingEnabled:      true,
		OffloadingRetryDelay:   time.Millisecond,
		RemoteRemoveRetryDelay: time.Hour,
	}
	fm, stop, err := New(t.Context(), cfg, s3cli)
	require.NoError(t, err)

	sourcePath := addReplacementSource(t, fm, 10)
	dataID := filepath.Base(sourcePath)
	source := offloadFraction(t, fm, dataID, true)
	sourceRefs, err := source.FileRefs()
	require.NoError(t, err)

	require.NoError(t, fm.CommitSkipMask(dataID, "mask-1", []seq.LID{2, 4}))
	head := remoteHead(t, fm, dataID)
	headRefs, err := head.FileRefs()
	require.NoError(t, err)

	// The cleaner does not run before the stop: the replaced version is
	// retired, but its objects are not deleted yet.
	marker := filepath.Join(cfg.DataDir, dataID+consts.RemoteFractionRetiredSuffix)
	require.FileExists(t, marker)
	stop()

	// The published version is being deleted as a whole fraction: its marker
	// gave way to the deleting one, while the retirement is not finished.
	deletingMarker := filepath.Join(cfg.DataDir, head.Info().Name()+consts.RemoteFractionDeletingSuffix)
	require.NoError(t, os.Rename(
		filepath.Join(cfg.DataDir, head.Info().Name()+consts.RemoteFractionSuffix),
		deletingMarker,
	))

	// The cleaner does not run before the next stop: the start must only recover.
	fm2, stop2, err := New(t.Context(), cfg, s3cli)
	require.NoError(t, err)
	require.Empty(t, fm2.FractionsSnapshot(),
		"neither version must be loaded: the replaced one is retired, its successor is being deleted")
	require.FileExists(t, marker, "retired version must stay marked until its objects are deleted")
	require.FileExists(t, deletingMarker, "deletion intent must stay until the objects are deleted")
	stop2()

	cfg.RemoteRemoveRetryDelay = time.Millisecond
	fm3, stop3, err := New(t.Context(), cfg, s3cli)
	require.NoError(t, err)
	defer stop3()

	require.Eventually(t, func() bool {
		return len(mustGlob(t, filepath.Join(cfg.DataDir, dataID+"*"))) == 0 &&
			len(mustGlob(t, filepath.Join(cfg.DataDir, head.Info().Name()+"*"))) == 0
	}, 10*time.Second, 10*time.Millisecond, "both versions must be removed with their markers")

	ctx := t.Context()
	for suffix, ref := range headRefs {
		exists, err := s3cli.Exists(ctx, ref.Key)
		require.NoError(t, err)
		require.False(t, exists, "object %s of the deleted fraction must be removed", suffix)
	}
	for suffix, ref := range sourceRefs {
		if suffix == consts.InfoFileSuffix {
			continue
		}
		exists, err := s3cli.Exists(ctx, ref.Key)
		require.NoError(t, err)
		require.False(t, exists, "object %s must be removed together with the deleted fraction", suffix)
	}
	require.Empty(t, fm3.FractionsSnapshot())
}

func TestCommitSkipMaskRemoteFailedRollbackKeepsSourceClaimed(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("the test makes the data directory read-only, which does not stop root")
	}

	s3cli, stopS3 := setupS3Client(t)
	defer stopS3()

	cfg := &Config{
		DataDir:                t.TempDir(),
		FracSize:               1 * uint64(units.MiB),
		TotalSize:              uint64(units.GiB),
		Fraction:               frac.Config{},
		OffloadingEnabled:      true,
		OffloadingRetryDelay:   time.Millisecond,
		RemoteRemoveRetryDelay: time.Millisecond,
	}
	t.Cleanup(func() { _ = os.Chmod(cfg.DataDir, 0o755) })

	fm, stop, err := New(t.Context(), cfg, s3cli)
	require.NoError(t, err)

	sourcePath := addReplacementSource(t, fm, 10)
	dataID := filepath.Base(sourcePath)
	source := offloadFraction(t, fm, dataID, true)
	sourceRefs, err := source.FileRefs()
	require.NoError(t, err)

	// Local writes fail once the output is published: the source can't be
	// retired, and the output can't be rolled back.
	locked := false
	maskCommitWriteHook = func(stage string) error {
		if stage == maskWriteStageRemotePublished && !locked {
			require.NoError(t, os.Chmod(cfg.DataDir, 0o555))
			locked = true
		}
		return nil
	}
	t.Cleanup(func() { maskCommitWriteHook = nil })

	err = fm.CommitSkipMask(dataID, "mask-1", []seq.LID{2, 4})
	maskCommitWriteHook = nil
	require.Error(t, err)
	require.True(t, locked)
	require.NoError(t, os.Chmod(cfg.DataDir, 0o755))

	// The source stays the claimed head: a new version must not be published
	// next to the output that is still on disk with its plan.
	registry := fm.lc.registry
	registry.mu.RLock()
	require.Len(t, registry.replacingRemote, 1)
	require.Zero(t, registry.remotes.Len())
	registry.mu.RUnlock()
	require.Same(t, source, remoteHead(t, fm, dataID))

	err = fm.CommitSkipMask(dataID, "mask-1", []seq.LID{2, 4})
	require.ErrorIs(t, err, ErrReplacementClaimFailed)

	stop()

	// The start takes the published output for the committed version.
	fm2, stop2, err := New(t.Context(), cfg, s3cli)
	require.NoError(t, err)
	defer stop2()

	head := remoteHead(t, fm2, dataID)
	require.Equal(t, uint64(1), head.Info().Version)
	require.Equal(t, frac.SkipMaskComplete, head.Info().SkipMasks["mask-1"])
	require.Len(t, fm2.FractionsSnapshot(), 1, "data id must have a single fraction after the recovery")

	headFraction, release, err := fm2.AcquireFractionByDataID(dataID)
	require.NoError(t, err)
	require.Len(t, searchSealed(t, headFraction, nil).IDs, 8)
	release()

	requireRetired(t, s3cli, source, sourceRefs)
	require.Empty(t, mustGlob(t, filepath.Join(cfg.DataDir, "*"+consts.ReplacementPlan)))

	require.NoError(t, fm2.CommitSkipMask(dataID, "mask-2", []seq.LID{6}), "the recovered head must be replaceable")
	require.Equal(t, uint64(2), remoteHead(t, fm2, dataID).Info().Version)
}
