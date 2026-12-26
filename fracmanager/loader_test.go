package fracmanager

import (
	"context"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/config"
	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/active"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/frac/skipmask"
	"github.com/ozontech/seq-db/indexer"
	"github.com/ozontech/seq-db/seq"
)

func setupLoaderTest(t testing.TB, cfg *Config) (*fractionProvider, *Loader, func()) {
	fp, tearDown := setupFractionProvider(t, cfg)
	cfg = fp.config
	ic := NewFracInfoCache(filepath.Join(cfg.DataDir, consts.FracCacheFileSuffix))
	loader := NewLoader(cfg, fp, ic)
	return fp, loader, tearDown
}

func appendDocsToActive(t testing.TB, a *active.Active, docCount int) {
	dp := indexer.NewTestDocProvider()
	for i := 1; i <= docCount; i++ {
		doc := []byte("{\"timestamp\": 0, \"message\": \"msg\"}")
		dp.Append(doc, seq.SimpleID(int64(i)), "service:100500", "k8s_pod", "_all_:")
	}
	docs, metas := dp.Provide()

	wg := sync.WaitGroup{}
	wg.Add(1)
	err := a.Append(docs, metas, &wg)
	assert.NoError(t, err)
	wg.Wait()
}

func TestReplayWithEmptyActive(t *testing.T) {
	const fracCount = 50

	// setup
	fp, loader, tearDown := setupLoaderTest(t, &Config{ReplayWorkers: 10})
	defer tearDown()

	// fill data
	actives := make([]*active.Active, 0, fracCount)
	for i := 0; i < fracCount; i++ {
		a := fp.CreateActive()
		appendDocsToActive(t, a, 500+rand.Intn(100))
		actives = append(actives, a)
	}
	actives = append(actives, fp.CreateActive()) // last active frac is now empty

	// replay and seal
	a, sealedFracs, err := loader.replayAndSeal(t.Context(), actives, &epochTracker{})
	assert.NoError(t, err)

	// check
	assert.Equal(t, fracCount, len(sealedFracs), "should replay same number of fractions")
	for i := 0; i < fracCount; i++ {
		assert.Equal(t, actives[i].Info().Name(), sealedFracs[i].Info().Name(), "fraction %d should have same name", i)
		assert.Equal(t, actives[i].Info().DocsTotal, sealedFracs[i].Info().DocsTotal, "fraction %d should have same doc count", i)
	}
	assert.Equal(t, actives[fracCount].Info().Name(), a.Info().Name(), "last replayed fraction should have the same name as last fraction")
	assert.Equal(t, uint32(0), a.Info().DocsTotal, "last fraction should have no documents")
}

func TestReplayWithMultipleEmpty(t *testing.T) {
	const fracCount = 10

	// setup
	fp, loader, tearDown := setupLoaderTest(t, &Config{ReplayWorkers: 10})
	defer tearDown()

	// fill data
	nonEmpty := make([]*frac.Info, 0)
	actives := make([]*active.Active, 0, fracCount)
	for i := 0; i < fracCount; i++ {
		a := fp.CreateActive()
		if i%3 == 0 {
			appendDocsToActive(t, a, 500+rand.Intn(100))
			nonEmpty = append(nonEmpty, a.Info())
		}
		actives = append(actives, a)
	}
	actives = append(actives, fp.CreateActive()) // last active frac is now empty

	// replay and seal
	a, sealedFracs, err := loader.replayAndSeal(t.Context(), actives, &epochTracker{})
	assert.NoError(t, err)

	// checks
	assert.Equal(t, len(nonEmpty), len(sealedFracs), "non empty frac count doesn't match")
	for i, info := range nonEmpty {
		assert.Equal(t, info.Name(), sealedFracs[i].Info().Name(), "fraction %d should have same name", i)
		assert.Equal(t, info.DocsTotal, sealedFracs[i].Info().DocsTotal, "fraction %d should have same doc count", i)
	}
	assert.Equal(t, uint32(0), a.Info().DocsTotal, "new active fraction should be empty")
}

func TestReplayMultiple(t *testing.T) {
	const fracCount = 50

	// setup
	fp, loader, tearDown := setupLoaderTest(t, &Config{ReplayWorkers: 10})
	defer tearDown()

	// fill data
	actives := make([]*active.Active, 0, fracCount)
	for i := 0; i < fracCount; i++ {
		a := fp.CreateActive()
		appendDocsToActive(t, a, 500+rand.Intn(100))
		actives = append(actives, a)
	}
	a := fp.CreateActive()
	appendDocsToActive(t, a, 5)
	actives = append(actives, a)

	// replay and seal
	a, sealedFracs, err := loader.replayAndSeal(t.Context(), actives, &epochTracker{})
	assert.NoError(t, err)

	// checks
	assert.Equal(t, len(actives), len(sealedFracs)+1, "should replay same number of fractions")
	for i := 0; i < fracCount; i++ {
		assert.Equal(t, actives[i].Info().Name(), sealedFracs[i].Info().Name(), "fraction %d should have the same name", i)
		assert.Equal(t, actives[i].Info().DocsTotal, sealedFracs[i].Info().DocsTotal, "fraction %d should have the same doc count", i)
	}
	assert.Equal(t, actives[fracCount].Info().Name(), a.Info().Name(), "new active fraction should have the same name")
	assert.Equal(t, uint32(5), a.Info().DocsTotal, "new active fraction should not be empty")
}

func TestReplaySingleEmpty(t *testing.T) {
	// setup
	fp, loader, tearDown := setupLoaderTest(t, &Config{ReplayWorkers: 10})
	defer tearDown()

	// fill data: one empty fraction
	actives := []*active.Active{fp.CreateActive()}

	// replay and seal
	a, sealedFracs, err := loader.replayAndSeal(t.Context(), actives, &epochTracker{})
	assert.NoError(t, err)

	// checks
	assert.Equal(t, len(sealedFracs), 0, "no sealed")
	assert.Equal(t, actives[0].Info().Name(), a.Info().Name(), "replayed fraction should have the same name")
	assert.Equal(t, uint32(0), a.Info().DocsTotal, "no docs")
}

func TestReplayContextCancel(t *testing.T) {
	const fracCount = 20

	// setup
	fp, loader, tearDown := setupLoaderTest(t, &Config{ReplayWorkers: 10})
	defer tearDown()

	// fill data
	actives := make([]*active.Active, 0, fracCount)
	for i := 0; i < fracCount; i++ {
		a := fp.CreateActive()
		appendDocsToActive(t, a, 500+rand.Intn(100))
		actives = append(actives, a)
	}
	actives = append(actives, fp.CreateActive())

	// replay and seal
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Microsecond)
	defer cancel()

	_, _, err := loader.replayAndSeal(ctx, actives, &epochTracker{})

	// checks
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
}

func TestReplaySingleNonEmpty(t *testing.T) {
	// setup
	fp, loader, tearDown := setupLoaderTest(t, &Config{ReplayWorkers: 10})
	defer tearDown()

	// fill data
	actives := []*active.Active{fp.CreateActive()}
	appendDocsToActive(t, actives[0], 500+rand.Intn(100))

	// replay and seal
	a, sealedFracs, err := loader.replayAndSeal(t.Context(), actives, &epochTracker{})
	assert.NoError(t, err)

	assert.Equal(t, 0, len(sealedFracs), "sealed should be empty")
	assert.Equal(t, a.Info().Name(), actives[0].Info().Name(), "should have the same name")
	assert.Equal(t, a.Info().DocsTotal, actives[0].Info().DocsTotal, "should have the same doc count for replayed frac")
}

func TestMigrateReplacementPlans(t *testing.T) {
	t.Run("legacy", func(t *testing.T) {
		base := filepath.Join(t.TempDir(), fileBasePattern+"output")
		oldPath := base + consts.LegacyCompactionPlan
		newPath := base + consts.ReplacementPlan
		content := []byte(`{"participants":["seq-db-source"]}`)
		require.NoError(t, os.WriteFile(oldPath, content, defaultFilePermission))

		files, err := migrateReplacementPlans([]string{oldPath})
		require.NoError(t, err)
		require.Equal(t, []string{newPath}, files)
		require.NoFileExists(t, oldPath)
		require.FileExists(t, newPath)

		got, err := os.ReadFile(newPath)
		require.NoError(t, err)
		require.Equal(t, content, got)
	})

	t.Run("new", func(t *testing.T) {
		base := filepath.Join(t.TempDir(), fileBasePattern+"output")
		newPath := base + consts.ReplacementPlan
		content := []byte(`{"participants":["seq-db-source"]}`)
		require.NoError(t, os.WriteFile(newPath, content, defaultFilePermission))

		files, err := migrateReplacementPlans([]string{newPath})
		require.NoError(t, err)
		require.Equal(t, []string{newPath}, files)

		got, err := os.ReadFile(newPath)
		require.NoError(t, err)
		require.Equal(t, content, got)
	})
}

func TestDiscover(t *testing.T) {
	const fracCount = 16

	// setup
	fp, loader, tearDown := setupLoaderTest(t, nil)
	defer tearDown()

	// make some sealed fracs
	expectedSealed := map[string]*sealed.Sealed{}
	for range fracCount {
		a := fp.CreateActive()
		appendDocsToActive(t, a, 10+rand.Intn(10))
		s, err := fp.Seal(a)
		assert.NoError(t, err)
		expectedSealed[s.Info().Name()] = s
	}

	// make half sealed fracs remote
	expectedRemote := map[string]*sealed.Remote{}
	for n, s := range expectedSealed {
		if rand.Intn(2) != 0 {
			continue
		}
		r, err := fp.Offload(t.Context(), s)
		assert.NoError(t, err)
		expectedRemote[n] = r
		s.Suicide()
		delete(expectedSealed, n)
	}

	// make half sealed fracs deleted
	for n, s := range expectedSealed {
		if rand.Intn(2) != 0 {
			continue
		}
		s.Suicide()
		delete(expectedSealed, n)
	}

	// make half remote fracs deleted
	for n, r := range expectedRemote {
		if rand.Intn(2) != 0 {
			continue
		}
		assert.NoError(t, r.Suicide(t.Context()))
		delete(expectedRemote, n)
	}

	// make active
	a := fp.CreateActive()
	appendDocsToActive(t, a, 10+rand.Intn(10))

	// discover from FS
	actives, locals, remotes, _, err := loader.discover(t.Context())
	assert.NoError(t, err)

	// checks
	for _, s := range locals {
		n := s.Info().Name()
		_, ok := expectedSealed[n]
		delete(expectedSealed, n)
		assert.True(t, ok, "not deleted sealed should be discovered")
	}
	for _, s := range remotes {
		n := s.Info().Name()
		_, ok := expectedRemote[n]
		delete(expectedRemote, n)
		assert.True(t, ok, "not deleted remote should be discovered %s", n)
	}

	assert.Equal(t, 1, len(actives), "only one active should be discovered")
	assert.Equal(t, a.BaseFileName, actives[0].BaseFileName, "must be the same name")
	assert.Empty(t, expectedSealed, "we don't expect any more sealed fractions")
	assert.Empty(t, expectedRemote, "we don't expect any more remote fractions")
}

func TestDiscover_SkipMask(t *testing.T) {
	fp, loader, tearDown := setupLoaderTest(t, nil)
	defer tearDown()

	a := fp.CreateActive()
	appendDocsToActive(t, a, 10)
	s, err := fp.Seal(a)
	require.NoError(t, err)

	skipMaskPath := s.BaseFileName + consts.SkipMaskFileSuffix
	rawSkipMask := skipmask.MarshalSkipMask(nil, &skipmask.SkipMaskBinIn{})
	require.NoError(t, os.WriteFile(skipMaskPath, rawSkipMask, 0o644))

	actives, locals, remotes, remotesRemoving, err := loader.discover(t.Context())
	require.NoError(t, err)
	assert.Empty(t, actives)
	require.Len(t, locals, 1)
	assert.Empty(t, remotes)
	assert.Empty(t, remotesRemoving)
	assert.Equal(t, s.Info().Name(), locals[0].Info().Name())
	require.FileExists(t, skipMaskPath)
}

// createEmptyRemoteFile creates an empty .remote marker file on disk.
// An empty .remote means the fraction was offloaded in the legacy format
// (before info started being stored inside .remote itself).
func createEmptyRemoteFile(t testing.TB, basePath string) {
	t.Helper()

	err := os.WriteFile(basePath+consts.RemoteFractionSuffix, nil, 0o644)
	require.NoError(t, err)
}

// TestDiscover_RemoteFileWithInfo verifies that a fraction with non-empty .remote
// (created by offload, which stores info inside .remote itself) is detected
// as remote with the new split format (no S3 request needed).
// No .frac-cache
func TestDiscover_RemoteFileWithInfo(t *testing.T) {
	fp, loader, tearDown := setupLoaderTest(t, nil)
	defer tearDown()

	// Create a sealed fraction and offload it — this creates non-empty .remote on disk
	// (with serialized info) and uploads all files to S3.
	a := fp.CreateActive()
	appendDocsToActive(t, a, 10)
	s, err := fp.Seal(a)
	require.NoError(t, err)

	r, err := fp.Offload(t.Context(), s)
	require.NoError(t, err)
	require.NotNil(t, r)
	s.Suicide()

	// Now discover from FS.
	actives, locals, remotes, _, err := loader.discover(t.Context())
	require.NoError(t, err)

	assert.Empty(t, actives, "no active fractions expected")
	assert.Empty(t, locals, "no local fractions expected")
	require.Len(t, remotes, 1, "one remote fraction expected")

	remote := remotes[0]
	assert.Equal(t, r.Info().Name(), remote.Info().Name(), "remote fraction name should match")
	assert.False(t, remote.IsSingleIndex(), "remote fraction with info in .remote should be non-legacy")

	stat, err := os.Stat(remote.BaseFileName + consts.RemoteFractionSuffix)
	require.NoError(t, err, "file .remote must exists")
	assert.Greater(t, stat.Size(), int64(0), ".remote must contain serialized info")
}

func TestDiscover_RemoteLegacyInfoFile(t *testing.T) {
	fp, loader, tearDown := setupLoaderTest(t, nil)
	defer tearDown()

	a := fp.CreateActive()
	appendDocsToActive(t, a, 10)
	s, err := fp.Seal(a)
	require.NoError(t, err)

	r, err := fp.Offload(t.Context(), s)
	require.NoError(t, err)
	info, err := os.ReadFile(s.BaseFileName + consts.InfoFileSuffix)
	require.NoError(t, err)
	s.Suicide()
	require.NoError(t, os.WriteFile(r.BaseFileName+consts.RemoteFractionSuffix, info, 0o666))

	actives, locals, remotes, remotesRemoving, err := loader.discover(t.Context())
	require.NoError(t, err)
	assert.Empty(t, actives)
	assert.Empty(t, locals)
	assert.Empty(t, remotesRemoving)
	require.Len(t, remotes, 1)
	assert.Equal(t, r.Info().Name(), remotes[0].Info().Name())
	assert.Equal(t, r.Info().DocsTotal, remotes[0].Info().DocsTotal)
	assert.False(t, remotes[0].IsSingleIndex())
}

// TestDiscover_EmptyRemote_NewIndex verifies that a fraction with empty .remote
// and no .index in S3 (but split files exist) is detected as non-legacy remote.
// No .frac-cache
func TestDiscover_EmptyRemote_NewIndex(t *testing.T) {
	fp, loader, tearDown := setupLoaderTest(t, nil)
	defer tearDown()

	// Create a sealed fraction and offload it — this creates real files in S3.
	a := fp.CreateActive()
	appendDocsToActive(t, a, 10)
	s, err := fp.Seal(a)
	require.NoError(t, err)

	r, err := fp.Offload(t.Context(), s)
	require.NoError(t, err)
	require.NotNil(t, r)
	s.Suicide()

	basePath := r.BaseFileName

	// Overwrite .remote with an empty marker to simulate legacy offload format.
	createEmptyRemoteFile(t, basePath)

	// Discover from FS.
	actives, locals, remotes, _, err := loader.discover(t.Context())
	require.NoError(t, err)

	assert.Empty(t, actives, "no active fractions expected")
	assert.Empty(t, locals, "no local fractions expected")
	require.Len(t, remotes, 1, "one remote fraction expected")

	remote := remotes[0]
	assert.Equal(t, r.Info().Name(), remote.Info().Name(), "remote fraction name should match")
	assert.False(t, remote.IsSingleIndex(), "remote fraction without .index in S3 should be non-legacy")
}

// TestDiscover_EmptyRemote_CacheLegacy verifies that a fraction with empty .remote
// and cached Info with BinaryDataVer < V3 is detected as legacy remote.
func TestDiscover_EmptyRemote_CacheLegacy(t *testing.T) {
	fp, loader, tearDown := setupLoaderTest(t, nil)
	defer tearDown()

	// Create a sealed fraction and offload it.
	a := fp.CreateActive()
	appendDocsToActive(t, a, 10)
	s, err := fp.Seal(a)
	require.NoError(t, err)

	r, err := fp.Offload(t.Context(), s)
	require.NoError(t, err)
	require.NotNil(t, r)
	s.Suicide()

	basePath := r.BaseFileName
	baseName := r.Info().Name()

	// Overwrite .remote with an empty marker to simulate legacy offload format.
	createEmptyRemoteFile(t, basePath)

	// Add cached Info with BinaryDataVer < V3 (simulating legacy)
	// and IndexOnDisk > 0 so NewRemote fast path (info.IndexOnDisk > 0) works.
	cachedInfo := &frac.Info{
		Path:          basePath,
		DocsTotal:     r.Info().DocsTotal,
		BinaryDataVer: config.BinaryDataV2, // < V3 — legacy
		IndexOnDisk:   4096,                // > 0 — enables fast path in NewRemote
	}
	loader.infoCache.Add(cachedInfo)
	err = loader.infoCache.SyncWithDisk()
	require.NoError(t, err)

	// Discover from FS.
	actives, locals, remotes, _, err := loader.discover(t.Context())
	require.NoError(t, err)

	assert.Empty(t, actives, "no active fractions expected")
	assert.Empty(t, locals, "no local fractions expected")
	require.Len(t, remotes, 1, "one remote fraction expected")

	remote := remotes[0]
	assert.Equal(t, baseName, remote.Info().Name(), "remote fraction name should match")
	assert.True(t, remote.IsSingleIndex(), "remote fraction with cached BinaryDataVer<V3 should be legacy")
}

// TestDiscover_EmptyRemote_CacheNew verifies that a fraction with empty .remote
// and cached Info with BinaryDataVer >= V3 is detected as non-legacy remote.
// Since split format is known from cache, no S3 request should be made.
func TestDiscover_EmptyRemote_CacheNew(t *testing.T) {
	fp, loader, tearDown := setupLoaderTest(t, nil)
	defer tearDown()

	// Create a sealed fraction and offload it.
	a := fp.CreateActive()
	appendDocsToActive(t, a, 10)
	s, err := fp.Seal(a)
	require.NoError(t, err)

	// Add cached Info and sync to disk so loadedInfoCache inside discover() picks it up.
	loader.infoCache.Add(s.Info())
	err = loader.infoCache.SyncWithDisk()
	require.NoError(t, err)

	// Offload and remove localy
	r, err := fp.Offload(t.Context(), s)
	require.NoError(t, err)
	require.NotNil(t, r)
	s.Suicide()

	// Overwrite .remote with an empty marker to simulate legacy offload format.
	basePath := r.BaseFileName
	createEmptyRemoteFile(t, basePath)

	// Discover from FS.
	actives, locals, remotes, _, err := loader.discover(t.Context())
	require.NoError(t, err)

	assert.Empty(t, actives, "no active fractions expected")
	assert.Empty(t, locals, "no local fractions expected")
	require.Len(t, remotes, 1, "one remote fraction expected")

	remote := remotes[0]
	assert.Equal(t, r.Info().Name(), remote.Info().Name(), "remote fraction name should match")
	assert.False(t, remote.IsSingleIndex(), "remote fraction with cached BinaryDataVer>=V3 should be non-legacy")
}

// TestLoadRemote_Legacy verifies loading a legacy remote fraction using cached Info
// with IndexOnDisk > 0 (fast path — no S3 request for info loading).
func TestLoadRemote_Legacy(t *testing.T) {
	fp, loader, tearDown := setupLoaderTest(t, nil)
	defer tearDown()

	baseName := "seq-db-TESTLEGACYLOAD"
	basePath := filepath.Join(fp.config.DataDir, baseName)
	createEmptyRemoteFile(t, basePath)

	// Create cached Info with IndexOnDisk > 0 (legacy, fast path).
	cachedInfo := &frac.Info{
		Path:          basePath,
		BinaryDataVer: config.BinaryDataV2,
		DocsTotal:     100,
		IndexOnDisk:   4096,
	}
	loadedInfoCache := NewFracInfoCacheFromDisk(loader.infoCache.fullPath)
	loadedInfoCache.Add(cachedInfo)

	remote := loader.loadRemote(t.Context(), basePath, loadedInfoCache)
	require.NotNil(t, remote)
	assert.True(t, remote.IsSingleIndex(), "should be legacy")
}

// TestDiscover_ZombieRemote verifies recovery of an interrupted offloading:
// ._remote without .remote and without local files is a remote zombie - it
// is not loaded as searchable, its local leftovers are dropped, and it is
// returned for remote deletion (performed by maintenance ticks).
func TestDiscover_RetiredRemote(t *testing.T) {
	fp, loader, tearDown := setupLoaderTest(t, nil)
	defer tearDown()

	a := fp.CreateActive()
	appendDocsToActive(t, a, 10)
	s, err := fp.Seal(a)
	require.NoError(t, err)

	r, err := fp.Offload(t.Context(), s)
	require.NoError(t, err)

	// A version replaced by another one: only the retired marker is left.
	basePath := r.BaseFileName
	require.NoError(t, os.Rename(basePath+consts.RemoteFractionSuffix, basePath+consts.RemoteFractionRetiredSuffix))

	actives, locals, remotes, remotesRemoving, err := loader.discover(t.Context())
	require.NoError(t, err)

	assert.Empty(t, actives, "no active fractions expected")
	assert.Empty(t, locals, "no local fractions expected")
	assert.Empty(t, remotes, "retired version must not be loaded")
	require.Len(t, remotesRemoving, 1, "retired version must be scheduled for remote deletion")
	assert.Equal(t, filepath.Base(basePath), remotesRemoving[0].Info().Name())

	_, statErr := os.Stat(basePath + consts.RemoteFractionRetiredSuffix)
	assert.NoError(t, statErr, "retired marker must survive discovery")
}

func TestDiscover_ZombieRemote(t *testing.T) {
	fp, loader, tearDown := setupLoaderTest(t, nil)
	defer tearDown()

	// Create a sealed fraction and offload it — this creates real files in S3.
	a := fp.CreateActive()
	appendDocsToActive(t, a, 10)
	s, err := fp.Seal(a)
	require.NoError(t, err)

	r, err := fp.Offload(t.Context(), s)
	require.NoError(t, err)
	require.NotNil(t, r)

	// Simulate a lost fraction: local files are gone (removed after commit,
	// as cleanupRemoteFrac does), but the .remote marker was left as a
	// leftover ._remote intent marker.
	basePath := r.BaseFileName
	for _, suffix := range []string{
		consts.DocsFileSuffix, consts.SdocsFileSuffix,
		consts.InfoFileSuffix, consts.TokenFileSuffix,
		consts.OffsetsFileSuffix, consts.IDFileSuffix, consts.LIDFileSuffix,
	} {
		err := os.Remove(basePath + suffix)
		if err != nil && !os.IsNotExist(err) {
			require.NoError(t, err)
		}
	}
	err = os.Rename(basePath+consts.RemoteFractionSuffix, basePath+consts.RemoteFractionTmpSuffix)
	require.NoError(t, err)

	// Discover from FS: the zombie must be scheduled for remote deletion.
	// Note: the zombie fraction is a stub (no info loaded), so only its
	// base name is asserted.
	actives, locals, remotes, remotesRemoving, err := loader.discover(t.Context())
	require.NoError(t, err)

	assert.Empty(t, actives, "no active fractions expected")
	assert.Empty(t, locals, "no local fractions expected")
	assert.Empty(t, remotes, "zombie fraction must not be loaded as remote")
	require.Len(t, remotesRemoving, 1, "zombie must be scheduled for remote deletion")
	assert.Equal(t, filepath.Base(basePath), remotesRemoving[0].Info().Name())

	// Local leftovers must be dropped, but the ._remote marker must survive
	// until the remote deletion succeeds.
	_, statErr := os.Stat(basePath + consts.RemoteFractionTmpSuffix)
	assert.NoError(t, statErr, "._remote marker must survive discovery")

	// Partial remote files must still be there: deletion happens on ticks.
	exists, err := fp.s3cli.Exists(t.Context(), filepath.Base(basePath)+consts.DocsFileSuffix)
	require.NoError(t, err)
	assert.True(t, exists, "zombie files must stay until a maintenance tick removes them")
}

// TestDiscover_InterruptedOffloadingWithLocalFiles verifies that a fraction
// with ._remote (no .remote) but with local files intact is treated as a
// regular sealed fraction - the ordinary offloading cycle will retry it.
func TestDiscover_InterruptedOffloadingWithLocalFiles(t *testing.T) {
	fp, loader, tearDown := setupLoaderTest(t, nil)
	defer tearDown()

	// Create a sealed fraction without offloading it.
	a := fp.CreateActive()
	appendDocsToActive(t, a, 10)
	s, err := fp.Seal(a)
	require.NoError(t, err)

	// Simulate an interrupted offloading: intent marker without commit.
	basePath := s.BaseFileName
	err = os.WriteFile(basePath+consts.RemoteFractionTmpSuffix, nil, 0o644)
	require.NoError(t, err)

	// Discover from FS: the fraction must be loaded as local sealed.
	actives, locals, remotes, _, err := loader.discover(t.Context())
	require.NoError(t, err)

	assert.Empty(t, actives, "no active fractions expected")
	assert.Empty(t, remotes, "no remote fractions expected")
	require.Len(t, locals, 1, "fraction with local files must be loaded as sealed")
	assert.Equal(t, s.Info().Name(), locals[0].Info().Name())

	// The intent marker must survive discovery for later retry.
	_, statErr := os.Stat(basePath + consts.RemoteFractionTmpSuffix)
	assert.NoError(t, statErr, "._remote marker must survive discovery")
}

// TestDiscover_InterruptedDeletion verifies that a fraction with a
// .remote.del marker (remote deletion was interrupted after the
// marker rename) is scheduled for remote deletion: it is not searchable
// and must not be loaded as remote.
func TestDiscover_InterruptedDeletion(t *testing.T) {
	fp, loader, tearDown := setupLoaderTest(t, nil)
	defer tearDown()

	// Create a sealed fraction and offload it — this creates real files in S3.
	a := fp.CreateActive()
	appendDocsToActive(t, a, 10)
	s, err := fp.Seal(a)
	require.NoError(t, err)

	r, err := fp.Offload(t.Context(), s)
	require.NoError(t, err)
	require.NotNil(t, r)

	// Simulate an interrupted deletion: the marker was renamed to
	// .remote.del, but remote files were not deleted yet.
	basePath := r.BaseFileName
	err = os.Rename(
		basePath+consts.RemoteFractionSuffix,
		basePath+consts.RemoteFractionDeletingSuffix,
	)
	require.NoError(t, err)

	// Discover from FS: the fraction must be scheduled for remote deletion.
	actives, locals, remotes, remotesRemoving, err := loader.discover(t.Context())
	require.NoError(t, err)

	assert.Empty(t, actives, "no active fractions expected")
	assert.Empty(t, locals, "no local fractions expected")
	assert.Empty(t, remotes, "fraction pending deletion must not be loaded as remote")
	require.Len(t, remotesRemoving, 1, "fraction must be scheduled for remote deletion")
	assert.Equal(t, filepath.Base(basePath), remotesRemoving[0].Info().Name())

	// The deleting marker must survive discovery until the deletion succeeds.
	_, statErr := os.Stat(basePath + consts.RemoteFractionDeletingSuffix)
	assert.NoError(t, statErr, ".remote.del marker must survive discovery")
}

// TestDiscover_ZombieRemote_S3Unavailable verifies that a zombie fraction is
// discovered even when remote storage is unreachable at startup: the zombie
// stub skips info loading entirely, so the store must not fail to start.
func TestDiscover_ZombieRemote_S3Unavailable(t *testing.T) {
	fp, loader, tearDown := setupLoaderTest(t, nil)
	defer tearDown()

	// Create a zombie: ._remote intent marker without local files.
	basePath := fp.generateFractionName()
	require.NoError(t, os.WriteFile(basePath+consts.RemoteFractionTmpSuffix, nil, 0o644))

	// Make S3 unreachable before discovery.
	fp.s3cli = newBrokenS3Client(t)

	// Discover from FS: the zombie must still be scheduled for deletion.
	actives, locals, remotes, remotesRemoving, err := loader.discover(t.Context())
	require.NoError(t, err, "unreachable S3 must not prevent zombie discovery")

	assert.Empty(t, actives)
	assert.Empty(t, locals)
	assert.Empty(t, remotes)
	require.Len(t, remotesRemoving, 1, "zombie must be scheduled for remote deletion")
	assert.Equal(t, filepath.Base(basePath), remotesRemoving[0].Info().Name())

	// The intent marker must survive discovery.
	_, statErr := os.Stat(basePath + consts.RemoteFractionTmpSuffix)
	assert.NoError(t, statErr, "._remote marker must survive discovery")
}

func TestDiscoverInterruptedSorting(t *testing.T) {
	fp, loader, tearDown := setupLoaderTest(t, &Config{Fraction: frac.Config{KeepWalFile: true}})
	defer tearDown()
	actv := fp.CreateActive()
	appendDocsToActive(t, actv, 1)
	name := actv.BaseFileName
	actv.Release()

	require.NoError(t, os.WriteFile(name+consts.SdocsTmpFileSuffix, nil, 0o600))
	require.NoError(t, os.WriteFile(name+consts.SdocsFileSuffix, nil, 0o600))

	actives, locals, remotes, _, err := loader.discover(t.Context())

	require.NoError(t, err)
	require.Empty(t, locals)
	require.Empty(t, remotes)
	require.Len(t, actives, 1)
	defer actives[0].Release()
	require.NoFileExists(t, name+consts.SdocsTmpFileSuffix)
	require.NoFileExists(t, name+consts.SdocsFileSuffix)
	require.NoError(t, actives[0].Replay(t.Context()))
	docs, err := actives[0].Fetch(t.Context(), []seq.ID{seq.SimpleID(1)}, false)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte(`{"timestamp": 0, "message": "msg"}`)}, docs,
		"must recover active fraction despite unfinished .sdocs files")
}
