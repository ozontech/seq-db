package fracmanager

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alecthomas/units"
	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/active"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/sealing"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage/s3"
)

func TestReplacementCommit(t *testing.T) {
	for _, sourceCount := range []int{1, 3} {
		t.Run(fmt.Sprintf("%d_sources", sourceCount), func(t *testing.T) {
			fm, tearDown := setupReplacementTest(t)
			defer tearDown()

			sourceNames := make([]string, sourceCount)
			for i := range sourceNames {
				sourceNames[i] = addReplacementSource(t, fm, 10+i)
			}

			r, err := fm.StartReplacement(sourceNames)
			require.NoError(t, err)
			require.Len(t, r.Fractions(), sourceCount)

			planData, err := os.ReadFile(r.ProducedPath() + consts.ReplacementPlan)
			require.NoError(t, err)
			var plan replacementPlan
			require.NoError(t, json.Unmarshal(planData, &plan))
			require.Equal(t, sourceNames, plan.Participants)

			preloaded := buildReplacementOutput(t, fm, r.ProducedPath(), 7)
			require.NoError(t, r.Commit(fm.NewSealedPreloaded(r.ProducedPath(), preloaded)))

			producedName := filepath.Base(r.ProducedPath())
			produced, release, ok := fm.AcquireFraction(producedName)
			require.True(t, ok)
			require.Equal(t, uint32(7), produced.Info().DocsTotal)
			release()

			cached, ok := fm.lc.infoCache.Get(producedName)
			require.True(t, ok)
			require.Same(t, preloaded.Info, cached)

			for _, name := range sourceNames {
				_, release, ok = fm.AcquireFraction(name)
				require.False(t, ok)
				release()

				_, ok = fm.lc.infoCache.Get(name)
				require.False(t, ok)
			}

			require.NoFileExists(t, r.ProducedPath()+consts.ReplacementPlan)
			require.Empty(t, fm.lc.registry.replacing)
			require.Error(t, r.Commit(fm.NewSealedPreloaded(r.ProducedPath(), preloaded)))
		})
	}
}

func TestReplacementRelease(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourceName := addReplacementSource(t, fm, 10)
	r, err := fm.StartReplacement([]string{sourceName})
	require.NoError(t, err)

	require.NoError(t, os.WriteFile(r.ProducedPath()+consts.DocsFileSuffix, []byte("partial"), 0o644))
	require.NoError(t, os.WriteFile(r.ProducedPath()+consts.ReplacementPlanTmp, []byte("partial"), 0o644))
	r.Release()
	r.Release()

	require.NoFileExists(t, r.ProducedPath()+consts.DocsFileSuffix)
	require.NoFileExists(t, r.ProducedPath()+consts.ReplacementPlan)
	require.NoFileExists(t, r.ProducedPath()+consts.ReplacementPlanTmp)
	_, release, ok := fm.AcquireFraction(sourceName)
	require.True(t, ok)
	release()

	next, err := fm.StartReplacement([]string{sourceName})
	require.NoError(t, err)
	next.Release()
}

func TestReplacementCommitValidation(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourceName := addReplacementSource(t, fm, 10)
	r, err := fm.StartReplacement([]string{sourceName})
	require.NoError(t, err)

	require.Error(t, r.Commit(nil))
	require.Error(t, r.Commit(&sealed.Sealed{}))

	mismatch := &sealed.PreloadedData{Info: &frac.Info{Path: fm.GenerateFractionName()}}
	require.Error(t, r.Commit(fm.NewSealedPreloaded(r.producedPath, mismatch)))

	r.Release()
	require.Error(t, r.Commit(fm.NewSealedPreloaded(r.producedPath, mismatch)))
}

func TestReplacementCommitWaitsForReader(t *testing.T) {
	fm, tearDown := setupReplacementTest(t)
	defer tearDown()

	sourceName := addReplacementSource(t, fm, 10)
	r, err := fm.StartReplacement([]string{sourceName})
	require.NoError(t, err)
	preloaded := buildReplacementOutput(t, fm, r.ProducedPath(), 7)

	_, releaseReader, ok := fm.AcquireFraction(sourceName)
	require.True(t, ok)

	committed := make(chan error, 1)
	go func() {
		committed <- r.Commit(fm.NewSealedPreloaded(r.ProducedPath(), preloaded))
	}()

	producedName := filepath.Base(r.ProducedPath())
	visible := assert.Eventually(t, func() bool {
		_, release, ok := fm.AcquireFraction(producedName)
		if ok {
			release()
		}
		return ok
	}, time.Second, time.Millisecond)

	select {
	case err := <-committed:
		require.NoError(t, err)
		require.Fail(t, "commit returned while source reader was active")
	default:
	}

	_, release, ok := fm.AcquireFraction(sourceName)
	require.False(t, ok)
	release()
	require.FileExists(t, r.Fractions()[0].BaseFileName+consts.DocsFileSuffix)

	releaseReader()
	require.True(t, visible)
	require.NoError(t, <-committed)
	require.NoFileExists(t, r.Fractions()[0].BaseFileName+consts.DocsFileSuffix)
}

func setupReplacementTest(t *testing.T) (*FracManager, func()) {
	t.Helper()
	lc, tearDown := setupLifecycle(t, nil)
	return &FracManager{lc: lc, ctx: t.Context()}, tearDown
}

func addReplacementSource(t *testing.T, fm *FracManager, docCount int) string {
	t.Helper()
	appender := fm.lc.registry.appender()
	appendDocsToActive(t, appender.Active, docCount)

	wg := sync.WaitGroup{}
	fm.lc.rotate(0, &wg)
	wg.Wait()
	return appender.Info().Name()
}

func buildReplacementOutput(t *testing.T, fm *FracManager, producedPath string, docCount int) *sealed.PreloadedData {
	t.Helper()
	activeFrac := fm.lc.provider.NewActive(producedPath)
	appendDocsToActive(t, activeFrac, docCount)

	src, err := active.NewActiveSealingSource(activeFrac, fm.lc.provider.config.SealParams, nil)
	require.NoError(t, err)
	preloaded, err := sealing.Seal(src, fm.lc.provider.config.SealParams)
	require.NoError(t, err)
	activeFrac.Release()
	return preloaded
}

// s3Outage fails object uploads or deletions on demand: during an outage
// remote storage can answer some requests and not others.
type s3Outage struct {
	http.Handler
	uploadsDown  atomic.Bool
	removalsDown atomic.Bool
}

func (o *s3Outage) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var down *atomic.Bool
	switch {
	case r.Method == http.MethodPut:
		down = &o.uploadsDown
	case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
		down = &o.removalsDown
	}
	if down != nil && down.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}

	o.Handler.ServeHTTP(w, r)
}

// newOutageS3 starts remote storage placed behind s3Outage.
func newOutageS3(t *testing.T) (*s3.Client, *s3Outage) {
	t.Helper()

	backend := s3mem.New()
	outage := &s3Outage{Handler: gofakes3.New(backend).Server()}
	server := httptest.NewServer(outage)
	t.Cleanup(server.Close)

	bucket := fmt.Sprintf("bucket_%d", time.Now().UnixNano())
	require.NoError(t, backend.CreateBucket(bucket))
	s3cli, err := s3.NewClient(server.URL, "ACCESS_KEY", "SECRET_KEY", "eu-west-3", bucket)
	require.NoError(t, err)

	return s3cli, outage
}

// newRemoteReplacementStore starts a fraction manager with offloading enabled
// and remote storage placed behind s3Outage.
func newRemoteReplacementStore(t *testing.T) (*FracManager, func(), *s3Outage) {
	t.Helper()

	s3cli, outage := newOutageS3(t)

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

	return fm, stop, outage
}

func TestRemoteReplacementReleaseRemoveFailure(t *testing.T) {
	for _, tt := range []struct {
		name    string
		restart bool
	}{
		{name: "retried_in_process"},
		{name: "survives_restart", restart: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fm, stop, outage := newRemoteReplacementStore(t)

			sourcePath := addReplacementSource(t, fm, 10)
			dataID := filepath.Base(sourcePath)
			source := offloadFraction(t, fm, dataID, true)
			s3cli := fm.lc.provider.s3cli
			dataDir := fm.lc.provider.config.DataDir

			// The commit fails between the two uploads, and the storage refuses
			// the deletion of the objects uploaded before the failure.
			outage.removalsDown.Store(true)
			errAborted := errors.New("aborted by hook")
			maskCommitWriteHook = func(stage string) error {
				if stage == maskWriteStageRemoteInfo {
					return errAborted
				}
				return nil
			}
			err := fm.CommitSkipMask(dataID, "mask-1", []seq.LID{2})
			maskCommitWriteHook = nil
			require.ErrorIs(t, err, errAborted)

			// The abort resolves the plan: the aborted version is marked for removal.
			markers := mustGlob(t, filepath.Join(dataDir, "*"+consts.RemoteFractionRetiredSuffix))
			require.Len(t, markers, 1)
			producedBase := strings.TrimSuffix(markers[0], consts.RemoteFractionRetiredSuffix)
			producedName := filepath.Base(producedBase)

			if tt.restart {
				stop()

				fm, stop, err = New(t.Context(), fm.lc.provider.config, s3cli)
				require.NoError(t, err)
			}
			defer stop()

			assertRemovalPending := func(t *testing.T) {
				t.Helper()

				require.Equal(t, source.Info().Name(), remoteHead(t, fm, dataID).Info().Name(), "source must stay the head")
				require.Len(t, fm.FractionsSnapshot(), 1, "aborted version must not be loaded")
				require.Equal(t, []string{producedBase + consts.RemoteFractionRetiredSuffix},
					mustGlob(t, producedBase+"*"),
					"the retired marker must stay until the objects are deleted")
				require.NoFileExists(t, producedBase+consts.ReplacementPlan)

				uploaded := 0
				for _, suffix := range []string{consts.SkipMaskFileSuffix, consts.InfoFileSuffix} {
					exists, err := s3cli.Exists(t.Context(), producedName+suffix)
					require.NoError(t, err)
					if exists {
						uploaded++
					}
				}
				require.Positive(t, uploaded, "objects uploaded before the failing stage must stay tracked, not orphaned")
			}
			assertRemovalPending(t)

			outage.uploadsDown.Store(false)
			outage.removalsDown.Store(false)

			require.Eventually(t, func() bool { return len(mustGlob(t, producedBase+"*")) == 0 },
				10*time.Second, 10*time.Millisecond, "aborted version must be removed once S3 accepts deletions")
			for _, suffix := range []string{consts.SkipMaskFileSuffix, consts.InfoFileSuffix} {
				exists, err := s3cli.Exists(t.Context(), producedName+suffix)
				require.NoError(t, err)
				require.False(t, exists, "object %s of the aborted version must be deleted", suffix)
			}
			require.Len(t, fm.FractionsSnapshot(), 1)
		})
	}
}
