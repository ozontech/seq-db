package fracmanager

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/active"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/sealing"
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
	require.FileExists(t, r.claimed[0].BaseFileName+consts.DocsFileSuffix)

	releaseReader()
	require.True(t, visible)
	require.NoError(t, <-committed)
	require.NoFileExists(t, r.claimed[0].BaseFileName+consts.DocsFileSuffix)
}

func setupReplacementTest(t *testing.T) (*FracManager, func()) {
	t.Helper()
	lc, tearDown := setupLifecycle(t, nil)
	return &FracManager{lc: lc}, tearDown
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
