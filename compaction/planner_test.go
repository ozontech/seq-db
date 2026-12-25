package compaction

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/alecthomas/units"
	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/fracmanager"
	"github.com/ozontech/seq-db/indexer"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/skipmaskmanager"
)

func TestPlanner_Distribute(t *testing.T) {
	start := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	at := func(d time.Duration) uint64 {
		return uint64(start.Add(d).UnixMilli())
	}

	bins := (&planner{}).distribute(time.Hour, []fraction{
		&mockFraction{epoch: 0, creationTime: at(0)},
		&mockFraction{epoch: 1, creationTime: at(0)},
		&mockFraction{epoch: 1, creationTime: at(30 * time.Minute)},
		&mockFraction{epoch: 2, creationTime: at(45 * time.Minute)},
		&mockFraction{epoch: 2, creationTime: at(time.Hour)},
	})

	sizes := make(map[uint64][]int)
	for b, fracs := range bins {
		for _, f := range fracs {
			require.Equal(t, b.epoch, f.Info().Epoch)
		}
		sizes[b.epoch] = append(sizes[b.epoch], len(fracs))
	}

	require.Equal(t, map[uint64][]int{0: {1}, 1: {2}, 2: {1, 1}}, sizes)
}

type testSkipMaskEnqueuer struct {
	infos []*frac.Info
}

func (e *testSkipMaskEnqueuer) EnqueuePendingMasks(info *frac.Info) {
	e.infos = append(e.infos, info)
}

func TestPlannerUsesReplacement(t *testing.T) {
	fm, sealParams, stopManager := setupPlannerManager(t)
	defer stopManager()

	p := newTestPlanner(t, fm)
	sources := plannerSourceNames(fm)
	require.Len(t, sources, 2)

	executor := NewExecutor(1, sealParams, p)
	defer executor.Stop()

	task, ok := p.pick()
	require.True(t, ok)
	defer task.replacement.Release()

	planData, err := os.ReadFile(task.replacement.ProducedPath() + consts.ReplacementPlan)
	require.NoError(t, err)
	var plan struct {
		Participants []string `json:"participants"`
	}
	require.NoError(t, json.Unmarshal(planData, &plan))
	require.ElementsMatch(t, sources, plan.Participants)

	done := make(chan struct{})
	onComplete := task.onComplete
	task.onComplete = func(data *sealed.PreloadedData, err error) {
		defer close(done)
		onComplete(data, err)
	}
	p.tasks <- task

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		require.Fail(t, "compaction did not finish")
	}

	producedName := filepath.Base(task.replacement.ProducedPath())
	produced, release, ok := fm.AcquireFraction(producedName)
	require.True(t, ok)
	require.Equal(t, uint32(20), produced.Info().DocsTotal)
	release()

	for _, name := range sources {
		_, release, ok = fm.AcquireFraction(name)
		require.False(t, ok)
		release()
	}
	require.NoFileExists(t, task.replacement.ProducedPath()+consts.ReplacementPlan)
	require.NoFileExists(t, task.replacement.ProducedPath()+consts.ReplacementPlanTmp)
	require.Len(t, fm.SealedFractionsSnapshot(), 1)
}

func TestPlannerReleasesReplacementOnError(t *testing.T) {
	fm, _, stopManager := setupPlannerManager(t)
	defer stopManager()

	p := newTestPlanner(t, fm)
	defer p.stop()
	sources := plannerSourceNames(fm)

	task, ok := p.pick()
	require.True(t, ok)

	task.onComplete(nil, errors.New("merge failed"))

	for _, name := range sources {
		_, release, ok := fm.AcquireFraction(name)
		require.True(t, ok)
		release()
	}
	require.NoFileExists(t, task.replacement.ProducedPath()+consts.ReplacementPlan)
	require.NoFileExists(t, task.replacement.ProducedPath()+consts.ReplacementPlanTmp)
	require.Len(t, fm.SealedFractionsSnapshot(), 2)
}

func TestPlannerNotifiesAboutProducedFraction(t *testing.T) {
	fm, sealParams, stopManager := setupPlannerManager(t)
	defer stopManager()

	enqueuer := &testSkipMaskEnqueuer{}
	p := newTestPlannerWithSkipMasks(t, fm, enqueuer)

	task, ok := p.pick()
	require.True(t, ok)

	preloaded, err := (&Executor{params: sealParams}).compact(task)
	require.NoError(t, err)

	task.onComplete(preloaded, nil)

	require.Equal(t, []*frac.Info{preloaded.Info}, enqueuer.infos)
}

func TestPlannerDoesNotNotifyWithoutProducedFraction(t *testing.T) {
	fm, sealParams, stopManager := setupPlannerManager(t)
	defer stopManager()

	enqueuer := &testSkipMaskEnqueuer{}
	p := newTestPlannerWithSkipMasks(t, fm, enqueuer)

	failed, ok := p.pick()
	require.True(t, ok)
	failed.onComplete(nil, errors.New("merge failed"))

	empty, ok := p.pick()
	require.True(t, ok)
	empty.onComplete(nil, nil)

	broken, ok := p.pick()
	require.True(t, ok)
	preloaded, err := (&Executor{params: sealParams}).compact(broken)
	require.NoError(t, err)
	broken.onComplete(preloaded, errors.New("commit failed"))
	broken.replacement.Release()

	require.Empty(t, enqueuer.infos)
	require.Len(t, fm.SealedFractionsSnapshot(), 2)
}

type testMappingProvider struct{}

func (testMappingProvider) GetMapping() seq.Mapping {
	return seq.Mapping{}
}

func TestCompactionWithSkipMasks(t *testing.T) {
	tests := []struct {
		name   string
		ruleTo seq.MID

		wantVersion uint64
		wantVisible int
	}{
		{
			name:   "partial_produced_gets_mask_committed",
			ruleTo: 10,

			wantVersion: 1,
			wantVisible: 10,
		},
		{
			name:   "complete_produced_is_not_recalculated",
			ruleTo: 20,

			wantVersion: 0,
			wantVisible: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fm, sealParams, stopManager := setupPlannerManager(t)

			smm := newTestSkipMaskManager(t, skipmaskmanager.SkipMaskParams{Query: "*", From: 1, To: tc.ruleTo})
			require.NoError(t, smm.Start(fm, fm.SealedFractionsSnapshot()))
			require.Eventually(t, smm.IsDone, 10*time.Second, 10*time.Millisecond)

			p := NewPlanner(t.Context(), fm, Config{
				Enabled:          true,
				MergeTrigger:     2,
				MergeFanIn:       10,
				MergeFanOutSize:  uint64(10 * units.MiB),
				BucketLowerbound: 0,
				BucketUpperbound: 1000,
				TimeWindow:       time.Hour,
				TickInterval:     10 * time.Millisecond,
			}, smm)
			executor := NewExecutor(1, sealParams, p)

			t.Cleanup(func() {
				executor.Stop()
				smm.Stop()
				stopManager()
			})

			produced := requireProducedFraction(t, fm, smm, tc.wantVersion)

			require.Len(t, produced.Info().SkipMasks, 1)
			for _, state := range produced.Info().SkipMasks {
				require.Equal(t, frac.SkipMaskComplete, state)
			}

			requireFirstBatchHidden(t, produced, tc.wantVisible)
		})
	}
}

func TestMaskInFlightAgainstCompaction(t *testing.T) {
	fm, sealParams, stopManager := setupPlannerManager(t)

	first := firstBatchFraction(fm.SealedFractionsSnapshot())

	smm := newTestSkipMaskManager(t, skipmaskmanager.SkipMaskParams{Query: "*", From: 1, To: 10})
	require.NoError(t, smm.Start(fm, nil))

	t.Cleanup(func() {
		smm.Stop()
		stopManager()
	})

	p := newTestPlannerWithSkipMasks(t, fm, smm)
	task, ok := p.pick()
	require.True(t, ok)

	smm.EnqueuePendingMasks(first.Info())

	preloaded, err := (&Executor{params: sealParams}).compact(task)
	require.NoError(t, err)
	task.onComplete(preloaded, nil)

	produced := requireProducedFraction(t, fm, smm, 1)

	require.Len(t, produced.Info().SkipMasks, 1)
	for _, state := range produced.Info().SkipMasks {
		require.Equal(t, frac.SkipMaskComplete, state)
	}

	requireFirstBatchHidden(t, produced, 10)
}

func TestMaskPendingSurvivesRestart(t *testing.T) {
	dataDir := t.TempDir()
	fm, sealParams, stopManager := newPlannerManager(t, dataDir)
	for batch := range 2 {
		appendPlannerBatch(t, fm, batch)
	}

	first := firstBatchFraction(fm.SealedFractionsSnapshot())
	require.NoError(t, fm.CommitSkipMask(first.Info().DataID, "stale-mask", []seq.LID{1}))

	p := newTestPlanner(t, fm)
	task, ok := p.pick()
	require.True(t, ok)

	preloaded, err := (&Executor{params: sealParams}).compact(task)
	require.NoError(t, err)
	task.onComplete(preloaded, nil)

	fractions := fm.SealedFractionsSnapshot()
	require.Len(t, fractions, 1)
	require.Equal(t, uint64(0), fractions[0].Info().Version)
	require.Equal(t, map[string]frac.SkipMaskState{
		"stale-mask": frac.SkipMaskPartial,
	}, fractions[0].Info().SkipMasks)

	stopManager()

	fm2, _, stopManager2 := newPlannerManager(t, dataDir)
	defer stopManager2()

	smm := newTestSkipMaskManager(t, skipmaskmanager.SkipMaskParams{Query: "*", From: 1, To: 10})
	require.NoError(t, smm.Start(fm2, fm2.SealedFractionsSnapshot()))
	defer smm.Stop()

	produced := requireProducedFraction(t, fm2, smm, 1)

	require.Len(t, produced.Info().SkipMasks, 2)
	require.Equal(t, frac.SkipMaskPartial, produced.Info().SkipMasks["stale-mask"])

	committed := 0
	for _, state := range produced.Info().SkipMasks {
		if state == frac.SkipMaskComplete {
			committed++
		}
	}
	require.Equal(t, 1, committed)

	requireFirstBatchHidden(t, produced, 10)
}

func newTestSkipMaskManager(t *testing.T, rule skipmaskmanager.SkipMaskParams) *skipmaskmanager.SkipMaskManager {
	t.Helper()

	smm, err := skipmaskmanager.New(t.Context(), skipmaskmanager.Config{}, []skipmaskmanager.SkipMaskParams{rule}, testMappingProvider{})
	require.NoError(t, err)

	return smm
}

func firstBatchFraction(fractions []*sealed.Sealed) *sealed.Sealed {
	first := fractions[0]
	for _, f := range fractions[1:] {
		if f.Info().From < first.Info().From {
			first = f
		}
	}

	return first
}

func requireProducedFraction(t *testing.T, fm *fracmanager.FracManager, smm *skipmaskmanager.SkipMaskManager, wantVersion uint64) frac.Fraction {
	t.Helper()

	produced := func() frac.Fraction {
		fractions := fm.SealedFractionsSnapshot()
		if len(fractions) != 1 || fractions[0].Info().Version != wantVersion {
			return nil
		}
		return fractions[0]
	}
	require.Eventually(t, func() bool { return produced() != nil }, 10*time.Second, 10*time.Millisecond)
	require.Eventually(t, smm.IsDone, 10*time.Second, 10*time.Millisecond)
	require.Never(t, func() bool {
		return fm.SealedFractionsSnapshot()[0].Info().Version != wantVersion
	}, 200*time.Millisecond, 10*time.Millisecond)

	return produced()
}

func requireFirstBatchHidden(t *testing.T, produced frac.Fraction, wantVisible int) {
	t.Helper()

	require.Len(t, searchFraction(t, produced), wantVisible)

	ids := []seq.ID{seq.SimpleID(1), seq.SimpleID(10), seq.SimpleID(11), seq.SimpleID(20)}
	docs, err := produced.Fetch(t.Context(), ids, false)
	require.NoError(t, err)

	for i, doc := range docs {
		if i >= 2 && wantVisible > 0 {
			require.NotNil(t, doc)
		} else {
			require.Nil(t, doc)
		}
	}
}

func setupPlannerManager(t *testing.T) (*fracmanager.FracManager, frac.SealParams, func()) {
	t.Helper()

	fm, sealParams, stop := newPlannerManager(t, t.TempDir())

	for batch := range 2 {
		appendPlannerBatch(t, fm, batch)
	}

	return fm, sealParams, stop
}

func newPlannerManager(t *testing.T, dataDir string) (*fracmanager.FracManager, frac.SealParams, func()) {
	t.Helper()
	cfg := &fracmanager.Config{
		DataDir:   dataDir,
		FracSize:  uint64(units.MiB),
		TotalSize: uint64(10 * units.MiB),
		CacheSize: uint64(units.MiB),
		Fraction:  frac.Config{},
	}
	fm, stop, err := fracmanager.New(t.Context(), cfg, nil)
	require.NoError(t, err)

	return fm, cfg.SealParams, stop
}

func appendPlannerBatch(t *testing.T, fm *fracmanager.FracManager, batch int) {
	t.Helper()

	dp := indexer.NewTestDocProvider()
	for i := range 10 {
		doc := []byte(`{"timestamp":0,"message":"msg"}`)
		dp.Append(doc, seq.SimpleID(int64(batch*10+i+1)), "service:100500", "k8s_pod", "_all_:")
	}
	docs, metas := dp.Provide()
	require.NoError(t, fm.Append(t.Context(), docs, metas))
	fm.WaitIdleForTests()
	fm.SealForcedForTests()
}

func newTestPlanner(t *testing.T, fm *fracmanager.FracManager) *planner {
	t.Helper()

	return newTestPlannerWithSkipMasks(t, fm, &testSkipMaskEnqueuer{})
}

func newTestPlannerWithSkipMasks(t *testing.T, fm *fracmanager.FracManager, skipMasks skipMaskEnqueuer) *planner {
	t.Helper()
	return NewPlanner(t.Context(), fm, Config{
		MergeTrigger:     2,
		MergeFanIn:       10,
		MergeFanOutSize:  uint64(10 * units.MiB),
		BucketLowerbound: 0,
		BucketUpperbound: 1000,
		TimeWindow:       time.Hour,
	}, skipMasks)
}

func plannerSourceNames(fm *fracmanager.FracManager) []string {
	fractions := fm.SealedFractionsSnapshot()
	result := make([]string, len(fractions))
	for i, f := range fractions {
		result[i] = f.Info().Name()
	}
	return result
}
