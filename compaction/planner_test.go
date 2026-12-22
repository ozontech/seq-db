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

func TestPlannerWaitsForStartGate(t *testing.T) {
	fm, sealParams, stopManager := setupPlannerManager(t)
	defer stopManager()

	gate := make(chan struct{})
	p := NewPlanner(t.Context(), fm, Config{
		Enabled:          true,
		MergeTrigger:     2,
		MergeFanIn:       10,
		MergeFanOutSize:  uint64(10 * units.MiB),
		BucketLowerbound: 0,
		BucketUpperbound: 1000,
		TimeWindow:       time.Hour,
		TickInterval:     10 * time.Millisecond,
	}, gate)
	executor := NewExecutor(1, sealParams, p)

	compacted := func() bool { return len(fm.SealedFractionsSnapshot()) == 1 }
	require.Never(t, compacted, 100*time.Millisecond, 10*time.Millisecond, "compaction started before the gate was opened")

	close(gate)
	require.Eventually(t, compacted, 10*time.Second, 10*time.Millisecond, "compaction did not start after the gate was opened")

	executor.Stop()
}

func TestPlannerStopWhileGated(t *testing.T) {
	fm, _, stopManager := setupPlannerManager(t)
	defer stopManager()

	p := NewPlanner(t.Context(), fm, Config{Enabled: true, TickInterval: time.Hour}, make(chan struct{}))

	stopped := make(chan struct{})
	go func() {
		p.stop()
		close(stopped)
	}()

	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "gated planner did not stop")
	}

	require.Len(t, fm.SealedFractionsSnapshot(), 2)
}

func setupPlannerManager(t *testing.T) (*fracmanager.FracManager, frac.SealParams, func()) {
	t.Helper()
	cfg := &fracmanager.Config{
		DataDir:   t.TempDir(),
		FracSize:  uint64(units.MiB),
		TotalSize: uint64(10 * units.MiB),
		CacheSize: uint64(units.MiB),
		Fraction:  frac.Config{},
	}
	fm, stop, err := fracmanager.New(t.Context(), cfg, nil)
	require.NoError(t, err)

	for batch := range 2 {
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

	return fm, cfg.SealParams, stop
}

func newTestPlanner(t *testing.T, fm *fracmanager.FracManager) *planner {
	t.Helper()
	return NewPlanner(t.Context(), fm, Config{
		MergeTrigger:     2,
		MergeFanIn:       10,
		MergeFanOutSize:  uint64(10 * units.MiB),
		BucketLowerbound: 0,
		BucketUpperbound: 1000,
		TimeWindow:       time.Hour,
	}, nil)
}

func plannerSourceNames(fm *fracmanager.FracManager) []string {
	fractions := fm.SealedFractionsSnapshot()
	result := make([]string, len(fractions))
	for i, f := range fractions {
		result[i] = f.Info().Name()
	}
	return result
}
