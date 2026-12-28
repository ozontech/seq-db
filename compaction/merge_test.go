package compaction

import (
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/processor"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/frac/skipmask"
	"github.com/ozontech/seq-db/parser"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
)

func TestMergeInheritsSkipMasks(t *testing.T) {
	fm, sealParams, stopManager := setupPlannerManager(t)
	defer stopManager()

	fractions := fm.SealedFractionsSnapshot()
	require.Len(t, fractions, 2)

	first, second := fractions[0], fractions[1]
	if first.Info().From > second.Info().From {
		first, second = second, first
	}

	commitMask := func(f frac.Fraction, maskID string, lids ...seq.LID) {
		t.Helper()
		require.NoError(t, fm.CommitSkipMask(f.Info().DataID, maskID, lids))
	}

	commitMask(first, "mask-all", 2)
	commitMask(second, "mask-all", 3)
	commitMask(first, "mask-one", 4)

	p := newTestPlanner(t, fm)
	task, ok := p.pick()
	require.True(t, ok)
	producedPath := task.replacement.ProducedPath()
	defer task.replacement.Release()

	preloaded, err := (&Executor{params: sealParams}).compact(task)
	require.NoError(t, err)

	wantLIDs := []seq.LID{3, 12, 14}
	wantMasks := map[string]frac.SkipMaskState{
		"mask-all": frac.SkipMaskComplete,
		"mask-one": frac.SkipMaskPartial,
	}

	require.Equal(t, wantMasks, preloaded.Info.SkipMasks)

	unionFile, err := os.Open(producedPath + consts.SkipMaskFileSuffix)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, unionFile.Close()) })

	lids, err := skipmask.ReadAll(unionFile, storage.NewReadLimiter(1, nil))
	require.NoError(t, err)
	require.Equal(t, wantLIDs, lids)

	infoData, err := os.ReadFile(producedPath + consts.InfoFileSuffix)
	require.NoError(t, err)

	var block sealed.BlockInfo
	require.NoError(t, block.Unpack(infoData))
	require.Equal(t, wantMasks, block.Info.SkipMasks)

	var indexSize int64
	for _, suffix := range []string{
		consts.InfoFileSuffix,
		consts.TokenFileSuffix,
		consts.OffsetsFileSuffix,
		consts.IDFileSuffix,
		consts.LIDFileSuffix,
	} {
		st, err := os.Stat(producedPath + suffix)
		require.NoError(t, err)
		indexSize += st.Size()
	}
	unionStat, err := os.Stat(producedPath + consts.SkipMaskFileSuffix)
	require.NoError(t, err)
	require.Equal(t, uint64(indexSize+unionStat.Size()), preloaded.Info.IndexOnDisk,
		"index size of the merged fraction must include the inherited union")

	unionData, err := os.ReadFile(producedPath + consts.SkipMaskFileSuffix)
	require.NoError(t, err)

	var onDisk skipmask.SkipMaskBinOut
	_, err = skipmask.UnmarshalSkipMask(&onDisk, unionData)
	require.NoError(t, err)
	require.Equal(t, wantLIDs, onDisk.LIDs)
}

func TestMergeWithoutSkipMasksWritesNoUnion(t *testing.T) {
	fm, sealParams, stopManager := setupPlannerManager(t)
	defer stopManager()

	p := newTestPlanner(t, fm)
	task, ok := p.pick()
	require.True(t, ok)
	defer task.replacement.Release()

	_, err := (&Executor{params: sealParams}).compact(task)
	require.NoError(t, err)

	require.NoFileExists(t, task.replacement.ProducedPath()+consts.SkipMaskFileSuffix)
}

func TestMergeFailsWhenSourceUnionIsMissing(t *testing.T) {
	fm, sealParams, stopManager := setupPlannerManager(t)
	defer stopManager()

	dataID := fm.SealedFractionsSnapshot()[0].Info().DataID
	require.NoError(t, fm.CommitSkipMask(dataID, "mask", []seq.LID{2}))

	f, release, err := fm.AcquireFractionByDataID(dataID)
	require.NoError(t, err)
	unionPath := f.Info().Path + consts.SkipMaskFileSuffix
	release()

	require.NoError(t, os.Remove(unionPath))

	p := newTestPlanner(t, fm)
	task, ok := p.pick()
	require.True(t, ok)

	_, err = (&Executor{params: sealParams}).compact(task)
	require.ErrorContains(t, err, "skip mask file")

	producedPath := task.replacement.ProducedPath()
	require.NoFileExists(t, producedPath+consts.InfoFileSuffix)
	require.NoFileExists(t, producedPath+consts.SkipMaskFileSuffix)

	task.replacement.Release()

	require.Len(t, fm.SealedFractionsSnapshot(), 2)
	require.NoFileExists(t, producedPath+consts.IDFileSuffix)
}

func TestMergeCrashRecovery(t *testing.T) {
	tests := []struct {
		name   string
		crash  string
		commit bool
	}{
		{name: "before_union", crash: mergeStageIndex},
		{name: "after_union", crash: mergeStageUnion},
		{name: "after_info", crash: mergeStageInfo},
		{name: "after_docs_before_commit"},
		{name: "after_commit", commit: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := t.TempDir()
			fm, sealParams, stop := newPlannerManager(t, dataDir)
			for batch := range 2 {
				appendPlannerBatch(t, fm, batch)
			}

			for _, f := range fm.SealedFractionsSnapshot() {
				require.NoError(t, fm.CommitSkipMask(f.Info().DataID, "mask-all", []seq.LID{1}))
			}

			p := newTestPlanner(t, fm)
			task, ok := p.pick()
			require.True(t, ok)
			producedPath := task.replacement.ProducedPath()

			mergeWriteHook = func(stage string) error {
				if stage == tc.crash {
					panic("simulated crash")
				}
				return nil
			}

			func() {
				defer func() { _ = recover() }()

				preloaded, err := (&Executor{params: sealParams}).compact(task)
				require.NoError(t, err)

				if tc.commit {
					task.onComplete(preloaded, nil)
				}
			}()

			mergeWriteHook = nil
			stop()

			fm2, _, stop2 := newPlannerManager(t, dataDir)
			defer stop2()

			fractions := fm2.SealedFractionsSnapshot()

			if tc.crash != "" {
				require.Len(t, fractions, 2)
				for _, f := range fractions {
					require.Len(t, searchFraction(t, f), 9)
				}

				leftovers, err := filepath.Glob(producedPath + "*")
				require.NoError(t, err)
				require.Empty(t, leftovers)
				return
			}

			require.Len(t, fractions, 1)

			produced := fractions[0]
			require.Equal(t, filepath.Base(producedPath), produced.Info().Name())
			require.Equal(t, map[string]frac.SkipMaskState{
				"mask-all": frac.SkipMaskComplete,
			}, produced.Info().SkipMasks)

			hidden := []seq.ID{seq.SimpleID(10), seq.SimpleID(20)}

			found := searchFraction(t, produced)
			require.Len(t, found, 18)
			for _, id := range hidden {
				require.NotContains(t, found, id)
			}

			docs, err := produced.Fetch(t.Context(), hidden, false)
			require.NoError(t, err)
			require.Len(t, docs, 2)
			for _, doc := range docs {
				require.Nil(t, doc)
			}

			raw, err := produced.Fetch(t.Context(), hidden, true)
			require.NoError(t, err)
			for _, doc := range raw {
				require.NotNil(t, doc)
			}
		})
	}
}

func searchFraction(t *testing.T, f frac.Fraction) []seq.ID {
	t.Helper()

	ast, err := parser.ParseSeqQL("*", seq.Mapping{})
	require.NoError(t, err)

	qpr, err := f.Search(t.Context(), processor.SearchParams{
		AST:   ast.Root,
		From:  0,
		To:    math.MaxUint64,
		Limit: math.MaxInt32,
	})
	require.NoError(t, err)

	return qpr.IDs.IDs()
}
