package skipindex

import (
	"iter"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/fracmanager"
	"github.com/ozontech/seq-db/util/blockedbloom"
)

var testField = Field{Name: "trace_id", FalsePositiveRate: 0.01}

func TestBuilderEpochs(t *testing.T) {
	now := time.Now()
	dir := t.TempDir()

	fm := &testSource{
		bound: 3,
		fractions: fracmanager.List{
			testLocalFraction(0, now, "a"),
			testLocalFraction(1, now, "b"),
			testLocalFraction(2, now, "c"),
			testRemoteFraction(2, now),
			testLocalFraction(3, now, "d"),
		},
	}

	b := testBuilder(t, fm, testConfig(dir))

	b.tick(now)
	// Epoch 0 means that epochs are disabled, epoch 2 contains
	// a remote fraction and epoch 3 is still open, so only epoch 1 is built.
	assert.Equal(t, []uint64{1}, builtEpochs(t, dir))

	// Make every fraction of epoch 2 local.
	fm.fractions[3] = testLocalFraction(2, now, "e")

	b.tick(now)
	// Epoch 2 was skipped on the previous tick, so it is not built again.
	assert.Equal(t, []uint64{1}, builtEpochs(t, dir))

	// Advance the oldest non-closed epoch.
	fm.bound = 4

	b.tick(now)
	// Epoch 3 is closed now, so it is built as well.
	assert.Equal(t, []uint64{1, 3}, builtEpochs(t, dir))
}

func TestBuilderRefs(t *testing.T) {
	now := time.Now()
	dir := t.TempDir()

	tokens := []string{"a", "b", "c"}

	var sources fracmanager.List
	for _, token := range tokens {
		sources = append(sources, testLocalFraction(1, now, token))
	}

	fm := &testSource{bound: 2, fractions: sources}

	var reads int
	sources[0].(*testLocal).onRead = func() {
		reads++

		// Simulate compaction: all sources are merged
		// into a single fraction of the same epoch.
		fm.fractions = fracmanager.List{testLocalFraction(1, now, tokens...)}

		// Every source stays acquired while the epoch is being built,
		// although none of them belongs to the epoch anymore.
		assert.Equal(t, len(sources), fm.refs)
	}

	b := testBuilder(t, fm, testConfig(dir))
	b.tick(now)

	// The sources were read during the build.
	assert.Positive(t, reads)
	// All references are released once the build is over.
	assert.Zero(t, fm.refs)
	// Epoch 1 is built from the sources acquired before the merge.
	assert.Equal(t, []uint64{1}, builtEpochs(t, dir))

	index, err := Open(b.epochPath(1))
	require.NoError(t, err)
	defer index.Close()

	_, reader, err := index.Filter(testField.Name)
	require.NoError(t, err)

	for _, token := range tokens {
		ok, err := reader.MayContain(blockedbloom.HashKey([]byte(token)))
		require.NoError(t, err)
		// The filter covers every token of the sources.
		assert.True(t, ok, token)
	}
}

func TestBuilderEmptyEpoch(t *testing.T) {
	now := time.Now()
	dir := t.TempDir()

	fm := &testSource{
		bound: 2,
		fractions: fracmanager.List{
			testLocalFraction(1, now, "a"),
		},
	}

	b := testBuilder(t, fm, testConfig(dir))

	b.tick(now)
	// Epoch 1 is closed and has a local fraction, so it is built.
	assert.Equal(t, []uint64{1}, builtEpochs(t, dir))

	// Simulate removal of every fraction of epoch 1.
	fm.fractions = nil

	b.tick(now)
	// Epoch 1 has no fractions left, so its skip index is removed.
	assert.Empty(t, builtEpochs(t, dir))
}

func TestBuilderRetention(t *testing.T) {
	const day = 24 * time.Hour

	now := time.Now()
	dir := t.TempDir()

	fm := &testSource{
		bound: 3,
		fractions: fracmanager.List{
			testLocalFraction(1, now.Add(-8*day), "a"),
			testLocalFraction(2, now.Add(-6*day), "b"),
		},
	}

	cfg := testConfig(dir)
	cfg.Retention = 7 * day
	b := testBuilder(t, fm, cfg)

	b.tick(now)
	// Epoch 1 is older than retention, so only epoch 2 is built.
	assert.Equal(t, []uint64{2}, builtEpochs(t, dir))

	b.tick(now.Add(2 * day))
	// Epoch 2 became older than retention, so its skip index is removed.
	assert.Empty(t, builtEpochs(t, dir))
}

func TestBuilderTotalSize(t *testing.T) {
	now := time.Now()

	// Every epoch below holds a single token, so its skip index has
	// the minimal size. The budget fits two skip indexes but not three.
	size := testFilterSize(t)
	budget := uint64(2*size + size/2)

	evicted := func(t *testing.T) (*testSource, Config, *Builder) {
		dir := t.TempDir()

		fm := &testSource{
			bound: 3,
			fractions: fracmanager.List{
				testLocalFraction(1, now, "a"),
				testLocalFraction(2, now, "b"),
			},
		}

		cfg := testConfig(dir)
		cfg.TotalSize = budget
		b := testBuilder(t, fm, cfg)

		b.tick(now)
		// Both closed epochs fit into the budget.
		require.Equal(t, []uint64{1, 2}, builtEpochs(t, dir))

		// Close epoch 3.
		fm.bound = 4
		fm.fractions = append(fm.fractions, testLocalFraction(3, now, "c"))

		b.tick(now)
		// Epoch 3 is newer than every skip index, so it is built
		// and the skip index of the oldest epoch 1 is evicted.
		require.Equal(t, []uint64{2, 3}, builtEpochs(t, dir))

		return fm, cfg, b
	}

	t.Run("newest_first", func(t *testing.T) {
		dir := t.TempDir()

		fm := &testSource{
			bound: 4,
			fractions: fracmanager.List{
				testLocalFraction(1, now, "a"),
				testLocalFraction(2, now, "b"),
				testLocalFraction(3, now, "c"),
			},
		}

		cfg := testConfig(dir)
		cfg.TotalSize = budget
		b := testBuilder(t, fm, cfg)

		b.tick(now)
		// Epochs are built from the newest one, so the budget
		// is spent on epochs 3 and 2 and epoch 1 is not built.
		assert.Equal(t, []uint64{2, 3}, builtEpochs(t, dir))
	})

	t.Run("no_rebuild", func(t *testing.T) {
		_, cfg, b := evicted(t)

		b.tick(now)
		// Evicted epoch 1 is not built again by the same builder.
		assert.Equal(t, []uint64{2, 3}, builtEpochs(t, cfg.DataDir))
	})

	t.Run("no_rebuild_after_restart", func(t *testing.T) {
		fm, cfg, _ := evicted(t)

		b := testBuilder(t, fm, cfg)

		b.tick(now)
		// The new builder does not know that epoch 1 was evicted, but epoch 1
		// is older than every loaded skip index and does not fit into the budget.
		assert.Equal(t, []uint64{2, 3}, builtEpochs(t, cfg.DataDir))
	})
}

func TestBuilderLoad(t *testing.T) {
	t.Run("temporary_file", func(t *testing.T) {
		dir := t.TempDir()

		path := filepath.Join(dir, "1"+consts.SkipIndexTmpFileSuffix)
		require.NoError(t, os.WriteFile(path, []byte("partial"), 0o600))

		testBuilder(t, &testSource{}, testConfig(dir))
		// A temporary file left by an interrupted build is removed on load.
		assert.NoFileExists(t, path)
	})

	t.Run("invalid_file", func(t *testing.T) {
		dir := t.TempDir()

		path := filepath.Join(dir, "1"+consts.SkipIndexFileSuffix)
		require.NoError(t, os.WriteFile(path, []byte("garbage"), 0o600))

		_, err := newBuilder(t.Context(), &testSource{}, testConfig(dir))
		// A skip index that cannot be opened fails the builder start.
		assert.ErrorIs(t, err, errInvalidFile)
	})
}

func TestLastEpoch(t *testing.T) {
	t.Run("missing_dir", func(t *testing.T) {
		last, err := LastEpoch(filepath.Join(t.TempDir(), "missing"))
		require.NoError(t, err)
		// Nothing has been built yet, so there is no lower bound for epochs.
		assert.Zero(t, last)
	})

	t.Run("max_epoch", func(t *testing.T) {
		dir := t.TempDir()

		for _, name := range []string{
			"3" + consts.SkipIndexFileSuffix,
			"10" + consts.SkipIndexFileSuffix,
			"12" + consts.SkipIndexTmpFileSuffix,
			"unrelated",
		} {
			require.NoError(t, os.WriteFile(filepath.Join(dir, name), nil, 0o600))
		}

		last, err := LastEpoch(dir)
		require.NoError(t, err)
		// Only published skip indexes count: temporary
		// and unrelated files are ignored.
		assert.Equal(t, uint64(10), last)
	})
}

func testConfig(dir string) Config {
	return Config{
		Enabled:      true,
		DataDir:      dir,
		TickInterval: time.Hour,
		Fields:       []Field{testField},
	}
}

func testBuilder(t *testing.T, fm fractionSource, cfg Config) *Builder {
	t.Helper()

	b, err := newBuilder(t.Context(), fm, cfg)
	require.NoError(t, err)
	t.Cleanup(b.Stop)

	return b
}

func testFilterSize(t *testing.T) int64 {
	t.Helper()

	b := Builder{cfg: testConfig(t.TempDir())}
	size, err := b.build(1, []tokenSource{testLocalFraction(1, time.Now(), "a")})
	require.NoError(t, err)

	return size
}

func builtEpochs(t *testing.T, dir string) []uint64 {
	t.Helper()

	paths, err := filepath.Glob(filepath.Join(dir, "*"+consts.SkipIndexFileSuffix))
	require.NoError(t, err)

	var epochs []uint64
	for _, path := range paths {
		if epoch, ok := parseEpoch(filepath.Base(path)); ok {
			epochs = append(epochs, epoch)
		}
	}

	slices.Sort(epochs)
	return epochs
}

type testSource struct {
	bound     uint64
	fractions fracmanager.List
	refs      int
}

func (s *testSource) OldestOpenEpoch() uint64 {
	return s.bound
}

func (s *testSource) Epochs() map[uint64]uint64 {
	epochs := make(map[uint64]uint64)
	for _, f := range s.fractions {
		info := f.Info()
		epochs[info.Epoch] = max(epochs[info.Epoch], info.CreationTime)
	}
	return epochs
}

func (s *testSource) AcquireEpoch(epoch uint64) ([]tokenSource, func(), bool) {
	var sources []tokenSource
	for _, f := range s.fractions {
		if f.Info().Epoch != epoch {
			continue
		}

		local, ok := f.(*testLocal)
		if !ok {
			return nil, func() {}, false
		}
		sources = append(sources, local)
	}

	s.refs += len(sources)
	return sources, func() { s.refs -= len(sources) }, true
}

type testFraction struct {
	frac.Fraction
	info frac.Info
}

func testRemoteFraction(epoch uint64, created time.Time) *testFraction {
	return &testFraction{info: frac.Info{
		Epoch:        epoch,
		CreationTime: uint64(created.UnixMilli()),
	}}
}

func (f *testFraction) Info() *frac.Info {
	return &f.info
}

type testLocal struct {
	testFraction

	tokens []string
	onRead func()
}

func testLocalFraction(epoch uint64, created time.Time, tokens ...string) *testLocal {
	return &testLocal{
		testFraction: *testRemoteFraction(epoch, created),
		tokens:       tokens,
	}
}

func (f *testLocal) FieldTokens(string) iter.Seq[[]byte] {
	return func(yield func([]byte) bool) {
		if f.onRead != nil {
			f.onRead()
		}

		for _, value := range f.tokens {
			if !yield([]byte(value)) {
				return
			}
		}
	}
}
