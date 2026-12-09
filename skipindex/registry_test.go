package skipindex

import (
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/fracmanager"
)

func TestRegistry(t *testing.T) {
	t.Run("remove_while_acquired", func(t *testing.T) {
		r := newRegistry()
		r.publish(testEpochFile(t, 1, testFields{"service": {"api"}}))

		file, release, ok := r.acquire(1)
		require.True(t, ok)

		r.remove(1)
		_, _, ok = r.acquire(1)
		// A removed epoch cannot be acquired anymore.
		assert.False(t, ok)

		v, err := newQueryPlan(testQuery(t, `service:store`)).check(file)
		require.NoError(t, err)
		// The file acquired before the removal is still readable.
		assert.True(t, v.skip)

		release()
		_, err = file.file.Stat()
		// The last reference closes the file.
		assert.ErrorIs(t, err, os.ErrClosed)
	})

	t.Run("concurrent", func(t *testing.T) {
		const (
			readers = 8
			rounds  = 200
		)

		dir := t.TempDir()
		r := newRegistry()
		plan := newQueryPlan(testQuery(t, `service:store`))

		var wg sync.WaitGroup
		done := make(chan struct{})

		for range readers {
			wg.Go(func() {
				for {
					select {
					case <-done:
						return
					default:
					}

					file, release, ok := r.acquire(1)
					if !ok {
						continue
					}

					_, err := plan.check(file)
					release()
					// An acquired file is never closed while it is being read.
					assert.NoError(t, err)
				}
			})
		}

		files := make([]*EpochFile, 0, rounds)
		for range rounds {
			file := testEpochFileIn(t, dir, 1, testFields{"service": {"api"}})
			files = append(files, file)

			r.publish(file)
			r.remove(1)
		}

		close(done)
		wg.Wait()

		for _, file := range files {
			_, err := file.file.Stat()
			// Every file is closed once its last reader releases it.
			assert.ErrorIs(t, err, os.ErrClosed)
		}
	})
}

func TestSkipper(t *testing.T) {
	r := newRegistry()
	r.publish(testEpochFile(t, 1, testFields{"service": {"api"}}))
	t.Cleanup(r.removeAll)

	// There is no literal text to look up, so there is no plan.
	assert.Nil(t, r.Plan(testQuery(t, `*`)))

	plan := r.Plan(testQuery(t, `service:store`))
	require.NotNil(t, plan)

	// The skip index of epoch 1 rejects the query.
	assert.True(t, plan.Check(1))
	// Epoch 2 has no skip index, so it is never skipped.
	assert.False(t, plan.Check(2))

	r.remove(1)
	// The verdict is cached for the whole query.
	assert.True(t, plan.Check(1))
	// A new query does not see the removed skip index.
	assert.False(t, r.Plan(testQuery(t, `service:store`)).Check(1))
}

func TestBuilderSkipper(t *testing.T) {
	now := time.Now()
	dir := t.TempDir()

	fm := &testSource{
		bound:     2,
		fractions: fracmanager.List{testLocalFraction(1, now, "a")},
	}

	check := func(b *Builder) bool {
		return b.Skipper().Plan(testQuery(t, `trace_id:b`)).Check(1)
	}

	b := testBuilder(t, fm, testConfig(dir))
	// Epoch 1 is not built yet, so it is not skipped.
	assert.False(t, check(b))

	b.tick(now)
	// A built skip index is used right away.
	assert.True(t, check(b))

	restarted := testBuilder(t, fm, testConfig(dir))
	// A skip index loaded at start is used as well.
	assert.True(t, check(restarted))

	fm.fractions = nil
	restarted.tick(now)
	// A removed skip index is not used anymore.
	assert.False(t, check(restarted))
}

func testEpochFile(t *testing.T, epoch uint64, tokens testFields) *EpochFile {
	t.Helper()
	return testEpochFileIn(t, t.TempDir(), epoch, tokens)
}

func testEpochFileIn(t *testing.T, dir string, epoch uint64, tokens testFields) *EpochFile {
	t.Helper()

	b := Builder{cfg: Config{DataDir: dir, Fields: testQueryFields}}
	_, err := b.build(epoch, []tokenSource{tokens})
	require.NoError(t, err)

	index, err := Open(b.epochPath(epoch))
	require.NoError(t, err)

	return index
}
