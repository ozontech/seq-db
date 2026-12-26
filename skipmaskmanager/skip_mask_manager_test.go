package skipmaskmanager

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/alecthomas/units"
	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/processor"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/fracmanager"
	"github.com/ozontech/seq-db/indexer"
	"github.com/ozontech/seq-db/parser"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage/s3"
)

func TestNew(t *testing.T) {
	hidden := testMaskParams("service:hidden")
	visible := testMaskParams("service:visible")

	smm, err := New(context.Background(), Config{}, []SkipMaskParams{hidden, visible}, testMappingProvider{})
	require.NoError(t, err)
	defer smm.Stop()
	require.Len(t, smm.skipMasks, 2)

	smm, err = New(context.Background(), Config{}, nil, testMappingProvider{})
	require.NoError(t, err)
	defer smm.Stop()
	require.Empty(t, smm.skipMasks)

	smm, err = New(context.Background(), Config{}, []SkipMaskParams{hidden, hidden}, testMappingProvider{})
	require.ErrorContains(t, err, "duplicates")
	require.Nil(t, smm)

	smm, err = New(context.Background(), Config{}, []SkipMaskParams{hidden, {Query: "service:hidden"}}, testMappingProvider{})
	require.ErrorContains(t, err, "skip mask 1")
	require.Nil(t, smm)
}

func TestStart(t *testing.T) {
	params := testMaskParams("service:hidden")

	smm, err := New(context.Background(), Config{}, []SkipMaskParams{params}, testMappingProvider{})
	require.NoError(t, err)
	defer smm.Stop()

	c := &testCommitter{heads: map[string]*testFraction{"seq-db-a": testQueueFraction("seq-db-a")}}
	require.NoError(t, smm.Start(c, nil))
	require.NotNil(t, smm.skipMasks[testSkipMaskID(params)].ast.Root)
	require.True(t, smm.IsDone())
	require.Empty(t, c.commits())

	smm.enqueue([]maskTask{{dataID: "seq-db-a", maskID: testSkipMaskID(params)}})

	require.Eventually(t, func() bool { return len(c.commits()) == 1 }, 5*time.Second, 10*time.Millisecond)
}

func TestStartInvalidQuery(t *testing.T) {
	tests := []struct {
		name  string
		query string
	}{
		{name: "unparsable query", query: "service:hidden and"},
		{name: "stream only pipe", query: "* | limit 1"},
		{name: "field is not indexed", query: "unknown:hidden"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			smm, err := New(context.Background(), Config{}, []SkipMaskParams{testMaskParams(tt.query)}, testMappingProvider{})
			require.NoError(t, err)
			defer smm.Stop()

			require.ErrorContains(t, smm.Start(&testCommitter{}, nil), tt.query)
			require.True(t, smm.IsDone())
		})
	}
}

func TestDefaultBackoff(t *testing.T) {
	require.Equal(t, []time.Duration{
		time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second,
		16 * time.Second, 32 * time.Second, time.Minute, time.Minute, time.Minute,
	}, []time.Duration{
		defaultBackoff(1), defaultBackoff(2), defaultBackoff(3), defaultBackoff(4),
		defaultBackoff(5), defaultBackoff(6), defaultBackoff(7), defaultBackoff(8), defaultBackoff(20),
	})
}

const (
	testRuleFrom = seq.MID(100)
	testRuleTo   = seq.MID(200)
)

func testRule(query string) SkipMaskParams {
	return SkipMaskParams{Query: query, From: testRuleFrom, To: testRuleTo}
}

func testInfo(name string, version uint64, from, to seq.MID) *frac.Info {
	return &frac.Info{
		Path:      name,
		DataID:    name,
		Version:   version,
		From:      from,
		To:        to,
		DocsTotal: 1,
	}
}

func testIntersectingInfo(name string) *frac.Info {
	return testInfo(name, 0, 150, 250)
}

func TestLoadPendingTasks(t *testing.T) {
	rule := testRule("service:hidden")
	ruleID := testSkipMaskID(rule)

	tests := []struct {
		name  string
		infos []*frac.Info
		want  []maskTask
	}{
		{
			name: "complete record",
			infos: []*frac.Info{{
				Path:      "seq-db-a",
				DataID:    "seq-db-a",
				From:      150,
				To:        250,
				DocsTotal: 1,
				SkipMasks: map[string]frac.SkipMaskState{ruleID: frac.SkipMaskComplete},
			}},
		},
		{
			name: "partial record",
			infos: []*frac.Info{{
				Path:      "seq-db-a",
				DataID:    "seq-db-a",
				From:      150,
				To:        250,
				DocsTotal: 1,
				SkipMasks: map[string]frac.SkipMaskState{ruleID: frac.SkipMaskPartial},
			}},
			want: []maskTask{{dataID: "seq-db-a", maskID: ruleID}},
		},
		{
			name: "record of a rule removed from config",
			infos: []*frac.Info{{
				Path:      "seq-db-a",
				DataID:    "seq-db-a",
				From:      150,
				To:        250,
				DocsTotal: 1,
				SkipMasks: map[string]frac.SkipMaskState{"removed-rule": frac.SkipMaskComplete},
			}},
			want: []maskTask{{dataID: "seq-db-a", maskID: ruleID}},
		},
		{
			name: "older version is complete and newer is pending",
			infos: []*frac.Info{
				{
					Path:      "seq-db-a-v1",
					DataID:    "seq-db-a",
					Version:   1,
					From:      150,
					To:        250,
					DocsTotal: 1,
					SkipMasks: map[string]frac.SkipMaskState{ruleID: frac.SkipMaskComplete},
				},
				{
					Path:      "seq-db-a-v2",
					DataID:    "seq-db-a",
					Version:   2,
					From:      150,
					To:        250,
					DocsTotal: 1,
				},
			},
			want: []maskTask{{dataID: "seq-db-a", maskID: ruleID}},
		},
		{
			name: "head before rule range",
			infos: []*frac.Info{
				testInfo("seq-db-a", 0, 0, 50),
			},
		},
		{
			name: "head after rule range",
			infos: []*frac.Info{
				testInfo("seq-db-a", 0, 300, 400),
			},
		},
		{
			name: "head inside rule range",
			infos: []*frac.Info{
				testInfo("seq-db-a", 0, 120, 180),
			},
			want: []maskTask{{dataID: "seq-db-a", maskID: ruleID}},
		},
		{
			name:  "no heads",
			infos: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			smm, err := New(context.Background(), Config{}, []SkipMaskParams{rule}, testMappingProvider{})
			require.NoError(t, err)
			defer smm.Stop()

			require.Equal(t, tt.want, smm.loadPendingTasks(tt.infos))
		})
	}
}

func TestLoadPendingTasksNoRules(t *testing.T) {
	smm, err := New(context.Background(), Config{}, nil, testMappingProvider{})
	require.NoError(t, err)
	defer smm.Stop()

	require.Empty(t, smm.loadPendingTasks([]*frac.Info{testIntersectingInfo("seq-db-a")}))
}

func TestLoadPendingTasksPerRule(t *testing.T) {
	hidden := testRule("service:hidden")
	visible := testRule("service:visible")

	hiddenID := testSkipMaskID(hidden)
	visibleID := testSkipMaskID(visible)

	smm, err := New(context.Background(), Config{}, []SkipMaskParams{visible, hidden}, testMappingProvider{})
	require.NoError(t, err)
	defer smm.Stop()

	oldHead := testInfo("seq-db-b-v1", 1, 150, 250)
	oldHead.DataID = "seq-db-b"
	newHead := testInfo("seq-db-b-v2", 2, 150, 250)
	newHead.DataID = "seq-db-b"

	infos := []*frac.Info{
		oldHead,
		newHead,
		testInfo("seq-db-a", 0, 150, 250),
	}

	want := []maskTask{
		{dataID: "seq-db-a", maskID: hiddenID},
		{dataID: "seq-db-b", maskID: hiddenID},
		{dataID: "seq-db-a", maskID: visibleID},
		{dataID: "seq-db-b", maskID: visibleID},
	}

	require.ElementsMatch(t, want, smm.loadPendingTasks(infos))
}

var (
	errTestSearch   = errors.New("test search error")
	errTestFindLIDs = errors.New("test find lids error")
)

type testFraction struct {
	frac.Fraction

	info  *frac.Info
	ids   []seq.ID
	block bool

	searchErr error
	findErr   error

	searchParams processor.SearchParams
	findIDs      []seq.ID
}

func (f *testFraction) Info() *frac.Info {
	return f.info
}

func (f *testFraction) Search(ctx context.Context, params processor.SearchParams) (*seq.QPR, error) {
	f.searchParams = params
	if f.searchErr != nil {
		return nil, f.searchErr
	}
	if f.block {
		<-ctx.Done()
		return nil, ctx.Err()
	}

	qpr := &seq.QPR{}
	for _, id := range f.ids {
		qpr.IDs = append(qpr.IDs, seq.IDSource{ID: id})
	}
	return qpr, nil
}

func (f *testFraction) FindLIDs(ctx context.Context, ids []seq.ID) ([]seq.LID, error) {
	f.findIDs = ids
	if f.findErr != nil {
		return nil, f.findErr
	}

	lids := make([]seq.LID, 0, len(ids))
	for _, id := range ids {
		lids = append(lids, seq.LID(id.RID))
	}
	return lids, nil
}

func testParsedRule(t *testing.T, query string) *SkipMask {
	t.Helper()

	rule, err := newSkipMask(testRule(query))
	require.NoError(t, err)
	require.NoError(t, rule.parseAST(testMappingProvider{}.GetMapping()))
	return rule
}

func TestProcessFrac(t *testing.T) {
	rule := testParsedRule(t, "service:hidden")

	ids := []seq.ID{{MID: 150, RID: 1}, {MID: 160, RID: 2}}
	f := &testFraction{ids: ids}

	lids, err := processFrac(context.Background(), f, rule)
	require.NoError(t, err)
	require.Equal(t, []seq.LID{1, 2}, lids)

	require.Equal(t, processor.SearchParams{
		AST:             rule.ast.Root,
		From:            testRuleFrom,
		To:              testRuleTo,
		Limit:           math.MaxInt64,
		IgnoreSkipMasks: true,
	}, f.searchParams)
	require.Equal(t, ids, f.findIDs)
}

func TestProcessFracEmpty(t *testing.T) {
	f := &testFraction{}

	lids, err := processFrac(context.Background(), f, testParsedRule(t, "service:hidden"))
	require.NoError(t, err)
	require.Empty(t, lids)
	require.Nil(t, f.findIDs)
	require.True(t, f.searchParams.IgnoreSkipMasks)
}

func TestProcessFracErrors(t *testing.T) {
	rule := testParsedRule(t, "service:hidden")

	f := &testFraction{ids: []seq.ID{{MID: 150, RID: 1}}, searchErr: errTestSearch}

	_, err := processFrac(context.Background(), f, rule)
	require.ErrorIs(t, err, errTestSearch)
	require.Nil(t, f.findIDs)

	f = &testFraction{ids: []seq.ID{{MID: 150, RID: 1}}, findErr: errTestFindLIDs}

	_, err = processFrac(context.Background(), f, rule)
	require.ErrorIs(t, err, errTestFindLIDs)
	require.Equal(t, []seq.ID{{MID: 150, RID: 1}}, f.findIDs)
}

type testCommitter struct {
	heads map[string]*testFraction

	commitErr   error
	failedCalls int
	commitDelay time.Duration

	offloadingCalls int
	acquireCalls    int

	mu        sync.Mutex
	calls     int
	results   map[string][]seq.LID
	active    map[string]int
	maxActive map[string]int
}

func (c *testCommitter) AcquireFractionByDataID(dataID string) (frac.Fraction, func(), error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	f, ok := c.heads[dataID]
	if !ok {
		return nil, nil, fmt.Errorf("%w %q", fracmanager.ErrNoFractionForDataID, dataID)
	}

	c.acquireCalls++
	if c.acquireCalls <= c.offloadingCalls {
		return nil, nil, fmt.Errorf("%w %q", fracmanager.ErrFractionIsOffloading, dataID)
	}

	return f, func() {}, nil
}

func (c *testCommitter) finishOffloading() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.offloadingCalls = 0
}

func (c *testCommitter) CommitSkipMask(dataID, maskID string, candidate []seq.LID) error {
	c.mu.Lock()
	c.calls++
	failing := c.calls <= c.failedCalls
	if c.results == nil {
		c.results = make(map[string][]seq.LID)
		c.active = make(map[string]int)
		c.maxActive = make(map[string]int)
	}
	c.active[dataID]++
	c.maxActive[dataID] = max(c.maxActive[dataID], c.active[dataID])
	c.mu.Unlock()

	time.Sleep(c.commitDelay)

	c.mu.Lock()
	defer c.mu.Unlock()

	c.active[dataID]--
	if failing {
		return c.commitErr
	}

	head := c.heads[dataID]
	next := &testFraction{
		info: &frac.Info{
			Path:      fmt.Sprintf("%s-v%d", dataID, head.info.Version+1),
			DataID:    dataID,
			Version:   head.info.Version + 1,
			From:      head.info.From,
			To:        head.info.To,
			DocsTotal: head.info.DocsTotal,
			SkipMasks: maps.Clone(head.info.SkipMasks),
		},
		ids: head.ids,
	}
	if next.info.SkipMasks == nil {
		next.info.SkipMasks = make(map[string]frac.SkipMaskState)
	}
	next.info.SkipMasks[maskID] = frac.SkipMaskComplete
	c.heads[dataID] = next

	c.results[dataID+"/"+maskID] = candidate
	return nil
}

func (c *testCommitter) commits() map[string][]seq.LID {
	c.mu.Lock()
	defer c.mu.Unlock()

	return maps.Clone(c.results)
}

func (c *testCommitter) commitCalls() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.calls
}

func (c *testCommitter) maxConcurrent(dataID string) int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.maxActive[dataID]
}

func testTask(query, dataID string) maskTask {
	return maskTask{dataID: dataID, maskID: testSkipMaskID(testRule(query))}
}

func testCommitKey(query, dataID string) string {
	return dataID + "/" + testSkipMaskID(testRule(query))
}

func testQueueFraction(name string, ids ...seq.ID) *testFraction {
	return &testFraction{
		info: testInfo(name, 0, 150, 250),
		ids:  ids,
	}
}

func newQueueManager(t *testing.T, c *testCommitter, workers int, queries ...string) *SkipMaskManager {
	t.Helper()

	params := make([]SkipMaskParams, 0, len(queries))
	for _, query := range queries {
		params = append(params, testRule(query))
	}

	smm, err := New(context.Background(), Config{Workers: workers}, params, testMappingProvider{})
	require.NoError(t, err)
	smm.backoff = func(int) time.Duration { return 0 }

	require.NoError(t, smm.Start(c, nil))
	t.Cleanup(smm.Stop)

	return smm
}

func TestQueueCommitsTasks(t *testing.T) {
	ids := []seq.ID{{MID: 150, RID: 1}, {MID: 160, RID: 2}}

	c := &testCommitter{heads: map[string]*testFraction{
		"seq-db-a": testQueueFraction("seq-db-a", ids...),
		"seq-db-b": testQueueFraction("seq-db-b", ids[1]),
	}}

	smm := newQueueManager(t, c, 4, "service:hidden", "service:visible")

	smm.enqueue([]maskTask{
		testTask("service:hidden", "seq-db-b"),
		testTask("service:hidden", "seq-db-a"),
		testTask("service:visible", "seq-db-a"),
		testTask("service:hidden", "seq-db-a"),
	})

	require.Eventually(t, smm.IsDone, 5*time.Second, 10*time.Millisecond)

	require.Equal(t, 3, c.commitCalls(), "duplicated task is committed once")

	require.Equal(t, map[string][]seq.LID{
		testCommitKey("service:visible", "seq-db-a"): {1, 2},
		testCommitKey("service:hidden", "seq-db-a"):  {1, 2},
		testCommitKey("service:hidden", "seq-db-b"):  {2},
	}, c.commits())
}

func TestQueueDropsVanishedHead(t *testing.T) {
	c := &testCommitter{heads: map[string]*testFraction{}}

	smm := newQueueManager(t, c, 2, "service:hidden")
	smm.enqueue([]maskTask{testTask("service:hidden", "seq-db-gone")})

	require.Eventually(t, smm.IsDone, 5*time.Second, 10*time.Millisecond)
	require.Empty(t, c.commits())
}

func TestQueueWaitsForOffloadingHead(t *testing.T) {
	c := &testCommitter{
		heads:           map[string]*testFraction{"seq-db-a": testQueueFraction("seq-db-a", seq.ID{MID: 150, RID: 1})},
		offloadingCalls: math.MaxInt,
	}

	smm := newQueueManager(t, c, 1, "service:hidden")
	smm.enqueue([]maskTask{testTask("service:hidden", "seq-db-a")})

	require.Never(t, smm.IsDone, 50*time.Millisecond, 5*time.Millisecond, "task must wait for the offloading instead of being dropped")
	require.Empty(t, c.commits())
	require.Zero(t, c.commitCalls())

	c.finishOffloading()

	require.Eventually(t, smm.IsDone, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, 1, c.commitCalls(), "candidate must be calculated once, after the offloading")
	require.Equal(t, map[string][]seq.LID{
		testCommitKey("service:hidden", "seq-db-a"): {1},
	}, c.commits())
}

func TestQueueRetriesOnClaimConflict(t *testing.T) {
	c := &testCommitter{
		heads:       map[string]*testFraction{"seq-db-a": testQueueFraction("seq-db-a", seq.ID{MID: 150, RID: 1})},
		commitErr:   fracmanager.ErrReplacementClaimFailed,
		failedCalls: 2,
	}

	smm := newQueueManager(t, c, 1, "service:hidden")
	smm.enqueue([]maskTask{testTask("service:hidden", "seq-db-a")})

	require.Eventually(t, func() bool { return c.commitCalls() == 3 }, 5*time.Second, 10*time.Millisecond)
	require.Eventually(t, smm.IsDone, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, map[string][]seq.LID{
		testCommitKey("service:hidden", "seq-db-a"): {1},
	}, c.commits())
}

func TestQueueDropsUnsupportedFraction(t *testing.T) {
	for _, commitErr := range []error{
		fracmanager.ErrLegacyRemoteFraction,
		fracmanager.ErrRemoteStorageNotConfigured,
	} {
		t.Run(commitErr.Error(), func(t *testing.T) {
			c := &testCommitter{
				heads:       map[string]*testFraction{"seq-db-a": testQueueFraction("seq-db-a", seq.ID{MID: 150, RID: 1})},
				commitErr:   commitErr,
				failedCalls: 1000,
			}

			smm := newQueueManager(t, c, 2, "service:hidden")
			smm.enqueue([]maskTask{testTask("service:hidden", "seq-db-a")})

			require.Eventually(t, smm.IsDone, 5*time.Second, 10*time.Millisecond)
			require.Never(t, func() bool { return c.commitCalls() > 1 }, 100*time.Millisecond, 10*time.Millisecond)
			require.Empty(t, c.commits())
		})
	}
}

func TestQueueRetriesOtherErrors(t *testing.T) {
	c := &testCommitter{
		heads:       map[string]*testFraction{"seq-db-a": testQueueFraction("seq-db-a", seq.ID{MID: 150, RID: 1})},
		commitErr:   errors.New("disk is broken"),
		failedCalls: 1 << 30,
	}

	smm := newQueueManager(t, c, 2, "service:hidden")

	var mu sync.Mutex
	attempts := make([]int, 0)
	smm.backoff = func(attempt int) time.Duration {
		mu.Lock()
		defer mu.Unlock()
		attempts = append(attempts, attempt)
		return 0
	}

	smm.enqueue([]maskTask{testTask("service:hidden", "seq-db-a")})

	require.Never(t, smm.IsDone, 200*time.Millisecond, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(attempts) >= 4
	}, 5*time.Second, 10*time.Millisecond)
	smm.Stop()

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []int{1, 2, 3, 4}, attempts[:4])
}

func TestQueueSameDataIDSerialized(t *testing.T) {
	ids := []seq.ID{{MID: 160, RID: 1}}

	c := &testCommitter{
		heads: map[string]*testFraction{
			"seq-db-a": testQueueFraction("seq-db-a", ids...),
			"seq-db-b": testQueueFraction("seq-db-b", ids...),
		},
		commitDelay: 5 * time.Millisecond,
	}

	smm := newQueueManager(t, c, 4, "service:hidden", "service:visible", "service:other")
	smm.enqueue([]maskTask{
		testTask("service:hidden", "seq-db-a"),
		testTask("service:hidden", "seq-db-b"),
		testTask("service:visible", "seq-db-a"),
		testTask("service:visible", "seq-db-b"),
		testTask("service:other", "seq-db-a"),
		testTask("service:other", "seq-db-b"),
	})

	require.Eventually(t, func() bool { return len(c.commits()) == 6 }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, 1, c.maxConcurrent("seq-db-a"))
	require.Equal(t, 1, c.maxConcurrent("seq-db-b"))
}

func TestQueueStopDuringTask(t *testing.T) {
	f := testQueueFraction("seq-db-a", seq.ID{MID: 150, RID: 1})
	f.block = true

	smm := newQueueManager(t, &testCommitter{heads: map[string]*testFraction{"seq-db-a": f}}, 1, "service:hidden")
	smm.enqueue([]maskTask{testTask("service:hidden", "seq-db-a")})

	stopped := make(chan struct{})
	go func() {
		smm.Stop()
		close(stopped)
	}()

	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("skip mask manager did not stop")
	}

	require.False(t, smm.IsDone())
}

func TestQueueSkipsCompleteHeadOfOtherRule(t *testing.T) {
	f := testQueueFraction("seq-db-a", seq.ID{MID: 150, RID: 1})
	f.info.SkipMasks = map[string]frac.SkipMaskState{testSkipMaskID(testRule("service:hidden")): frac.SkipMaskComplete}

	c := &testCommitter{heads: map[string]*testFraction{"seq-db-a": f}}

	smm := newQueueManager(t, c, 1, "service:hidden", "service:visible")
	smm.enqueue([]maskTask{
		testTask("service:hidden", "seq-db-a"),
		testTask("service:visible", "seq-db-a"),
	})

	require.Eventually(t, smm.IsDone, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, map[string][]seq.LID{
		testCommitKey("service:visible", "seq-db-a"): {1},
	}, c.commits(), "complete mask of another rule is not committed again")
	require.Equal(t, uint64(1), c.heads["seq-db-a"].info.Version)
}

func TestEnqueuePendingMasks(t *testing.T) {
	hiddenID := testSkipMaskID(testRule("service:hidden"))

	complete := testQueueFraction("seq-db-complete", seq.ID{MID: 150, RID: 1})
	complete.info.SkipMasks = map[string]frac.SkipMaskState{hiddenID: frac.SkipMaskComplete}

	partial := testQueueFraction("seq-db-partial", seq.ID{MID: 150, RID: 1})
	partial.info.SkipMasks = map[string]frac.SkipMaskState{hiddenID: frac.SkipMaskPartial}

	c := &testCommitter{heads: map[string]*testFraction{
		"seq-db-complete": complete,
		"seq-db-partial":  partial,
	}}

	smm := newQueueManager(t, c, 1, "service:hidden")
	require.True(t, smm.IsDone(), "manager has nothing to do after start")
	require.Zero(t, runningWorkers(smm))

	smm.EnqueuePendingMasks(complete.info)
	smm.EnqueuePendingMasks(testInfo("seq-db-outside", 0, 300, 400))

	require.Never(t, func() bool { return c.commitCalls() > 0 }, 100*time.Millisecond, 10*time.Millisecond)
	require.True(t, smm.IsDone())
	require.Zero(t, runningWorkers(smm))

	smm.EnqueuePendingMasks(partial.info)

	require.Eventually(t, smm.IsDone, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, map[string][]seq.LID{
		testCommitKey("service:hidden", "seq-db-partial"): {1},
	}, c.commits())
	require.Eventually(t, func() bool { return runningWorkers(smm) == 0 }, 5*time.Second, 10*time.Millisecond)
}

func TestEnqueuePendingMasksAfterStop(t *testing.T) {
	partial := testQueueFraction("seq-db-partial", seq.ID{MID: 150, RID: 1})
	partial.info.SkipMasks = map[string]frac.SkipMaskState{
		testSkipMaskID(testRule("service:hidden")): frac.SkipMaskPartial,
	}

	c := &testCommitter{heads: map[string]*testFraction{"seq-db-partial": partial}}

	smm := newQueueManager(t, c, 1, "service:hidden")
	smm.Stop()

	smm.EnqueuePendingMasks(partial.info)

	require.True(t, smm.IsDone(), "task is not enqueued after stop")
	require.Zero(t, runningWorkers(smm))
	require.Zero(t, c.commitCalls())
}

func runningWorkers(smm *SkipMaskManager) int {
	smm.mu.Lock()
	defer smm.mu.Unlock()

	return smm.running
}

type e2eStore struct {
	t       *testing.T
	dataDir string
	dataID  string
	ids     []seq.ID

	fm   *fracmanager.FracManager
	stop func()
}

func newE2EStore(t *testing.T, services ...string) *e2eStore {
	t.Helper()

	s := &e2eStore{t: t, dataDir: t.TempDir()}
	t.Cleanup(s.close)
	s.restart()
	s.ids = appendServiceDocs(t, s.fm, services...)
	s.fm.WaitIdleForTests()
	s.fm.SealForcedForTests()

	for _, f := range s.fm.SealedFractionsSnapshot() {
		if f.Info().DocsTotal == uint32(len(services)) {
			s.dataID = f.Info().DataID
		}
	}
	require.NotEmpty(t, s.dataID)

	return s
}

func (s *e2eStore) restart(params ...SkipMaskParams) {
	s.t.Helper()

	s.close()

	fm, stopFM, err := fracmanager.New(s.t.Context(), &fracmanager.Config{
		DataDir:   s.dataDir,
		FracSize:  uint64(units.MiB),
		TotalSize: uint64(units.GiB),
		Fraction:  frac.Config{},
	}, nil)
	require.NoError(s.t, err)

	smm, err := New(s.t.Context(), Config{Workers: 4}, params, testMappingProvider{})
	require.NoError(s.t, err)
	smm.backoff = func(int) time.Duration { return 0 }

	require.NoError(s.t, smm.Start(fm, fm.FractionsSnapshot()))
	require.Eventually(s.t, smm.IsDone, 10*time.Second, 10*time.Millisecond)

	s.fm = fm
	s.stop = func() {
		smm.Stop()
		stopFM()
	}
}

func (s *e2eStore) close() {
	if s.stop != nil {
		s.stop()
		s.stop = nil
	}
}

func (s *e2eStore) search(query string, ignoreSkipMasks bool) []seq.ID {
	s.t.Helper()

	ids := searchStore(s.t, s.fm, query, ignoreSkipMasks)
	slices.SortFunc(ids, func(a, b seq.ID) int {
		return cmp.Compare(a.MID, b.MID)
	})
	return ids
}

func newFakeS3(t *testing.T) (*s3.Client, func()) {
	t.Helper()

	backend := s3mem.New()
	server := httptest.NewServer(gofakes3.New(backend).Server())

	bucket := fmt.Sprintf("bucket_%d", time.Now().UnixNano())
	require.NoError(t, backend.CreateBucket(bucket))

	cli, err := s3.NewClient(server.URL, "ACCESS_KEY", "SECRET_KEY", "eu-west-3", bucket)
	require.NoError(t, err)

	return cli, server.Close
}

func searchStore(t *testing.T, fm *fracmanager.FracManager, query string, ignoreSkipMasks bool) []seq.ID {
	t.Helper()

	fracs, release := fm.AcquireFractions()
	defer release()

	ast, err := parser.ParseSeqQL(query, testMappingProvider{}.GetMapping())
	require.NoError(t, err)

	qpr, err := fracmanager.NewSearcher(1, fracmanager.SearcherCfg{}).SearchDocs(t.Context(), fracs, processor.SearchParams{
		AST:             ast.Root,
		From:            0,
		To:              seq.MID(math.MaxUint64),
		Limit:           math.MaxInt32,
		IgnoreSkipMasks: ignoreSkipMasks,
	}, nil)
	require.NoError(t, err)

	return qpr.IDs.IDs()
}

func TestMaskCandidateIsSorted(t *testing.T) {
	fm, stopFM, err := fracmanager.New(t.Context(), &fracmanager.Config{
		DataDir:   t.TempDir(),
		FracSize:  uint64(units.MiB),
		TotalSize: uint64(units.GiB),
		Fraction:  frac.Config{},
	}, nil)
	require.NoError(t, err)
	defer stopFM()

	// Documents are ingested in random ID order.
	dp := indexer.NewTestDocProvider()
	for _, id := range rand.Perm(5000) {
		dp.Append([]byte(`{"service":"hidden","message":"doc"}`), seq.SimpleID(int64(id)), "service:hidden")
	}
	docs, metas := dp.Provide()
	require.NoError(t, fm.Append(t.Context(), docs, metas))

	fm.WaitIdleForTests()
	fm.SealForcedForTests()

	sealedFracs := fm.SealedFractionsSnapshot()
	require.Len(t, sealedFracs, 1)

	rule, err := newSkipMask(testRule("service:hidden"))
	require.NoError(t, err)
	require.NoError(t, rule.parseAST(testMappingProvider{}.GetMapping()))

	candidate, err := processFrac(t.Context(), sealedFracs[0], rule)
	require.NoError(t, err)
	require.NotEmpty(t, candidate)

	// mergeMaskLIDs relies on the candidate being ascending and unique.
	require.True(t, slices.IsSorted(candidate), "mask candidate must be ascending")

	compacted := slices.Compact(slices.Clone(candidate))
	require.Len(t, compacted, len(candidate), "mask candidate must not contain duplicates")
}

func TestManagerMasksRemoteFraction(t *testing.T) {
	s3cli, stopS3 := newFakeS3(t)
	defer stopS3()

	cfg := &fracmanager.Config{
		DataDir:   t.TempDir(),
		FracSize:  uint64(units.MiB),
		TotalSize: uint64(units.GiB),
		Fraction:  frac.Config{},
	}

	// the store starts without masks: the fraction is sealed, then offloaded
	fm, stopFM, err := fracmanager.New(t.Context(), cfg, s3cli)
	require.NoError(t, err)

	appendServiceDocs(t, fm, "hidden", "visible")
	fm.WaitIdleForTests()
	fm.SealForcedForTests()

	sealedFracs := fm.SealedFractionsSnapshot()
	require.Len(t, sealedFracs, 1)
	dataID := sealedFracs[0].Info().DataID
	sealedSize := sealedFracs[0].Info().FullSize()

	all, release := fm.AcquireFractions()
	var localSize uint64
	for _, f := range all {
		localSize += f.Info().FullSize()
	}
	release()

	stopFM()

	cfg.OffloadingEnabled = true
	cfg.TotalSize = localSize - sealedSize/2

	startStore := func() (*fracmanager.FracManager, *SkipMaskManager, func()) {
		fm, stopFM, err := fracmanager.New(t.Context(), cfg, s3cli)
		require.NoError(t, err)

		wg := sync.WaitGroup{}
		fm.Maintain(t.Context(), cfg, &wg)
		wg.Wait()

		smm, err := New(t.Context(), Config{Workers: 4}, []SkipMaskParams{allTimeRule("service:hidden")}, testMappingProvider{})
		require.NoError(t, err)
		smm.backoff = func(int) time.Duration { return 0 }

		return fm, smm, func() {
			smm.Stop()
			stopFM()
		}
	}

	fm, smm, stop := startStore()

	require.FileExists(t, filepath.Join(cfg.DataDir, dataID+consts.RemoteFractionSuffix), "fraction must be offloaded")

	require.NoError(t, smm.Start(fm, fm.FractionsSnapshot()))
	require.Eventually(t, smm.IsDone, 10*time.Second, 10*time.Millisecond)

	require.Empty(t, searchStore(t, fm, "service:hidden", false), "mask must hide documents of the remote fraction")
	require.Len(t, searchStore(t, fm, "service:visible", false), 1)
	require.Len(t, searchStore(t, fm, "service:hidden", true), 1, "IgnoreSkipMasks must see hidden documents")

	stop()

	fm, smm, stop = startStore()
	defer stop()

	require.NoError(t, smm.Start(fm, fm.FractionsSnapshot()))
	require.Eventually(t, smm.IsDone, 10*time.Second, 10*time.Millisecond)

	require.Empty(t, searchStore(t, fm, "service:hidden", false), "mask must be kept after restart")
	require.Len(t, searchStore(t, fm, "service:hidden", true), 1)
}

func (s *e2eStore) fetch(ids []seq.ID) []string {
	s.t.Helper()

	fracs, release := s.fm.AcquireFractions()
	defer release()

	sources := make([]seq.IDSource, 0, len(ids))
	for _, id := range ids {
		sources = append(sources, seq.IDSource{ID: id})
	}

	docs, err := fracmanager.NewFetcher(1).FetchDocs(s.t.Context(), fracs, sources, false)
	require.NoError(s.t, err)

	result := make([]string, 0, len(docs))
	for _, doc := range docs {
		result = append(result, string(doc))
	}
	return result
}

func (s *e2eStore) head() *sealed.Sealed {
	s.t.Helper()

	heads := make([]*sealed.Sealed, 0, 1)
	for _, f := range s.fm.SealedFractionsSnapshot() {
		if f.Info().DataID == s.dataID {
			heads = append(heads, f)
		}
	}
	require.Len(s.t, heads, 1, "data id must have exactly one sealed version")
	return heads[0]
}

func allTimeRule(query string) SkipMaskParams {
	return SkipMaskParams{Query: query, From: 0, To: seq.MID(math.MaxUint64)}
}

func appendServiceDocs(t *testing.T, fm *fracmanager.FracManager, services ...string) []seq.ID {
	t.Helper()

	dp := indexer.NewTestDocProvider()
	ids := make([]seq.ID, 0, len(services))
	for i, service := range services {
		id := seq.ID{MID: seq.MID(1000 + i)}
		doc := fmt.Sprintf(`{"service":%q,"message":"doc%d"}`, service, i)
		dp.Append([]byte(doc), id, "service:"+service)
		ids = append(ids, id)
	}

	docs, metas := dp.Provide()
	require.NoError(t, fm.Append(t.Context(), docs, metas))
	return ids
}

func TestManagerHidesDocuments(t *testing.T) {
	s := newE2EStore(t, "hidden", "visible", "hidden", "other")
	hiddenRule := allTimeRule("service:hidden")

	s.restart(hiddenRule)

	head := s.head()
	require.Equal(t, uint64(1), head.Info().Version)
	require.Equal(t, s.dataID, head.Info().DataID)
	require.Equal(t, map[string]frac.SkipMaskState{
		testSkipMaskID(hiddenRule): frac.SkipMaskComplete,
	}, head.Info().SkipMasks)

	require.Len(t, s.search("service:hidden", true), 2, "raw search must see hidden docs")
	require.Empty(t, s.search("service:hidden", false), "masked search must hide them")
	require.Equal(t, []seq.ID{s.ids[1], s.ids[3]}, s.search("*", false))
	require.Len(t, s.search("*", true), 4)

	docs := s.fetch(s.ids)
	require.Equal(t, []string{"", `{"service":"visible","message":"doc1"}`, "", `{"service":"other","message":"doc3"}`}, docs)
}

func TestManagerUnionsRules(t *testing.T) {
	s := newE2EStore(t, "hidden", "visible", "hidden", "other")
	hiddenRule := allTimeRule("service:hidden")
	visibleRule := allTimeRule("service:visible")

	s.restart(hiddenRule, visibleRule)

	head := s.head()
	require.Equal(t, uint64(2), head.Info().Version)
	require.Equal(t, map[string]frac.SkipMaskState{
		testSkipMaskID(hiddenRule):  frac.SkipMaskComplete,
		testSkipMaskID(visibleRule): frac.SkipMaskComplete,
	}, head.Info().SkipMasks)
	require.Equal(t, []seq.ID{s.ids[3]}, s.search("*", false))
}

func TestManagerPublishesEmptyComplete(t *testing.T) {
	s := newE2EStore(t, "hidden", "visible", "hidden", "other")
	nobodyRule := allTimeRule("service:nobody")

	s.restart(nobodyRule)

	head := s.head()
	require.Equal(t, uint64(1), head.Info().Version)
	require.Equal(t, map[string]frac.SkipMaskState{
		testSkipMaskID(nobodyRule): frac.SkipMaskComplete,
	}, head.Info().SkipMasks)
	require.Len(t, s.search("*", false), 4)
}

func TestManagerSkipsFractionsOutsideRuleRange(t *testing.T) {
	s := newE2EStore(t, "hidden", "visible", "hidden", "other")

	s.restart(SkipMaskParams{Query: "service:hidden", From: seq.MillisToMID(10), To: seq.MillisToMID(20)})

	head := s.head()
	require.Equal(t, uint64(0), head.Info().Version)
	require.Empty(t, head.Info().SkipMasks)
	require.Len(t, s.search("service:hidden", false), 2)
}

func TestManagerMasksFractionsSealedBeforeStartOnly(t *testing.T) {
	s := newE2EStore(t, "hidden", "visible")

	s.restart(allTimeRule("service:hidden"))
	require.Empty(t, s.search("service:hidden", false))

	appendServiceDocs(t, s.fm, "hidden", "hidden")
	s.fm.WaitIdleForTests()
	s.fm.SealForcedForTests()
	require.Len(t, s.search("service:hidden", false), 2, "masks are not recalculated after sealing")

	s.restart(allTimeRule("service:hidden"))
	require.Empty(t, s.search("service:hidden", false), "pending masks are loaded on start")
}

func TestManagerRestartWithChangedConfig(t *testing.T) {
	s := newE2EStore(t, "hidden", "visible", "hidden", "other")
	hiddenRule := allTimeRule("service:hidden")
	visibleRule := allTimeRule("service:visible")

	s.restart(hiddenRule)
	require.Equal(t, []seq.ID{s.ids[1], s.ids[3]}, s.search("*", false))

	s.restart(visibleRule)

	head := s.head()
	require.Equal(t, uint64(2), head.Info().Version)
	require.Equal(t, map[string]frac.SkipMaskState{
		testSkipMaskID(hiddenRule):  frac.SkipMaskComplete,
		testSkipMaskID(visibleRule): frac.SkipMaskComplete,
	}, head.Info().SkipMasks)
	require.Equal(t, []seq.ID{s.ids[3]}, s.search("*", false), "mask of the rule removed from config is kept")

	maskedName := head.Info().Name()
	s.restart(visibleRule)
	require.Equal(t, maskedName, s.head().Info().Name(), "complete masks are not committed again")
	require.Equal(t, []seq.ID{s.ids[3]}, s.search("*", false))
}
