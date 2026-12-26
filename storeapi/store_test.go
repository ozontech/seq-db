package storeapi

import (
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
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
	"github.com/ozontech/seq-db/fracmanager"
	"github.com/ozontech/seq-db/indexer"
	"github.com/ozontech/seq-db/parser"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/skipmaskmanager"
	"github.com/ozontech/seq-db/storage/s3"
)

type testMappingProvider struct{}

func (testMappingProvider) GetMapping() seq.Mapping {
	return seq.Mapping{
		"service": seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
	}
}

func newStoreConfig(dataDir string, rule *skipmaskmanager.SkipMaskParams, offloading bool) StoreConfig {
	cfg := StoreConfig{
		FracManager: *fracmanager.FillConfigWithDefault(&fracmanager.Config{
			DataDir:                dataDir,
			FracSize:               16 * uint64(units.MiB),
			TotalSize:              1 * uint64(units.GiB),
			OffloadingEnabled:      offloading,
			OffloadingRetryDelay:   time.Millisecond,
			RemoteRemoveRetryDelay: time.Millisecond,
			MaintenanceDelay:       time.Millisecond,
			Fraction:               frac.Config{},
		}),
		API: APIConfig{
			Search: SearchConfig{
				WorkersCount:          2,
				FractionsPerIteration: 2,
			},
		},
	}
	if rule != nil {
		cfg.SkipMaskManagerConfig = skipmaskmanager.Config{Workers: 4}
	}
	return cfg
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

// uploadGate holds object uploads until they are released. The started channel
// is closed when the first upload gets blocked.
type uploadGate struct {
	http.Handler

	startedOnce sync.Once
	started     chan struct{}

	releaseOnce sync.Once
	release     chan struct{}
}

func newGatedFakeS3(t *testing.T) (*s3.Client, *uploadGate, func()) {
	t.Helper()

	backend := s3mem.New()
	gate := &uploadGate{
		Handler: gofakes3.New(backend).Server(),
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	server := httptest.NewServer(gate)

	bucket := fmt.Sprintf("bucket_%d", time.Now().UnixNano())
	require.NoError(t, backend.CreateBucket(bucket))

	cli, err := s3.NewClient(server.URL, "ACCESS_KEY", "SECRET_KEY", "eu-west-3", bucket)
	require.NoError(t, err)

	return cli, gate, server.Close
}

func (g *uploadGate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPut {
		g.startedOnce.Do(func() { close(g.started) })

		select {
		case <-g.release:
		case <-r.Context().Done():
			return
		}
	}

	g.Handler.ServeHTTP(w, r)
}

func (g *uploadGate) releaseUploads() {
	g.releaseOnce.Do(func() { close(g.release) })
}

func appendStoreDocs(t *testing.T, fm *fracmanager.FracManager, services ...string) {
	t.Helper()

	dp := indexer.NewTestDocProvider()
	for i, service := range services {
		doc := fmt.Sprintf(`{"service":%q,"message":"doc%d"}`, service, i)
		dp.Append([]byte(doc), seq.ID{MID: seq.MID(1000 + i)}, "service:"+service)
	}
	docs, metas := dp.Provide()
	require.NoError(t, fm.Append(t.Context(), docs, metas))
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

func startStore(t *testing.T, cfg StoreConfig, cli *s3.Client, rules ...skipmaskmanager.SkipMaskParams) *Store {
	t.Helper()

	store, err := NewStore(t.Context(), cfg, cli, testMappingProvider{}, rules)
	require.NoError(t, err)
	return store
}

// ingestAndSeal runs the store without masks, ingests the documents and leaves
// them sealed on disk. It returns the data id and the size of the sealed fraction.
func ingestAndSeal(t *testing.T, dataDir string, cli *s3.Client) (string, uint64) {
	t.Helper()

	store := startStore(t, newStoreConfig(dataDir, nil, false), cli)
	appendStoreDocs(t, store.FracManager, "hidden", "visible")

	fm := store.FracManager
	fm.WaitIdleForTests()
	fm.SealForcedForTests()

	sealedFracs := fm.SealedFractionsSnapshot()
	require.Len(t, sealedFracs, 1)
	dataID := sealedFracs[0].Info().DataID
	sealedSize := sealedFracs[0].Info().FullSize()
	store.Stop()

	return dataID, sealedSize
}

// TestStoreMasksOffloadedFraction runs the mask rule and the offloading pressure
// on the same fraction: whichever of them comes first, the documents must end up
// hidden in remote storage.
func TestStoreMasksOffloadedFraction(t *testing.T) {
	cli, stopS3 := newFakeS3(t)
	defer stopS3()

	dataDir := filepath.Join(t.TempDir(), "store")
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	_, sealedSize := ingestAndSeal(t, dataDir, cli)

	rule := skipmaskmanager.SkipMaskParams{Query: "service:hidden", From: 0, To: seq.MID(math.MaxUint64)}

	// The limit is below the size of the sealed fraction: the maintenance
	// offloads it as soon as the store starts.
	cfg := newStoreConfig(dataDir, &rule, true)
	cfg.FracManager.TotalSize = sealedSize / 2

	store := startStore(t, cfg, cli, rule)

	// The mask may be committed either before the offloading or into the
	// offloaded fraction: the version left on disk depends on which came first.
	offloaded := func() int {
		return len(mustGlob(t, filepath.Join(dataDir, "*"+consts.RemoteFractionSuffix)))
	}

	require.Eventually(t, func() bool {
		return offloaded() == 1 && len(searchStore(t, store.FracManager, "service:hidden", false)) == 0
	}, 10*time.Second, 10*time.Millisecond, "documents must be hidden after the offloading")

	require.Len(t, searchStore(t, store.FracManager, "service:hidden", true), 1,
		"IgnoreSkipMasks must see the hidden document")
	require.Len(t, searchStore(t, store.FracManager, "service:visible", false), 1)
	store.Stop()

	store = startStore(t, newStoreConfig(dataDir, &rule, true), cli, rule)
	defer store.Stop()

	require.Empty(t, searchStore(t, store.FracManager, "service:hidden", false), "mask must be kept after restart")
	require.Len(t, searchStore(t, store.FracManager, "service:hidden", true), 1)
	// A retirement interrupted by the stop is finished by the start-up recovery.
	require.Eventually(t, func() bool {
		return offloaded() == 1 &&
			len(mustGlob(t, filepath.Join(dataDir, "*"+consts.ReplacementPlan))) == 0 &&
			len(mustGlob(t, filepath.Join(dataDir, "*"+consts.RemoteFractionDeletingSuffix))) == 0
	}, 10*time.Second, 10*time.Millisecond, "data must end up with a single remote version")
	require.Empty(t, mustGlob(t, filepath.Join(dataDir, "*"+consts.IDFileSuffix)),
		"no local index must be left for the offloaded fraction")
}

// TestStoreMaskWaitsForOffloading holds the offloading in the middle and checks
// that the mask task waits for it instead of failing or committing into the
// fraction being offloaded.
func TestStoreMaskWaitsForOffloading(t *testing.T) {
	cli, gate, stopS3 := newGatedFakeS3(t)
	defer stopS3()

	dataDir := filepath.Join(t.TempDir(), "store")
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	_, sealedSize := ingestAndSeal(t, dataDir, cli)

	rule := skipmaskmanager.SkipMaskParams{Query: "service:hidden", From: 0, To: seq.MID(math.MaxUint64)}
	cfg := newStoreConfig(dataDir, &rule, true)
	cfg.FracManager.TotalSize = sealedSize / 2

	store := startStore(t, cfg, cli, rule)
	t.Cleanup(store.Stop)

	select {
	case <-gate.started:
	case <-time.After(10 * time.Second):
		t.Fatal("offloading did not start")
	}

	require.Never(t, store.SkipMaskManager.IsDone, 100*time.Millisecond, 10*time.Millisecond,
		"mask task must wait for the offloading fraction")
	require.Len(t, searchStore(t, store.FracManager, "service:hidden", false), 1,
		"mask must not be applied to the fraction being offloaded")
	require.Empty(t, mustGlob(t, filepath.Join(dataDir, "*"+consts.ReplacementPlan)),
		"mask must not be committed while the fraction is being offloaded")

	gate.releaseUploads()

	require.Eventually(t, store.SkipMaskManager.IsDone, 10*time.Second, 10*time.Millisecond)
	require.Empty(t, searchStore(t, store.FracManager, "service:hidden", false),
		"mask must be applied to the fraction once it is offloaded")
	require.Len(t, searchStore(t, store.FracManager, "service:hidden", true), 1)
}

func mustGlob(t *testing.T, pattern string) []string {
	t.Helper()

	files, err := filepath.Glob(pattern)
	require.NoError(t, err)
	return files
}
