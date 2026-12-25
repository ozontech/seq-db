package active2

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"

	"github.com/ozontech/seq-db/cache"
	"github.com/ozontech/seq-db/config"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/active"
	"github.com/ozontech/seq-db/indexer"
	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/metric/stopwatch"
	"github.com/ozontech/seq-db/node"
	"github.com/ozontech/seq-db/sealing"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
	"github.com/ozontech/seq-db/tests/common"
	"github.com/ozontech/seq-db/tokenizer"
)

// benchFraction is the minimal fraction API the unified benchmarks run
// against; adapters below plug in the old and the new active fraction so
// both measure the same scenario on the same data.
type benchFraction interface {
	Index(meta []byte, wg *sync.WaitGroup)
	Append(docs, meta []byte, wg *sync.WaitGroup) error
	Stop()
}

// withCPU reports the total process CPU time per operation (user+sys,
// all goroutines and GC included) and the achieved parallelism as the
// CPU-to-wall ratio.
func withCPU(b *testing.B, run func()) {
	var before, after syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &before); err != nil {
		b.Fatal(err)
	}
	wallStart := time.Now()
	run()
	wall := time.Since(wallStart)
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &after); err != nil {
		b.Fatal(err)
	}
	cpu := cpuTime(after) - cpuTime(before)
	b.ReportMetric(float64(cpu)/float64(b.N), "cpu-ns/op")
	b.ReportMetric(float64(cpu)/float64(wall), "cores")
}

func cpuTime(r syscall.Rusage) time.Duration {
	return time.Duration(r.Utime.Sec)*time.Second + time.Duration(r.Utime.Usec)*time.Microsecond +
		time.Duration(r.Stime.Sec)*time.Second + time.Duration(r.Stime.Usec)*time.Microsecond
}

// oldFraction drives the current production active fraction.
type oldFraction struct {
	frac        *active.Active
	indexer     *active.ActiveIndexer
	stopIndexer func()
}

func newOldFraction(b *testing.B) benchFraction {
	b.Helper()

	activeIndexer, stopIndexer := active.NewActiveIndexer(8, 8)
	f := active.NewActive(
		filepath.Join(b.TempDir(), "old"),
		activeIndexer,
		storage.NewReadLimiter(1, nil),
		cache.NewConcurrentCache[[]byte](nil, nil),
		&frac.Config{},
		benchSkipMaskProvider{},
	)
	return &oldFraction{frac: f, indexer: activeIndexer, stopIndexer: stopIndexer}
}

func (o *oldFraction) Index(meta []byte, wg *sync.WaitGroup) {
	o.indexer.Index(o.frac, meta, wg, stopwatch.New())
}

func (o *oldFraction) Append(docs, meta []byte, wg *sync.WaitGroup) error {
	return o.frac.Append(storage.DocBlock(docs), storage.WalBlock(meta), wg)
}

func (o *oldFraction) Stop() {
	o.stopIndexer()
	o.frac.Suicide()
}

// newFraction drives the new active fraction.
type newFraction struct {
	*Active
}

func newNewFraction(b *testing.B) benchFraction {
	b.Helper()

	return &newFraction{NewActive(filepath.Join(b.TempDir(), "new"), &frac.Config{}, storage.NewReadLimiter(1, nil), cache.NewConcurrentCache[[]byte](nil, nil), 8, 4)}
}

func (n *newFraction) Index(meta []byte, wg *sync.WaitGroup) {
	n.indexer.Index(meta, func(idx *memIndex, err error) {
		n.AddIndex(idx, 0, 0, err)
		wg.Done()
	})
}

func (n *newFraction) Stop() {
	n.Suicide()
}

func BenchmarkIndexer(b *testing.B) {
	logger.SetLevel(zapcore.FatalLevel)

	allMeta := prepareMetaBulks(b, 5) // 1000 unique bulks, so bulk dedup never kicks in

	for _, impl := range []struct {
		name string
		mk   func(*testing.B) benchFraction
	}{
		{"old", newOldFraction},
		{"new", newNewFraction},
	} {
		b.Run(impl.name, func(b *testing.B) {
			withCPU(b, func() {
				for b.Loop() {
					f := impl.mk(b)
					var wg sync.WaitGroup
					for _, meta := range allMeta {
						wg.Add(1)
						f.Index(meta, &wg)
					}
					wg.Wait()
					f.Stop()
				}
			})
		})
	}
}

func BenchmarkAppend(b *testing.B) {
	logger.SetLevel(zapcore.FatalLevel)
	config.SkipFsync = true

	allDocs, allMeta := prepareFullBulks(b, 5) // 1000 unique bulks, no dedup on the new side

	for _, impl := range []struct {
		name string
		mk   func(*testing.B) benchFraction
	}{
		{"old", newOldFraction},
		{"new", newNewFraction},
	} {
		b.Run(impl.name, func(b *testing.B) {
			withCPU(b, func() {
				for b.Loop() {
					f := impl.mk(b)
					var wg sync.WaitGroup
					for i, meta := range allMeta {
						wg.Add(1)
						require.NoError(b, f.Append(allDocs[i], meta, &wg))
					}
					wg.Wait()
					f.Stop()
				}
			})
		})
	}
}

func BenchmarkMerge(b *testing.B) {
	logger.SetLevel(zapcore.FatalLevel)

	allMeta := prepareMetaBulks(b, 2)

	indexer2 := NewIndexer(NewWorkersLimiter(8), func(uint64) uint32 { return 0 })

	withCPU(b, func() {
		for b.Loop() {
			pool := NewIndexPool(frac.NewInfo("bench-merge", 0, 0))
			m := newMergeManager(pool, NewWorkersLimiter(2))

			b.StopTimer()
			var wg sync.WaitGroup
			for _, meta := range allMeta {
				wg.Add(1)
				indexer2.Index(meta, func(idx *memIndex, err error) {
					pool.Add(idx, 0, 0)
					wg.Done()
				})
			}
			wg.Wait()
			b.StartTimer()

			m.ForceMergeAll()

			b.StopTimer()
			m.Stop()
			pool.Release()
			b.StartTimer()
		}
	})
}

func BenchmarkFullWrite(b *testing.B) {
	logger.SetLevel(zapcore.FatalLevel)
	config.SkipFsync = true

	allDocs, allMeta := prepareFullBulks(b, 5)

	params := defaultSealingParams()

	withCPU(b, func() {
		for b.Loop() {
			a := NewActive(filepath.Join(b.TempDir(), "bench"), &frac.Config{}, storage.NewReadLimiter(1, nil), cache.NewConcurrentCache[[]byte](nil, nil), 8, 4)

			var wg sync.WaitGroup
			for i, meta := range allMeta {
				wg.Add(1)
				err := a.Append(allDocs[i], meta, &wg)
				require.NoError(b, err)
			}
			wg.Wait()
			a.merger.ForceMergeAll()

			snap, release := a.indexes.Snapshot()
			merged := snap.indexes[0]

			info := *a.indexes.Info()
			src := NewSealingSource(&info, merged, snap.blocksOffsets)

			sealed, err := sealing.Seal(src, params)
			require.NoError(b, err)
			require.Greater(b, int(sealed.Info.DocsTotal), 0)

			release()
			a.Suicide()
		}
	})
}

func BenchmarkFullWriteOld(b *testing.B) {
	logger.SetLevel(zapcore.FatalLevel)
	config.SkipFsync = true

	allDocs, allMeta := prepareFullBulks(b, 5)

	params := defaultSealingParams()

	withCPU(b, func() {
		for b.Loop() {
			o := newOldFraction(b).(*oldFraction)

			var wg sync.WaitGroup
			for i, meta := range allMeta {
				wg.Add(1)
				err := o.frac.Append(allDocs[i], meta, &wg)
				require.NoError(b, err)
			}
			wg.Wait()

			// drain background token merges before sealing
			o.stopIndexer()

			src := active.NewActiveSealingSource(o.frac)
			sealed, err := sealing.Seal(src, params)
			require.NoError(b, err)
			require.Greater(b, int(sealed.Info.DocsTotal), 0)

			o.frac.Suicide()
		}
	})
}

// prepareMetaBulks indexes k8s logs into compressed metadata blocks,
// duplicated the given number of times.
func prepareMetaBulks(b *testing.B, copies int) []storage.WalBlock {
	b.Helper()

	allLogs, err := readFileAllAtOnce(filepath.Join(common.TestDataDir, "k8s.logs"))
	require.NoError(b, err)
	readers := splitLogsToBulks(allLogs, 1000)
	processor := getTestProcessor()

	allMeta := make([]storage.WalBlock, 0, len(readers)*copies)
	for range copies {
		for _, readNext := range readers {
			_, _, meta, _ := processor.ProcessBulk(time.Now(), nil, nil, readNext)
			allMeta = append(allMeta, storage.CompressWalBlock(meta, nil, 1))
		}
	}
	return allMeta
}

// prepareFullBulks returns compressed docs and metadata blocks, duplicated
// the given number of times; metadata blocks are pinned to their docs block
// offsets via DocsOffset.
func prepareFullBulks(b *testing.B, copies int) ([]storage.DocBlock, []storage.WalBlock) {
	b.Helper()

	allLogs, err := readFileAllAtOnce(filepath.Join(common.TestDataDir, "k8s.logs"))
	require.NoError(b, err)
	readers := splitLogsToBulks(allLogs, 1000)
	processor := getTestProcessor()

	allDocs := make([]storage.DocBlock, 0, len(readers)*copies)
	allMeta := make([]storage.WalBlock, 0, len(readers)*copies)
	var offset uint64
	for range copies {
		for _, readNext := range readers {
			_, docs, meta, _ := processor.ProcessBulk(time.Now(), nil, nil, readNext)
			docsBlock := storage.CompressDocBlock(docs, nil, 1)
			metaBlock := storage.CompressWalBlock(meta, nil, 1)
			metaBlock.SetDocsOffset(offset)
			offset += uint64(len(docsBlock))
			allDocs = append(allDocs, docsBlock)
			allMeta = append(allMeta, metaBlock)
		}
	}
	return allDocs, allMeta
}

func readFileAllAtOnce(filename string) ([][]byte, error) {
	content, err := os.ReadFile(filename)
	if err != nil {
		return nil, err
	}
	lines := bytes.Split(content, []byte{'\n'})
	if len(lines) > 0 && len(lines[len(lines)-1]) == 0 {
		lines = lines[:len(lines)-1]
	}
	return lines, nil
}

func splitLogsToBulks(data [][]byte, bulkSize int) []func() ([]byte, error) {
	funcs := []func() ([]byte, error){}
	for len(data) > 0 {
		size := min(len(data), bulkSize)
		funcs = append(funcs, testBufReader(data[0:size]))
		data = data[size:]
	}
	return funcs
}

func testBufReader(data [][]byte) func() ([]byte, error) {
	orig := data
	return func() ([]byte, error) {
		if len(data) == 0 {
			data = orig
			return nil, nil
		}
		line := data[0]
		data = data[1:]
		return line, nil
	}
}

func getTestProcessor() *indexer.Processor {
	mapping := seq.Mapping{
		"clientip": seq.NewSingleType(seq.TokenizerTypeKeyword, "clientip", 1024),
		"request":  seq.NewSingleType(seq.TokenizerTypeText, "request", 1024),
		"status":   seq.NewSingleType(seq.TokenizerTypeKeyword, "status", 1024),
		"size":     seq.NewSingleType(seq.TokenizerTypeKeyword, "size", 1024),
	}

	tokenizers := map[seq.TokenizerType]tokenizer.Tokenizer{
		seq.TokenizerTypeText:    tokenizer.NewTextTokenizer(1024, false, true, 8192),
		seq.TokenizerTypeKeyword: tokenizer.NewKeywordTokenizer(1024, false, true),
		seq.TokenizerTypePath:    tokenizer.NewPathTokenizer(1024, false, true),
		seq.TokenizerTypeExists:  tokenizer.NewExistsTokenizer(),
	}

	return indexer.NewProcessor(mapping, tokenizers, 0, 0, config.DocIDModeTsAndRand)
}

type benchSkipMaskProvider struct{}

func (benchSkipMaskProvider) GetIDsIteratorByFrac(string, uint32, uint32, bool) (node.Node, bool, func() error, error) {
	return nil, false, nil, nil
}

func (benchSkipMaskProvider) GetIDsBitmapByFrac(string, uint32, uint32) (*roaring.Bitmap, error) {
	return nil, nil
}

func (benchSkipMaskProvider) RemoveFrac(string) {}
