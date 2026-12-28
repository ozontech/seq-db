package cache

import (
	"encoding/csv"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
)

type taggedLoader struct {
	LoaderFunc[int]
	access TraceAccess
}

func (l taggedLoader) TraceAccess() TraceAccess {
	return l.access
}

func TestCacheTrace(t *testing.T) {
	dir := t.TempDir()
	trace, err := NewTrace(dir, 10)
	require.NoError(t, err)
	defer trace.Close()
	cleaner := NewCleaner(100, nil)
	first := NewConcurrentCache[int](cleaner, nil)
	second := NewConcurrentCache[int](cleaner, nil)
	first.SetTrace(trace, "tokens")
	second.SetTrace(trace, "tokens")
	load := LoaderFunc[int](func(k uint32) (int, int, error) { return int(k), 100, nil })
	session := NewSession(first)
	for range 2 {
		_, err = session.Get(7, taggedLoader{load, TraceAccess{Kind: "scan", Field: "message", Candidates: 200}})
		require.NoError(t, err)
	}
	_, err = NewSession(first).Get(7, taggedLoader{load, TraceAccess{Kind: "exact", Field: "service", Candidates: 1}})
	require.NoError(t, err)
	cleaner.Rotate()
	require.True(t, cleaner.Cleanup(&CleanStat{}))
	_, err = second.Get(7, load)
	require.NoError(t, err)
	second.Release()
	trace.Close()
	_, err = first.Get(8, load)
	require.NoError(t, err)

	files, err := filepath.Glob(filepath.Join(dir, "*.csv"))
	require.NoError(t, err)
	require.Len(t, files, 1)
	f, err := os.Open(files[0])
	require.NoError(t, err)
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	require.NoError(t, err)
	var events []string
	for _, row := range rows[1:] {
		events = append(events, row[4])
	}
	require.Equal(t, []string{"miss", "store", "hit", "evict", "miss", "store", "shutdown"}, events)
	require.Equal(t, []string{"tokens", "1", "7"}, rows[1][1:4])
	require.Equal(t, []string{"tokens", "2", "7"}, rows[5][1:4])
	require.Equal(t, rows[2][5], rows[4][5])
	require.Equal(t, []string{"access", "candidates", "field"}, rows[0][6:9])
	require.Equal(t, []string{"scan", "200", "message"}, rows[1][6:9])
	require.Equal(t, rows[1][6:9], rows[2][6:9])
	require.Equal(t, []string{"exact", "1", "service"}, rows[3][6:9])
	for _, i := range []int{4, 5, 6, 7} {
		require.Equal(t, []string{"", "", ""}, rows[i][6:9])
	}
}

func TestTraceOverflow(t *testing.T) {
	trace := &Trace{events: make(chan traceEvent, 1)}
	b := bucketTrace{trace: trace}
	b.record(1, "miss", 0)
	b.record(2, "miss", 0)
	require.Equal(t, uint32(1), (<-trace.events).key)
	b.record(3, "hit", 12)
	require.Equal(t, uint64(1), trace.dropped)
	require.Equal(t, uint64(3), (<-trace.events).seq)
}

func TestTraceWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		trace := &Trace{events: make(chan traceEvent, 4)}
		c := NewConcurrentCache[int](nil, nil)
		c.SetTrace(trace, "tokens")
		ready := make(chan struct{})
		load := LoaderFunc[int](func(k uint32) (int, int, error) {
			<-ready
			return int(k), 100, nil
		})
		for range 2 {
			go func() { _, _ = c.Get(7, taggedLoader{load, TraceAccess{Kind: "freq", Field: "service"}}) }()
		}
		synctest.Wait()
		close(ready)
		synctest.Wait()
		require.Len(t, trace.events, 3)
		for _, want := range []string{"miss", "wait", "store"} {
			event := <-trace.events
			require.Equal(t, want, event.kind)
			require.Equal(t, TraceAccess{Kind: "freq", Field: "service"}, event.access)
		}
	})
}

func TestTraceRing(t *testing.T) {
	for _, test := range []struct {
		capacity int64
		count    int
		want     []int
	}{
		{1, 0, nil},
		{1, 4, []int{4}},
		{3, 2, []int{1, 2}},
		{3, 3, []int{1, 2, 3}},
		{3, 4, []int{4, 2, 3}},
		{3, 9, []int{7, 8, 9}},
		{3, 11, []int{10, 11, 9}},
	} {
		dir := t.TempDir()
		tr, err := NewTrace(dir, test.capacity)
		require.NoError(t, err)
		b := bucketTrace{trace: tr, layer: "tokens", id: 1}
		for i := 1; i <= test.count; i++ {
			b.record(uint32(i), "hit", uint64(i))
		}
		tr.Close()
		files, err := filepath.Glob(filepath.Join(dir, "*.csv"))
		require.NoError(t, err)
		require.Len(t, files, 1)
		data, err := os.ReadFile(files[0])
		require.NoError(t, err)
		lines := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
		require.Len(t, lines, len(test.want)+2)
		require.Equal(t, traceHeader, lines[0]+"\n")
		for i, n := range test.want {
			line := lines[i+1]
			require.Len(t, line, traceRowSize-1)
			fields := strings.Split(strings.TrimSpace(line), ",")
			require.Equal(t, strconv.Itoa(n), fields[3])
			require.Equal(t, strconv.Itoa(n), fields[9])
		}
		require.Equal(t, ",,,,shutdown,0,,,,"+strconv.Itoa(test.count), lines[len(lines)-1])
	}
}

func TestTraceCapacity(t *testing.T) {
	for _, n := range []int64{0, -1} {
		_, err := NewTrace(t.TempDir(), n)
		require.Error(t, err)
	}
}

func TestTraceField(t *testing.T) {
	for _, field := range []string{"", "k8s.namespace", "поле", "a,b%#\n\r\"", strings.Repeat("x", traceFieldSize)} {
		encoded := string(appendTraceField(nil, field, traceFieldSize))
		require.False(t, strings.ContainsAny(encoded, ",\r\n\""))
		decoded, err := url.PathUnescape(encoded)
		require.NoError(t, err)
		require.Equal(t, field, decoded)
	}
	require.True(t, strings.HasPrefix(string(appendTraceField(nil, strings.Repeat("x", 40), 30)), "#"))
	long := strings.Repeat("x", traceFieldSize+1)
	hash := string(appendTraceField(nil, long, traceFieldSize))
	require.True(t, strings.HasPrefix(hash, "#"))
	require.Equal(t, hash, string(appendTraceField(nil, long, traceFieldSize)))
	require.NotEqual(t, hash, string(appendTraceField(nil, long+"y", traceFieldSize)))
}
