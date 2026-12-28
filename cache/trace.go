package cache

import (
	"bufio"
	"errors"
	"io"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"
	"go.uber.org/zap"

	"github.com/ozontech/seq-db/logger"
)

const (
	traceHeader    = "unix_ns,layer,bucket,key,event,bytes,access,candidates,field,seq\n"
	traceRowSize   = 128
	traceFieldSize = 48
)

type Trace struct {
	mu      sync.Mutex
	events  chan traceEvent
	done    chan struct{}
	count   uint64
	dropped uint64
	stopped bool
	nextID  atomic.Uint64
}

type bucketTrace struct {
	trace *Trace
	layer string
	id    uint64
}

type TraceAccess struct {
	Kind       string
	Field      string
	Candidates int
}

func traceAccess(loader any) TraceAccess {
	if l, ok := loader.(interface{ TraceAccess() TraceAccess }); ok {
		return l.TraceAccess()
	}
	return TraceAccess{}
}

type traceEvent struct {
	access    TraceAccess
	bucket    *bucketTrace
	timestamp int64
	key       uint32
	kind      string
	size      uint64
	seq       uint64
}

func NewTrace(dir string, maxEvents int64) (*Trace, error) {
	if maxEvents <= 0 {
		return nil, errors.New("cache trace capacity must be positive")
	}
	f, err := os.CreateTemp(dir, "cache-*.csv")
	if err != nil {
		return nil, err
	}
	t := &Trace{events: make(chan traceEvent, 65536), done: make(chan struct{})}
	logger.Info("cache trace started", zap.String("path", f.Name()), zap.Int64("max_events", maxEvents))
	go t.write(f, maxEvents)
	return t, nil
}

func (c *ConcurrentCache[V]) SetTrace(t *Trace, layer string) {
	c.mu.Lock()
	c.trace = &bucketTrace{trace: t, layer: layer, id: t.nextID.Add(1)}
	c.mu.Unlock()
}

func (b *bucketTrace) record(key uint32, kind string, size uint64) {
	b.recordAccess(key, kind, size, TraceAccess{})
}

func (b *bucketTrace) recordAccess(key uint32, kind string, size uint64, access TraceAccess) {
	t := b.trace
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped {
		return
	}
	t.count++
	select {
	case t.events <- traceEvent{bucket: b, access: access, timestamp: time.Now().UnixNano(), key: key, kind: kind, size: size, seq: t.count}:
	default:
		t.dropped++
	}
}

func (t *Trace) stop() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.stopped {
		t.stopped = true
		close(t.events)
	}
}

func (t *Trace) Close() {
	if t == nil {
		return
	}
	t.stop()
	<-t.done
}

func (t *Trace) write(f *os.File, maxEvents int64) {
	defer close(t.done)
	err := t.writeEvents(f, maxEvents)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.stop()
		logger.Error("cache trace write failed", zap.Error(err))
		return
	}
	logger.Info("cache trace finished", zap.String("path", f.Name()), zap.Uint64("events", t.count-t.dropped), zap.Uint64("dropped", t.dropped))
}

func (t *Trace) writeEvents(f *os.File, maxEvents int64) error {
	w := bufio.NewWriterSize(f, 64*1024)
	if _, err := w.WriteString(traceHeader); err != nil {
		return err
	}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	var pos int64
	for {
		select {
		case e, ok := <-t.events:
			if !ok {
				if err := w.Flush(); err != nil {
					return err
				}
				if _, err := f.Seek(0, io.SeekEnd); err != nil {
					return err
				}
				_, err := f.WriteString(",,,,shutdown," + strconv.FormatUint(t.dropped, 10) + ",,,," + strconv.FormatUint(t.count, 10) + "\n")
				return err
			}
			if pos == maxEvents {
				if err := w.Flush(); err != nil {
					return err
				}
				if _, err := f.Seek(int64(len(traceHeader)), io.SeekStart); err != nil {
					return err
				}
				pos = 0
			}
			if err := e.writeRow(w); err != nil {
				return err
			}
			pos++
		case <-tick.C:
			if err := w.Flush(); err != nil {
				return err
			}
		}
	}
}

func appendTraceField(buf []byte, field string, limit int) []byte {
	if len(field) <= traceFieldSize {
		encoded := field
		if strings.ContainsAny(field, ",%#\"\r\n") {
			encoded = url.PathEscape(field)
		}
		if len(encoded) <= min(limit, traceFieldSize) {
			return append(buf, encoded...)
		}
	}
	return strconv.AppendUint(append(buf, '#'), xxhash.Sum64String(field), 16)
}

func (e *traceEvent) writeRow(w *bufio.Writer) error {
	if w.Available() < traceRowSize {
		if err := w.Flush(); err != nil {
			return err
		}
	}
	buf := strconv.AppendInt(w.AvailableBuffer(), e.timestamp, 10)
	buf = append(buf, ',')
	buf = append(buf, e.bucket.layer...)
	buf = strconv.AppendUint(append(buf, ','), e.bucket.id, 10)
	buf = strconv.AppendUint(append(buf, ','), uint64(e.key), 10)
	buf = append(buf, ',')
	buf = append(buf, e.kind...)
	buf = strconv.AppendUint(append(buf, ','), e.size, 10)
	buf = append(append(buf, ','), e.access.Kind...)
	buf = append(buf, ',')
	if e.access.Candidates > 0 {
		buf = strconv.AppendInt(buf, int64(e.access.Candidates), 10)
	}
	var seq [20]byte
	suffix := strconv.AppendUint(seq[:0], e.seq, 10)
	buf = append(buf, ',')
	buf = appendTraceField(buf, e.access.Field, traceRowSize-len(buf)-len(suffix)-2)
	buf = append(append(buf, ','), suffix...)
	if len(buf) >= traceRowSize {
		return errors.New("cache trace row too long")
	}
	for len(buf) < traceRowSize-1 {
		buf = append(buf, ' ')
	}
	_, err := w.Write(append(buf, '\n'))
	return err
}
