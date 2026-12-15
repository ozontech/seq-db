package skipindex

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/ozontech/seq-db/metric"
)

var (
	buildDurationSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Namespace: "seq_db_store",
		Subsystem: "skip_index",
		Name:      "build_duration_seconds",
		Help:      "Time spent building a skip index of a single epoch",
		Buckets:   metric.SecondsBuckets,
	})

	buildResultTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "seq_db_store",
		Subsystem: "skip_index",
		Name:      "build_result_total",
		Help:      "Skip index build outcomes by result (success, error)",
	}, []string{"result"})

	evictedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "seq_db_store",
		Subsystem: "skip_index",
		Name:      "evicted_total",
		Help:      "Skip indexes removed by reason (empty, retention, size)",
	}, []string{"reason"})

	diskUsageBytes = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: "seq_db_store",
		Subsystem: "skip_index",
		Name:      "disk_usage_bytes",
		Help:      "Total size of skip indexes on disk",
	})

	indexes = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: "seq_db_store",
		Subsystem: "skip_index",
		Name:      "indexes",
		Help:      "Number of epoch skip indexes on disk",
	})
)
