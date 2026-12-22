package skipmaskmanager

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	inProgress = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: "seq_db_store",
		Subsystem: "skip_masks",
		Name:      "in_progress",
		Help:      "Number of pending, running and retrying skip mask tasks",
	})
	tasks = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "seq_db_store",
		Subsystem: "skip_masks",
		Name:      "tasks_total",
		Help:      "Number of processed skip mask tasks by result",
	}, []string{"result"})
	stored = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: "seq_db_store",
		Subsystem: "skip_masks",
		Name:      "stored",
		Help:      "Number of configured skip masks",
	})
)
