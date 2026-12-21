package fracmanager

import (
	"context"
	"time"
)

type searchScheduler interface {
	newQuery() *searchQuery
	closeQuery(*searchQuery)
	acquire(context.Context, *searchQuery) error
	release(*searchQuery, time.Duration)
}

type searchQuery struct {
	vruntime   time.Duration
	enqueueSeq uint64
	grantCh    chan struct{}
	heapIdx    int
}

func newSearchScheduler(workers int, fair bool) searchScheduler {
	if fair {
		return newFairSearchScheduler(workers)
	}
	return newLegacySearchScheduler(workers)
}
