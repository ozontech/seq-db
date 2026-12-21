package fracmanager

import (
	"context"
	"time"
)

type legacySearchScheduler struct {
	sem chan struct{}
}

func newLegacySearchScheduler(workers int) *legacySearchScheduler {
	return &legacySearchScheduler{
		sem: make(chan struct{}, workers),
	}
}

func (s *legacySearchScheduler) newQuery() *searchQuery {
	return &searchQuery{}
}

func (s *legacySearchScheduler) closeQuery(*searchQuery) {}

func (s *legacySearchScheduler) acquire(ctx context.Context, _ *searchQuery) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case s.sem <- struct{}{}:
	}

	if err := ctx.Err(); err != nil {
		<-s.sem
		return err
	}
	return nil
}

func (s *legacySearchScheduler) release(*searchQuery, time.Duration) {
	<-s.sem
}
