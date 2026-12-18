package fracmanager

import (
	"context"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/storage/s3"
)

const (
	offloadOrphanSweepPeriod = 10 * time.Minute
	abortMultipartsTimeout   = time.Minute
	offloadOrphanCutoff      = 5 * offloadUploadTimeout
)

type multipartSweeper struct {
	ctx context.Context
	cli *s3.Client
}

func newMultipartSweeper(cli *s3.Client) *multipartSweeper {
	return &multipartSweeper{cli: cli}
}

func (s *multipartSweeper) Start(ctx context.Context, wg *sync.WaitGroup) {
	s.ctx = ctx
	wg.Go(s.run)
}

func (s *multipartSweeper) run() {
	s.sweep()

	ticker := time.NewTicker(offloadOrphanSweepPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			s.sweep()
		}
	}
}

func (s *multipartSweeper) sweep() {
	ctx, cancel := context.WithTimeout(s.ctx, abortMultipartsTimeout)
	defer cancel()

	aborted, err := s.cli.AbortMultiparts(ctx, fileBasePattern, offloadOrphanCutoff)
	if err != nil {
		logger.Warn(
			"cannot abort orphan multipart uploads",
			zap.Int("aborted", aborted),
			zap.Error(err),
		)
		return
	}
	if aborted > 0 {
		offloadingOrphansAborted.Add(float64(aborted))
		logger.Info("aborted orphan multipart uploads", zap.Int("aborted", aborted))
	}
}
