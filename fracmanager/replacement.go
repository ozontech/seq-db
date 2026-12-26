package fracmanager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"go.uber.org/zap"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/util"
)

var ErrReplacementClaimFailed = errors.New("replacement claim failed")

type replacementPlan struct {
	Participants []string `json:"participants"`
}

// replacementState guards a replacement from being finalized twice.
type replacementState struct {
	mu        sync.Mutex
	finalized bool
}

// finalize reports whether the caller is the first and the only finalizer.
func (s *replacementState) finalize() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.finalized {
		return false
	}
	s.finalized = true

	return true
}

type Replacement struct {
	lc           *lifecycleManager
	producedPath string
	claimed      []*refCountedSealed

	replacementState
}

func (fm *FracManager) StartReplacement(sourceNames []string) (*Replacement, error) {
	claimed, err := fm.lc.registry.claimForReplacement(sourceNames)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrReplacementClaimFailed, err)
	}

	producedPath := fm.GenerateFractionName()
	if err := writeReplacementPlan(producedPath, sourceNames); err != nil {
		removeAllFiles(producedPath)
		fm.lc.registry.releaseReplacement(claimed)
		return nil, err
	}

	return &Replacement{
		lc:           fm.lc,
		producedPath: producedPath,
		claimed:      claimed,
	}, nil
}

func (r *Replacement) ProducedPath() string {
	return r.producedPath
}

func (r *Replacement) Fractions() []*sealed.Sealed {
	result := make([]*sealed.Sealed, len(r.claimed))
	for i, f := range r.claimed {
		result[i] = f.Sealed
	}
	return result
}

func (r *Replacement) Release() {
	if !r.finalize() {
		return
	}

	removeAllFiles(r.producedPath)
	r.lc.registry.releaseReplacement(r.claimed)
}

func (r *Replacement) Commit(produced *sealed.Sealed) error {
	if produced == nil || produced.Info() == nil {
		return fmt.Errorf("replacement produced fraction info is required")
	}

	info := produced.Info()
	if err := validateProducedPath(info, r.producedPath); err != nil {
		return err
	}
	if !r.finalize() {
		return fmt.Errorf("replacement is already finalized")
	}

	r.lc.registry.replaceWithSealed(produced, r.claimed...)

	consumedNames := make([]string, len(r.claimed))
	for i, f := range r.claimed {
		consumedNames[i] = f.Info().Name()
	}
	r.lc.infoCache.Replace(info, consumedNames...)

	for _, f := range r.claimed {
		f.Destroy()
	}
	removeReplacementPlanFiles(r.producedPath)

	return nil
}

// remoteReplacement is a one-to-one replacement of a remote fraction with its
// new version: docs and index stay referenced by their objects, only the new
// files are uploaded.
type remoteReplacement struct {
	lc           *lifecycleManager
	ctx          context.Context
	producedPath string
	source       *refCountedRemote

	replacementState
}

func (fm *FracManager) StartRemoteReplacement(sourceName string) (*remoteReplacement, error) {
	source, err := fm.lc.registry.claimRemoteForReplacement(sourceName)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrReplacementClaimFailed, err)
	}

	producedPath := fm.GenerateFractionName()
	if err := writeReplacementPlan(producedPath, []string{sourceName}); err != nil {
		removeAllFiles(producedPath)
		fm.lc.registry.releaseRemoteReplacement(source)
		return nil, err
	}

	return &remoteReplacement{
		lc:           fm.lc,
		ctx:          fm.ctx,
		producedPath: producedPath,
		source:       source,
	}, nil
}

func (r *remoteReplacement) ProducedPath() string {
	return r.producedPath
}

func (r *remoteReplacement) Release() {
	if !r.finalize() {
		return
	}
	r.release()
}

func (r *remoteReplacement) release() {
	if err := retireRemoteVersion(r.producedPath); err != nil {
		logger.Error("can't roll back remote fraction version",
			zap.String("base_path", r.producedPath),
			zap.Error(err),
		)
		return
	}

	r.lc.cleaner.Add(&refCountedRemote{Remote: r.lc.provider.NewRemoteZombie(r.ctx, r.producedPath)})
	r.lc.registry.releaseRemoteReplacement(r.source)
}

// retireRemoteVersion drops a version that is not a head anymore: an
// uncommitted output of a remote replacement or a version replaced by another
// one. Only the objects the version owns are deleted, the docs and index
// objects belong to its source or successor.
func retireRemoteVersion(basePath string) error {
	removeLocalFiles(basePath)

	if err := markRemoteVersionRetired(basePath); err != nil {
		return err
	}

	removeReplacementPlanFiles(basePath)

	return nil
}

func (r *remoteReplacement) Commit(produced *sealed.Remote) error {
	if produced == nil || produced.Info() == nil {
		return fmt.Errorf("replacement produced fraction info is required")
	}

	info := produced.Info()
	if err := validateProducedPath(info, r.producedPath); err != nil {
		return err
	}
	if !r.finalize() {
		return fmt.Errorf("replacement is already finalized")
	}

	if err := markRemoteVersionRetired(r.source.BaseFileName); err != nil {
		r.release()
		return fmt.Errorf("retire replaced fraction: %w", err)
	}

	r.lc.registry.replaceWithRemote(produced, r.source)
	r.lc.infoCache.Replace(info, r.source.Info().Name())

	// The source version gives up its own objects once the last reader leaves.
	r.lc.cleaner.Add(r.source)
	removeReplacementPlanFiles(r.producedPath)

	return nil
}

func validateProducedPath(info *frac.Info, producedPath string) error {
	if filepath.Clean(info.Path) != filepath.Clean(producedPath) {
		return fmt.Errorf(
			"replacement produced path mismatch: got %q, want %q",
			info.Path,
			producedPath,
		)
	}

	return nil
}

func removeReplacementPlanFiles(producedPath string) {
	util.RemoveFile(producedPath + consts.ReplacementPlan)
	util.RemoveFile(producedPath + consts.ReplacementPlanTmp)
}

func writeReplacementPlan(filename string, participants []string) error {
	tmp := filename + consts.ReplacementPlanTmp
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, defaultFilePermission)
	if err != nil {
		return err
	}
	defer os.Remove(tmp)

	p := replacementPlan{Participants: append([]string(nil), participants...)}
	if err := json.NewEncoder(f).Encode(p); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return util.DurableRenameFile(tmp, filename+consts.ReplacementPlan)
}
