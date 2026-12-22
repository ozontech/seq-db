package fracmanager

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/frac/skipmask"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/util"
)

// maskCommitWriteHook is a test-only injection point: it lets tests kill
// the writer at an exact stage of writeMaskVersion (union, hardlinks, info)
// to simulate a hard shutdown and verify startup recovery against real
// intermediate on-disk states. Nil in production.
var maskCommitWriteHook func(stage string) error

const (
	maskWriteStageUnion     = "union"
	maskWriteStageHardLinks = "hardlinks"
	maskWriteStageInfo      = "info"
)

var maskVersionHardLinkSuffixes = slices.Concat(
	[]string{consts.DocsFileSuffix, consts.SdocsFileSuffix},
	indexDataFileSuffixes,
)

var ErrNoSealedFractionForDataID = errors.New("no sealed fraction for data id")

func (fm *FracManager) CommitSkipMask(dataID, maskID string, candidate []seq.LID) error {
	head := fm.lc.registry.headForDataID(dataID)
	if head == nil {
		return fmt.Errorf("%w %q", ErrNoSealedFractionForDataID, dataID)
	}

	return fm.commitMask(head, maskID, candidate)
}

func (fm *FracManager) commitMask(head *sealed.Sealed, maskID string, candidate []seq.LID) error {
	sourceInfo := head.Info()

	union, err := readMaskUnion(head.BaseFileName, sourceInfo)
	if err != nil {
		return err
	}

	merged, changed := mergeMaskLIDs(union, candidate)
	if sourceInfo.SkipMasks[maskID] == frac.SkipMaskComplete && !changed {
		return nil
	}

	r, err := fm.StartReplacement([]string{sourceInfo.Name()})
	if err != nil {
		return err
	}

	info := maskVersionInfo(sourceInfo, r.ProducedPath(), maskID)
	if err := writeMaskVersion(r.ProducedPath(), head.BaseFileName, info, merged); err != nil {
		r.Release()
		return fmt.Errorf("can't write mask version: %w", err)
	}

	produced := fm.lc.provider.NewSealed(r.ProducedPath(), info)
	if err := r.Commit(produced); err != nil {
		r.Release()
		return err
	}

	return nil
}

func maskVersionInfo(source *frac.Info, producedPath, maskID string) *frac.Info {
	info := *source
	info.Path = producedPath
	info.Version = source.Version + 1
	info.ParentVersionID = source.Name()

	info.SkipMasks = make(map[string]frac.SkipMaskState, len(source.SkipMasks)+1)
	for id, state := range source.SkipMasks {
		info.SkipMasks[id] = state
	}
	info.SkipMasks[maskID] = frac.SkipMaskComplete

	return &info
}

func writeMaskVersion(producedPath, sourcePath string, info *frac.Info, union []seq.LID) error {
	payload := skipmask.MarshalSkipMask(nil, &skipmask.SkipMaskBinIn{LIDs: union})

	if err := util.WriteFileAtomic(
		producedPath+consts.SkipMaskFileSuffix,
		payload, defaultFilePermission, consts.SkipMaskTmpFileSuffix,
	); err != nil {
		return err
	}
	if err := maskCommitWriteHookStage(maskWriteStageUnion); err != nil {
		return err
	}

	for _, suffix := range maskVersionHardLinkSuffixes {
		src := sourcePath + suffix
		if !util.FileExists(src) {
			continue
		}
		if err := util.DurableHardLink(src, producedPath+suffix); err != nil {
			return err
		}
	}
	if err := maskCommitWriteHookStage(maskWriteStageHardLinks); err != nil {
		return err
	}

	bi := sealed.BlockInfo{Info: info}
	if err := util.WriteFileAtomic(
		info.Path+consts.InfoFileSuffix,
		bi.Pack(nil), defaultFilePermission, consts.InfoTmpFileSuffix,
	); err != nil {
		return err
	}

	return maskCommitWriteHookStage(maskWriteStageInfo)
}

func maskCommitWriteHookStage(stage string) error {
	if maskCommitWriteHook == nil {
		return nil
	}
	return maskCommitWriteHook(stage)
}

func readMaskUnion(sourcePath string, info *frac.Info) ([]seq.LID, error) {
	data, err := os.ReadFile(sourcePath + consts.SkipMaskFileSuffix)
	if errors.Is(err, fs.ErrNotExist) {
		if len(info.SkipMasks) == 0 {
			return nil, nil
		}
		return nil, fmt.Errorf("committed skip mask %q is missing", sourcePath+consts.SkipMaskFileSuffix)
	}
	if err != nil {
		return nil, err
	}
	if len(info.SkipMasks) == 0 {
		return nil, fmt.Errorf("skip mask %q has no records in fraction info", sourcePath+consts.SkipMaskFileSuffix)
	}

	var out skipmask.SkipMaskBinOut
	if _, err := skipmask.UnmarshalSkipMask(&out, data); err != nil {
		return nil, fmt.Errorf("corrupted skip mask %q: %w", sourcePath+consts.SkipMaskFileSuffix, err)
	}
	return out.LIDs, nil
}

func mergeMaskLIDs(union, candidate []seq.LID) ([]seq.LID, bool) {
	merged := make([]seq.LID, 0, len(union)+len(candidate))
	merged = append(merged, union...)
	merged = append(merged, candidate...)
	slices.Sort(merged)
	merged = slices.Compact(merged)

	return merged, len(merged) != len(union)
}
