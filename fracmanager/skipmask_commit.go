package fracmanager

import (
	"errors"
	"fmt"
	"os"
	"slices"

	"github.com/ozontech/seq-db/config"
	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/frac/skipmask"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
	"github.com/ozontech/seq-db/storage/s3"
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

	maskWriteStageRemotePlan      = "remote_plan"
	maskWriteStageRemoteManifest  = "remote_manifest"
	maskWriteStageRemoteUnion     = "remote_union"
	maskWriteStageRemoteInfo      = "remote_info"
	maskWriteStageRemotePublished = "remote_published"
)

// maxIndexSizeIterations bounds the refinement of the info file size: every
// iteration but the first changes it by at most one digit of the stored size.
const maxIndexSizeIterations = 5

var maskVersionHardLinkSuffixes = slices.Concat(
	[]string{consts.DocsFileSuffix, consts.SdocsFileSuffix},
	indexDataFileSuffixes,
)

var (
	ErrNoFractionForDataID  = errors.New("no fraction for data id")
	ErrFractionIsOffloading = errors.New("fraction is being offloaded")
	// ErrRemoteStorageNotConfigured and ErrLegacyRemoteFraction are terminal:
	// a retry can't commit a mask for such a fraction.
	ErrRemoteStorageNotConfigured = errors.New("remote storage is not configured")
	ErrLegacyRemoteFraction       = errors.New("remote fraction of legacy binary format can't be masked")
)

func (fm *FracManager) CommitSkipMask(dataID, maskID string, candidate []seq.LID) error {
	head := fm.lc.registry.headForDataID(dataID)
	if head == nil {
		return fmt.Errorf("%w %q", ErrNoFractionForDataID, dataID)
	}

	switch head := head.(type) {
	case *sealed.Sealed:
		return fm.commitMask(head, maskID, candidate)
	case *sealed.Remote:
		return fm.commitRemoteMask(head, maskID, candidate)
	}

	return fmt.Errorf("unexpected head fraction type %T of data id %q", head, dataID)
}

func (fm *FracManager) commitRemoteMask(head *sealed.Remote, maskID string, candidate []seq.LID) error {
	if fm.lc.provider.s3cli == nil {
		return fmt.Errorf("%w: can't write a remote fraction version", ErrRemoteStorageNotConfigured)
	}

	sourceInfo := head.Info()
	if sourceInfo.BinaryDataVer < config.BinaryDataV3 {
		return fmt.Errorf("%w: %q has binary data version %d",
			ErrLegacyRemoteFraction, sourceInfo.Name(), sourceInfo.BinaryDataVer)
	}

	union, err := fm.readHeadUnion(head, head.SkipMaskLIDs)
	if err != nil {
		return err
	}

	merged, changed := mergeMaskLIDs(union, candidate)
	if sourceInfo.SkipMasks[maskID] == frac.SkipMaskComplete && !changed {
		return nil
	}

	r, err := fm.StartRemoteReplacement(sourceInfo.Name())
	if err != nil {
		return err
	}
	if err := maskCommitWriteHookStage(maskWriteStageRemotePlan); err != nil {
		r.Release()
		return err
	}

	payload := skipmask.MarshalSkipMask(nil, &skipmask.SkipMaskBinIn{LIDs: merged})
	info := maskVersionInfo(sourceInfo, r.ProducedPath(), maskID)
	produced, err := fm.writeRemoteMaskVersion(r.ProducedPath(), head, info, payload)
	if err != nil {
		r.Release()
		return fmt.Errorf("can't write remote mask version: %w", err)
	}

	if err := r.Commit(produced); err != nil {
		r.Release()
		return err
	}

	return nil
}

// readHeadUnion reads the committed union of the head under a reader reference.
// A concurrent commit retires the head and deletes its files or objects once
// the last reader is gone, so an unreferenced read may find nothing to read.
func (fm *FracManager) readHeadUnion(head frac.Fraction, read func() ([]seq.LID, error)) ([]seq.LID, error) {
	_, release, ok := fm.lc.registry.acquireOneFraction(head.Info().Name())
	if !ok {
		return nil, fmt.Errorf("%w: head %q is already replaced", ErrReplacementClaimFailed, head.Info().Name())
	}
	defer release()

	return read()
}

func (fm *FracManager) writeRemoteMaskVersion(
	producedPath string,
	source *sealed.Remote,
	info *frac.Info,
	unionPayload []byte,
) (*sealed.Remote, error) {
	refs, err := source.FileRefs()
	if err != nil {
		return nil, err
	}

	files, closeFiles, err := writeRemoteMaskFiles(producedPath, info, unionPayload)
	if err != nil {
		return nil, err
	}
	defer closeFiles()

	writer, err := sealed.NewRemoteVersionWriter(producedPath, info, refs, files)
	if err != nil {
		return nil, err
	}
	if err := maskCommitWriteHookStage(maskWriteStageRemoteManifest); err != nil {
		return nil, err
	}

	uploader := s3.NewUploader(fm.lc.provider.s3cli)
	for suffix, stage := range map[string]string{
		consts.SkipMaskFileSuffix: maskWriteStageRemoteUnion,
		consts.InfoFileSuffix:     maskWriteStageRemoteInfo,
	} {
		if err := writer.Upload(fm.ctx, uploader, suffix); err != nil {
			return nil, err
		}
		if err := maskCommitWriteHookStage(stage); err != nil {
			return nil, err
		}
	}

	if err := writer.Publish(); err != nil {
		return nil, err
	}
	if err := maskCommitWriteHookStage(maskWriteStageRemotePublished); err != nil {
		return nil, err
	}

	for suffix := range files {
		util.RemoveFile(producedPath + suffix)
	}

	return fm.lc.provider.NewRemote(fm.ctx, producedPath, info), nil
}

func writeRemoteMaskFiles(producedPath string, info *frac.Info, unionPayload []byte) (map[string]storage.ImmutableFile, func(), error) {
	if err := util.WriteFileAtomic(
		producedPath+consts.SkipMaskFileSuffix,
		unionPayload, defaultFilePermission, consts.SkipMaskTmpFileSuffix,
	); err != nil {
		return nil, nil, err
	}

	bi := sealed.BlockInfo{Info: info}
	if err := util.WriteFileAtomic(
		producedPath+consts.InfoFileSuffix,
		bi.Pack(nil), defaultFilePermission, consts.InfoTmpFileSuffix,
	); err != nil {
		return nil, nil, err
	}

	files := make(map[string]storage.ImmutableFile, 2)
	for _, suffix := range []string{consts.SkipMaskFileSuffix, consts.InfoFileSuffix} {
		file, err := os.Open(producedPath + suffix)
		if err != nil {
			for _, opened := range files {
				opened.Close()
			}
			return nil, nil, err
		}
		files[suffix] = file
	}

	closeFiles := func() {
		for _, file := range files {
			file.Close()
		}
	}

	return files, closeFiles, nil
}

func (fm *FracManager) commitMask(head *sealed.Sealed, maskID string, candidate []seq.LID) error {
	sourceInfo := head.Info()

	if len(sourceInfo.SkipMasks) == 0 && util.FileExists(head.BaseFileName+consts.SkipMaskFileSuffix) {
		return fmt.Errorf("skip mask %q has no records in fraction info", head.BaseFileName+consts.SkipMaskFileSuffix)
	}

	union, err := fm.readHeadUnion(head, head.SkipMaskLIDs)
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

	payload := skipmask.MarshalSkipMask(nil, &skipmask.SkipMaskBinIn{LIDs: merged})
	info := maskVersionInfo(sourceInfo, r.ProducedPath(), maskID)
	if err := writeMaskVersion(r.ProducedPath(), head.BaseFileName, info, payload); err != nil {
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

func writeMaskVersion(producedPath, sourcePath string, info *frac.Info, payload []byte) error {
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

	indexSize, err := maskVersionIndexSize(producedPath, int64(len(payload)), info)
	if err != nil {
		return err
	}
	info.IndexOnDisk = indexSize

	bi := sealed.BlockInfo{Info: info}
	if err := util.WriteFileAtomic(
		info.Path+consts.InfoFileSuffix,
		bi.Pack(nil), defaultFilePermission, consts.InfoTmpFileSuffix,
	); err != nil {
		return err
	}

	return maskCommitWriteHookStage(maskWriteStageInfo)
}

// maskVersionIndexSize returns the index size of the new fraction version: its
// index files, its union and its info file. All of them are measured on disk,
// as the size of the info file is not known before the version is written.
func maskVersionIndexSize(producedPath string, unionSize int64, info *frac.Info) (uint64, error) {
	var filesSize int64

	for _, suffix := range indexDataFileSuffixes {
		st, err := os.Stat(producedPath + suffix)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return 0, err
		}
		filesSize += st.Size()
	}

	// The info file stores its own total size, so it is measured with the size
	// already written into it.
	infoSize := int64(0)
	for range maxIndexSizeIterations {
		info.IndexOnDisk = uint64(filesSize + unionSize + infoSize)

		bi := sealed.BlockInfo{Info: info}
		packed := int64(len(bi.Pack(nil)))
		if packed == infoSize {
			break
		}
		infoSize = packed
	}

	return uint64(filesSize + unionSize + infoSize), nil
}

func maskCommitWriteHookStage(stage string) error {
	if maskCommitWriteHook == nil {
		return nil
	}
	return maskCommitWriteHook(stage)
}

// mergeMaskLIDs unions the sorted committed union with the candidate LIDs.
// Both must be ascending and unique.
func mergeMaskLIDs(union, candidate []seq.LID) ([]seq.LID, bool) {
	merged := make([]seq.LID, 0, len(union)+len(candidate))

	var i, j int
	for i < len(union) && j < len(candidate) {
		switch {
		case union[i] < candidate[j]:
			merged = append(merged, union[i])
			i++
		case union[i] > candidate[j]:
			merged = append(merged, candidate[j])
			j++
		default:
			merged = append(merged, union[i])
			i++
			j++
		}
	}

	merged = append(merged, union[i:]...)
	merged = append(merged, candidate[j:]...)

	return merged, len(merged) != len(union)
}
