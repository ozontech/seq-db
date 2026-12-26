package sealed

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"github.com/ozontech/seq-db/config"
	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/storage"
	"github.com/ozontech/seq-db/util"
)

const (
	remoteManifestMagic   = "SEQR"
	remoteManifestVersion = 1
)

type remoteFileRole string

const (
	remoteFileDocs     remoteFileRole = "docs"
	remoteFileInfo     remoteFileRole = "info"
	remoteFileTokens   remoteFileRole = "tokens"
	remoteFileOffsets  remoteFileRole = "offsets"
	remoteFileIDs      remoteFileRole = "ids"
	remoteFileLIDs     remoteFileRole = "lids"
	remoteFileIndex    remoteFileRole = "index"
	remoteFileSkipmask remoteFileRole = "skipmask"
)

var (
	legacyRemoteFileRoles = map[remoteFileRole]struct{}{
		remoteFileDocs:  {},
		remoteFileIndex: {},
	}

	splitRemoteFileRoles = map[remoteFileRole]struct{}{
		remoteFileDocs:    {},
		remoteFileInfo:    {},
		remoteFileTokens:  {},
		remoteFileOffsets: {},
		remoteFileIDs:     {},
		remoteFileLIDs:    {},
	}
)

// RemoteFileRef is a reference to a remote storage object backing a fraction file.
type RemoteFileRef struct {
	Key  string `json:"key"`
	Size int64  `json:"size"`
}

type remoteManifest struct {
	Version uint32                           `json:"version"`
	Info    *frac.Info                       `json:"info"`
	Files   map[remoteFileRole]RemoteFileRef `json:"files"`
}

// LoadRemoteManifest reads and validates the committed remote manifest of the fraction.
func LoadRemoteManifest(baseFileName string) (*frac.Info, error) {
	data, err := os.ReadFile(baseFileName + consts.RemoteFractionSuffix)
	if err != nil {
		return nil, err
	}
	if !hasRemoteManifestMagic(data) {
		return nil, errors.New("unknown local remote fraction metadata format")
	}

	manifest, err := parseRemoteManifest(data)
	if err != nil {
		return nil, err
	}

	return manifest.Info, nil
}

// RemoteVersionWriter publishes a new version of a remote fraction step by step.
// Inherited files stay referenced by their existing objects, only the new files
// are uploaded.
type RemoteVersionWriter struct {
	baseFileName string
	manifest     *remoteManifest
	files        map[remoteFileRole]storage.ImmutableFile
}

func NewRemoteVersionWriter(
	baseFileName string,
	info *frac.Info,
	inherited map[string]RemoteFileRef,
	files map[string]storage.ImmutableFile,
) (*RemoteVersionWriter, error) {
	refs := make(map[remoteFileRole]RemoteFileRef, len(inherited))
	for suffix, ref := range inherited {
		role := remoteFileRoleBySuffix(suffix)
		if role == "" {
			return nil, fmt.Errorf("unknown fraction file %q", suffix)
		}
		refs[role] = ref
	}

	uploads := make(map[remoteFileRole]storage.ImmutableFile, len(files))
	for suffix, file := range files {
		role := remoteFileRoleBySuffix(suffix)
		if role == "" {
			return nil, fmt.Errorf("unknown fraction file %q", suffix)
		}
		uploads[role] = file
	}

	return newRemoteVersionWriter(baseFileName, info, refs, uploads)
}

// newRemoteVersionWriter materializes the manifest of the new version and
// persists it as the pending remote marker, before any object is uploaded.
func newRemoteVersionWriter(
	baseFileName string,
	info *frac.Info,
	inherited map[remoteFileRole]RemoteFileRef,
	files map[remoteFileRole]storage.ImmutableFile,
) (*RemoteVersionWriter, error) {
	refs := make(map[remoteFileRole]RemoteFileRef, len(inherited)+len(files))
	maps.Copy(refs, inherited)

	for role, file := range files {
		if file == nil {
			return nil, fmt.Errorf("remote manifest file %q is nil", role)
		}
		stat, err := file.Stat()
		if err != nil {
			return nil, fmt.Errorf("stat remote manifest file %q: %w", role, err)
		}
		refs[role] = RemoteFileRef{Key: filepath.Base(file.Name()), Size: stat.Size()}
	}

	manifest, err := newRemoteManifestFromRefs(info, refs)
	if err != nil {
		return nil, err
	}

	tmp := baseFileName + consts.RemoteFractionTmpSuffix
	// Persist the prepared manifest in frac._remote before uploading any objects.
	// Retries recreate it; writeRemoteManifest safely replaces an old hardlink to .info.
	if err := writeRemoteManifest(tmp, manifest); err != nil {
		return nil, err
	}

	return &RemoteVersionWriter{
		baseFileName: baseFileName,
		manifest:     manifest,
		files:        files,
	}, nil
}

func (w *RemoteVersionWriter) Upload(ctx context.Context, u storage.Uploader, suffix string) error {
	role := remoteFileRoleBySuffix(suffix)

	if _, ok := w.files[role]; !ok {
		return fmt.Errorf("remote version has no %q file", suffix)
	}

	return w.upload(ctx, u, role)
}

func (w *RemoteVersionWriter) upload(ctx context.Context, u storage.Uploader, role remoteFileRole) error {
	file := w.files[role]

	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return err
	}

	return u.Upload(ctx, w.manifest.Files[role].Key, file)
}

func (w *RemoteVersionWriter) Publish() error {
	return util.DurableRenameFile(
		w.baseFileName+consts.RemoteFractionTmpSuffix,
		w.baseFileName+consts.RemoteFractionSuffix,
	)
}

func newRemoteManifestFromRefs(info *frac.Info, refs map[remoteFileRole]RemoteFileRef) (*remoteManifest, error) {
	if info == nil {
		return nil, errors.New("remote manifest info is nil")
	}

	infoCopy := *info
	m := &remoteManifest{
		Version: remoteManifestVersion,
		Info:    &infoCopy,
		Files:   refs,
	}

	m.normalizeInfo()

	return m, nil
}

func (m *remoteManifest) fileByRole(role remoteFileRole) (RemoteFileRef, bool) {
	file, ok := m.Files[role]
	return file, ok
}

func (m *remoteManifest) keys() []string {
	keys := make([]string, 0, len(m.Files))
	for _, file := range m.Files {
		keys = append(keys, file.Key)
	}
	slices.Sort(keys)
	return keys
}

func (m *remoteManifest) normalizeInfo() {
	m.Info.MetaOnDisk = 0
	m.Info.InfoOnDisk = 0

	if m.Info.BinaryDataVer < config.BinaryDataV3 {
		m.Info.IndexOnDisk = uint64(m.Files[remoteFileIndex].Size)
	} else {
		info := m.Files[remoteFileInfo]
		m.Info.InfoOnDisk = uint64(info.Size)
		m.Info.IndexOnDisk = m.Info.InfoOnDisk

		for _, role := range []remoteFileRole{
			remoteFileTokens,
			remoteFileOffsets,
			remoteFileIDs,
			remoteFileLIDs,
		} {
			m.Info.IndexOnDisk += uint64(m.Files[role].Size)
		}
	}

	if skipMask, ok := m.fileByRole(remoteFileSkipmask); ok {
		m.Info.IndexOnDisk += uint64(skipMask.Size)
	}
}

func (m *remoteManifest) marshal() ([]byte, error) {
	if err := m.validate(); err != nil {
		return nil, err
	}

	data, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("encode remote manifest: %w", err)
	}

	return append([]byte(remoteManifestMagic), data...), nil
}

func (m *remoteManifest) validate() error {
	if m.Version != remoteManifestVersion {
		return fmt.Errorf("unsupported remote manifest version %d", m.Version)
	}
	if m.Info == nil {
		return errors.New("remote manifest info is nil")
	}

	required := m.requiredFiles()

	_, hasSkipMask := m.fileByRole(remoteFileSkipmask)
	switch {
	case hasSkipMask && len(m.Info.SkipMasks) == 0:
		return fmt.Errorf("remote manifest file %q is not allowed: fraction info has no skip mask records", remoteFileSkipmask)
	case !hasSkipMask && len(m.Info.SkipMasks) > 0:
		return fmt.Errorf("remote manifest is missing %q role: fraction info has skip mask records", remoteFileSkipmask)
	}

	seenKeys := make(map[string]struct{}, len(m.Files))
	for role, file := range m.Files {
		if _, ok := required[role]; !ok && role != remoteFileSkipmask {
			return fmt.Errorf("remote manifest file role %q is not allowed", role)
		}
		if file.Key == "" {
			return fmt.Errorf("remote manifest file %q has empty key", role)
		}
		if file.Size < 0 {
			return fmt.Errorf("remote manifest file %q has negative size", role)
		}
		if _, ok := seenKeys[file.Key]; ok {
			return fmt.Errorf("remote manifest contains duplicate key %q", file.Key)
		}
		seenKeys[file.Key] = struct{}{}
	}

	for role := range required {
		if _, ok := m.fileByRole(role); !ok {
			return fmt.Errorf("remote manifest is missing %q", role)
		}
	}

	return nil
}

func (m *remoteManifest) requiredFiles() map[remoteFileRole]struct{} {
	if m.Info.BinaryDataVer < config.BinaryDataV3 {
		return legacyRemoteFileRoles
	}
	return splitRemoteFileRoles
}

func parseRemoteManifest(data []byte) (*remoteManifest, error) {
	if !hasRemoteManifestMagic(data) {
		return nil, errors.New("remote manifest magic mismatch")
	}

	var m remoteManifest
	if err := json.Unmarshal(data[len(remoteManifestMagic):], &m); err != nil {
		return nil, fmt.Errorf("decode remote manifest: %w", err)
	}
	if err := m.validate(); err != nil {
		return nil, err
	}
	m.normalizeInfo()
	return &m, nil
}

func hasRemoteManifestMagic(data []byte) bool {
	return len(data) >= len(remoteManifestMagic) && string(data[:len(remoteManifestMagic)]) == remoteManifestMagic
}

func writeRemoteManifest(path string, m *remoteManifest) error {
	data, err := m.marshal()
	if err != nil {
		return err
	}

	// The old path may be a hard link to .info. Unlink it before recreating the
	// file so replacing a pending remote marker cannot truncate the shared .info inode.
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}

	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o666)
	if err != nil {
		return err
	}

	written := false
	defer func() {
		if !written {
			_ = f.Close()
			_ = os.Remove(path)
		}
	}()

	if _, err := f.Write(data); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := util.SyncPath(filepath.Dir(path)); err != nil {
		return err
	}

	written = true

	return nil
}
