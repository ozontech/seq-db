package sealed

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/cache"
	"github.com/ozontech/seq-db/config"
	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
)

func testRemoteManifest(legacy bool) *remoteManifest {
	version := config.CurrentFracVersion
	if legacy {
		version = config.BinaryDataV2
	}

	m := &remoteManifest{
		Version: remoteManifestVersion,
		Info: &frac.Info{
			Path:          "/data/seq-db-test",
			BinaryDataVer: version,
			DocsTotal:     42,
			From:          seq.MillisToMID(1),
			To:            seq.MillisToMID(2),
			MetaOnDisk:    100,
			IndexOnDisk:   999,
		},
		Files: map[remoteFileRole]RemoteFileRef{
			remoteFileDocs: {Key: "seq-db-test.sdocs", Size: 100},
		},
	}

	if legacy {
		m.Files[remoteFileIndex] = RemoteFileRef{Key: "seq-db-test.index", Size: 500}
		return m
	}

	m.Files[remoteFileInfo] = RemoteFileRef{Key: "seq-db-test.info", Size: 10}
	m.Files[remoteFileTokens] = RemoteFileRef{Key: "seq-db-test.tokens", Size: 20}
	m.Files[remoteFileOffsets] = RemoteFileRef{Key: "seq-db-test.offsets", Size: 30}
	m.Files[remoteFileIDs] = RemoteFileRef{Key: "seq-db-test.ids", Size: 40}
	m.Files[remoteFileLIDs] = RemoteFileRef{Key: "seq-db-test.lids", Size: 50}

	return m
}

func TestRemoteManifestRoundTrip(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(map[bool]string{false: "split", true: "legacy"}[legacy], func(t *testing.T) {
			m := testRemoteManifest(legacy)
			data, err := m.marshal()
			require.NoError(t, err)
			require.True(t, hasRemoteManifestMagic(data))

			again, err := m.marshal()
			require.NoError(t, err)
			assert.Equal(t, data, again)

			parsed, err := parseRemoteManifest(data)
			require.NoError(t, err)

			assert.Equal(t, m.Files, parsed.Files)
			assert.Equal(t, uint32(42), parsed.Info.DocsTotal)
			assert.Equal(t, seq.MillisToMID(1), parsed.Info.From)
			assert.Equal(t, seq.MillisToMID(2), parsed.Info.To)
			assert.Zero(t, parsed.Info.MetaOnDisk)

			if legacy {
				assert.Zero(t, parsed.Info.InfoOnDisk)
				assert.Equal(t, uint64(500), parsed.Info.IndexOnDisk)
			} else {
				assert.Equal(t, uint64(10), parsed.Info.InfoOnDisk)
				assert.Equal(t, uint64(150), parsed.Info.IndexOnDisk)
			}
		})
	}
}

func TestRemoteManifestValidation(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*remoteManifest)
	}{
		{
			name:   "version",
			mutate: func(m *remoteManifest) { m.Version++ },
		},
		{
			name:   "nil info",
			mutate: func(m *remoteManifest) { m.Info = nil },
		},
		{
			name: "negative size",
			mutate: func(m *remoteManifest) {
				file := m.Files[remoteFileDocs]
				file.Size = -1
				m.Files[remoteFileDocs] = file
			},
		},
		{
			name: "empty key",
			mutate: func(m *remoteManifest) {
				file := m.Files[remoteFileDocs]
				file.Key = ""
				m.Files[remoteFileDocs] = file
			},
		},
		{
			name: "unknown role",
			mutate: func(m *remoteManifest) {
				delete(m.Files, remoteFileDocs)
				m.Files["unknown"] = RemoteFileRef{Key: "unknown", Size: 1}
			},
		},
		{
			name: "duplicate key",
			mutate: func(m *remoteManifest) {
				m.Files[remoteFileIndex] = RemoteFileRef{Key: m.Files[remoteFileDocs].Key, Size: 1}
			},
		},
		{
			name:   "missing role",
			mutate: func(m *remoteManifest) { delete(m.Files, remoteFileDocs) },
		},
		{
			name: "legacy role",
			mutate: func(m *remoteManifest) {
				delete(m.Files, remoteFileDocs)
				m.Files[remoteFileIndex] = RemoteFileRef{Key: "other.index", Size: 1}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := testRemoteManifest(false)
			tt.mutate(m)
			_, err := m.marshal()
			require.Error(t, err)
		})
	}
}

func TestParseRemoteManifestRejectsMalformedInput(t *testing.T) {
	_, err := parseRemoteManifest([]byte(remoteManifestMagic + "{"))
	require.Error(t, err)

	_, err = parseRemoteManifest([]byte("unknown"))
	require.Error(t, err)
}

func TestRemoteManifestDrivesFileOpening(t *testing.T) {
	m := testRemoteManifest(false)
	manifestFile := m.Files[remoteFileTokens]
	manifestFile.Key = "custom/nested/tokens"
	m.Files[remoteFileTokens] = manifestFile

	r := Remote{manifest: m}
	opened, err := r.openRemoteFile(consts.TokenFileSuffix, true)
	require.NoError(t, err)
	assert.Equal(t, "custom/nested/tokens", opened.Name())

	stat, err := opened.Stat()
	require.NoError(t, err)

	assert.Equal(t, int64(20), stat.Size())
}

func TestRemoteManifestDrivesSkipMaskOpening(t *testing.T) {
	m := testRemoteManifest(false)
	m.Files[remoteFileSkipmask] = RemoteFileRef{Key: "custom-skipmask", Size: 77}

	r := Remote{manifest: m}
	opened, err := r.openRemoteFile(consts.SkipMaskFileSuffix, true)
	require.NoError(t, err)
	assert.Equal(t, "custom-skipmask", opened.Name())

	stat, err := opened.Stat()
	require.NoError(t, err)
	assert.Equal(t, int64(77), stat.Size())
}

func TestRemoteManifestSkipMaskMatchesInfo(t *testing.T) {
	records := map[string]frac.SkipMaskState{"mask": frac.SkipMaskComplete}

	for _, legacy := range []bool{false, true} {
		t.Run(map[bool]string{false: "split", true: "legacy"}[legacy], func(t *testing.T) {
			m := testRemoteManifest(legacy)
			m.Info.SkipMasks = records
			m.Files[remoteFileSkipmask] = RemoteFileRef{Key: "seq-db-test.skipmask", Size: 1}

			data, err := m.marshal()
			require.NoError(t, err)
			require.Contains(t, m.keys(), "seq-db-test.skipmask")

			parsed, err := parseRemoteManifest(data)
			require.NoError(t, err)
			assert.Equal(t, m.Files, parsed.Files)
			assert.Equal(t, records, parsed.Info.SkipMasks)

			indexSize := uint64(500)
			if !legacy {
				indexSize = 150
			}
			assert.Equal(t, indexSize+1, parsed.Info.IndexOnDisk, "union size must be counted as index size")
		})
	}

	t.Run("records_without_file", func(t *testing.T) {
		m := testRemoteManifest(false)
		m.Info.SkipMasks = records

		_, err := m.marshal()
		require.ErrorContains(t, err, `is missing "skipmask" role`)
	})

	t.Run("file_without_records", func(t *testing.T) {
		m := testRemoteManifest(false)
		m.Files[remoteFileSkipmask] = RemoteFileRef{Key: "seq-db-test.skipmask", Size: 1}

		_, err := m.marshal()
		require.ErrorContains(t, err, `"skipmask" is not allowed`)
	})

	t.Run("duplicate_key", func(t *testing.T) {
		m := testRemoteManifest(false)
		m.Info.SkipMasks = records
		m.Files[remoteFileSkipmask] = RemoteFileRef{Key: m.Files[remoteFileDocs].Key, Size: 1}

		_, err := m.marshal()
		require.ErrorContains(t, err, "duplicate key")
	})
}

func TestParseRemoteManifestRejectsInconsistentSkipMask(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*remoteManifest)
	}{
		{
			name:   "records_without_file",
			mutate: func(m *remoteManifest) { delete(m.Files, remoteFileSkipmask) },
		},
		{
			name:   "file_without_records",
			mutate: func(m *remoteManifest) { m.Info.SkipMasks = nil },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := testRemoteManifest(false)
			m.Info.SkipMasks = map[string]frac.SkipMaskState{"mask": frac.SkipMaskComplete}
			m.Files[remoteFileSkipmask] = RemoteFileRef{Key: "seq-db-test.skipmask", Size: 1}

			data, err := m.marshal()
			require.NoError(t, err)

			var corrupt remoteManifest
			require.NoError(t, json.Unmarshal(data[len(remoteManifestMagic):], &corrupt))
			tt.mutate(&corrupt)
			body, err := json.Marshal(corrupt)
			require.NoError(t, err)

			_, err = parseRemoteManifest(append([]byte(remoteManifestMagic), body...))
			require.Error(t, err)
		})
	}
}

func TestNewRemoteVersionWriterFromFiles(t *testing.T) {
	want := testRemoteManifest(false)
	want.Info.SkipMasks = map[string]frac.SkipMaskState{"mask": frac.SkipMaskComplete}
	want.Files[remoteFileSkipmask] = RemoteFileRef{Key: "seq-db-test.skipmask", Size: 60}

	dir := t.TempDir()
	base := filepath.Join(dir, "seq-db-test")
	files := make(map[remoteFileRole]storage.ImmutableFile, len(want.Files))
	for role, ref := range want.Files {
		path := filepath.Join(dir, "subdir", ref.Key)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, make([]byte, ref.Size), 0o644))

		file, err := os.Open(path)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, file.Close()) })

		files[role] = file
	}

	writer, err := newRemoteVersionWriter(base, want.Info, nil, files)
	require.NoError(t, err)
	fromRefs, err := newRemoteManifestFromRefs(want.Info, want.Files)
	require.NoError(t, err)

	assert.Equal(t, fromRefs, writer.manifest, "a version without inherited files is the manifest of its files")
	assert.Equal(t, want.Files, fromRefs.Files)
	assert.Equal(t, uint64(150+60), fromRefs.Info.IndexOnDisk, "union size must be counted as index size")

	want.Info.SkipMasks = nil
	assert.Equal(t, fromRefs.Info.SkipMasks, writer.manifest.Info.SkipMasks, "manifest must own a copy of info")

	_, err = newRemoteManifestFromRefs(nil, want.Files)
	require.Error(t, err)
}

func TestRemoteManifestDrivesDeletionKeys(t *testing.T) {
	m := testRemoteManifest(false)
	for role, file := range m.Files {
		file.Key = "custom/" + file.Key
		m.Files[role] = file
	}

	r := Remote{BaseFileName: "/data/seq-db-test", manifest: m}
	assert.Equal(t, m.keys(), r.remoteKeys())
	assert.NotContains(t, r.remoteKeys(), "seq-db-test.docs")
	assert.NotContains(t, r.remoteKeys(), "seq-db-test.sdocs")
}

func TestWriteRemoteManifestReplacesLegacyHardLink(t *testing.T) {
	base := filepath.Join(t.TempDir(), "seq-db-test")
	infoPath := base + consts.InfoFileSuffix
	pendingPath := base + consts.RemoteFractionTmpSuffix
	originalInfo := []byte("original info")

	require.NoError(t, os.WriteFile(infoPath, originalInfo, 0o666))
	require.NoError(t, os.Link(infoPath, pendingPath))
	require.NoError(t, writeRemoteManifest(pendingPath, testRemoteManifest(false)))

	info, err := os.ReadFile(infoPath)
	require.NoError(t, err)
	assert.Equal(t, originalInfo, info)

	pending, err := os.ReadFile(pendingPath)
	require.NoError(t, err)
	_, err = parseRemoteManifest(pending)
	require.NoError(t, err)

	infoStat, err := os.Stat(infoPath)
	require.NoError(t, err)
	pendingStat, err := os.Stat(pendingPath)
	require.NoError(t, err)
	assert.False(t, os.SameFile(infoStat, pendingStat))
}

func TestRemoteManifestErrorIsNotHiddenByCache(t *testing.T) {
	base := filepath.Join(t.TempDir(), "seq-db-test")
	data := append([]byte(remoteManifestMagic), '{')
	require.NoError(t, os.WriteFile(base+consts.RemoteFractionSuffix, data, 0o666))

	r := Remote{BaseFileName: base, info: &frac.Info{IndexOnDisk: 1}}
	loaded, err := r.tryLoadLocal(true)
	require.Error(t, err)
	assert.False(t, loaded)
	assert.Nil(t, r.manifest)
}

func TestTryLoadLocalMissingFile(t *testing.T) {
	r := Remote{BaseFileName: filepath.Join(t.TempDir(), "fraction")}

	loaded, err := r.tryLoadLocal(false)

	require.NoError(t, err)
	require.False(t, loaded)
	assert.Nil(t, r.manifest)
}

func TestNewRemoteLegacyInfoUsesCache(t *testing.T) {
	base := filepath.Join(t.TempDir(), "seq-db-test")
	localInfo := &frac.Info{
		Path:          base,
		BinaryDataVer: config.CurrentFracVersion,
		DocsTotal:     42,
	}
	blockInfo := BlockInfo{Info: localInfo}
	data := blockInfo.Pack(nil)
	require.NoError(t, os.WriteFile(base+consts.RemoteFractionSuffix, data, 0o666))

	cachedInfo := &frac.Info{
		Path:          base,
		BinaryDataVer: config.CurrentFracVersion,
		DocsTotal:     100,
		IndexOnDisk:   4096,
	}

	r := NewRemote(t.Context(), base, nil, nil, nil, cachedInfo, nil, nil)

	assert.Same(t, cachedInfo, r.info)
	assert.Nil(t, r.manifest)
}

func TestNewRemoteZombieUsesManifestKeys(t *testing.T) {
	for _, suffix := range []string{
		consts.RemoteFractionDeletingSuffix,
		consts.RemoteFractionTmpSuffix,
	} {
		t.Run(suffix, func(t *testing.T) {
			base := filepath.Join(t.TempDir(), "seq-db-test")

			manifest := testRemoteManifest(false)
			manifest.Info.Path = base
			manifest.Files[remoteFileDocs] = RemoteFileRef{Key: "custom-docs", Size: 100}
			manifest.Files[remoteFileInfo] = RemoteFileRef{Key: "custom-info", Size: 10}
			manifest.Files[remoteFileTokens] = RemoteFileRef{Key: "custom-tokens", Size: 20}
			manifest.Files[remoteFileOffsets] = RemoteFileRef{Key: "custom-offsets", Size: 30}
			manifest.Files[remoteFileIDs] = RemoteFileRef{Key: "custom-ids", Size: 40}
			manifest.Files[remoteFileLIDs] = RemoteFileRef{Key: "custom-lids", Size: 50}
			require.NoError(t, writeRemoteManifest(base+suffix, manifest))

			r := NewRemoteZombie(t.Context(), base, nil)

			assert.Equal(t, manifest.Info.DocsTotal, r.info.DocsTotal)
			assert.Equal(t, manifest.keys(), r.remoteKeys())
		})
	}
}

func TestNewRemoteZombieChecksAllMarkers(t *testing.T) {
	base := filepath.Join(t.TempDir(), "seq-db-test")
	require.NoError(t, os.WriteFile(base+consts.RemoteFractionDeletingSuffix, nil, 0o666))

	manifest := testRemoteManifest(false)
	manifest.Info.Path = base
	manifest.Files[remoteFileDocs] = RemoteFileRef{Key: "custom-docs", Size: 100}
	manifest.Files[remoteFileInfo] = RemoteFileRef{Key: "custom-info", Size: 10}
	manifest.Files[remoteFileTokens] = RemoteFileRef{Key: "custom-tokens", Size: 20}
	manifest.Files[remoteFileOffsets] = RemoteFileRef{Key: "custom-offsets", Size: 30}
	manifest.Files[remoteFileIDs] = RemoteFileRef{Key: "custom-ids", Size: 40}
	manifest.Files[remoteFileLIDs] = RemoteFileRef{Key: "custom-lids", Size: 50}
	require.NoError(t, writeRemoteManifest(base+consts.RemoteFractionTmpSuffix, manifest))

	r := NewRemoteZombie(t.Context(), base, nil)

	assert.Equal(t, manifest.keys(), r.remoteKeys())
}

func TestNewRemoteZombieWithoutManifestUsesLegacyKeys(t *testing.T) {
	base := filepath.Join(t.TempDir(), "seq-db-test")
	require.NoError(t, os.WriteFile(base+consts.RemoteFractionTmpSuffix, nil, 0o666))

	r := NewRemoteZombie(t.Context(), base, nil)

	assert.Nil(t, r.manifest)
	assert.Equal(t, base, r.info.Path)
	assert.Equal(t, []string{
		filepath.Base(base) + consts.DocsFileSuffix,
		filepath.Base(base) + consts.SdocsFileSuffix,
		filepath.Base(base) + consts.IndexFileSuffix,
		filepath.Base(base) + consts.InfoFileSuffix,
		filepath.Base(base) + consts.TokenFileSuffix,
		filepath.Base(base) + consts.OffsetsFileSuffix,
		filepath.Base(base) + consts.IDFileSuffix,
		filepath.Base(base) + consts.LIDFileSuffix,
	}, r.remoteKeys())
}

func TestOffloadUsesManifestKeys(t *testing.T) {
	manifest := testRemoteManifest(false)
	dir := t.TempDir()

	files := make(map[remoteFileRole]storage.ImmutableFile, len(manifest.Files))
	for role, manifestFile := range manifest.Files {
		path := filepath.Join(dir, "subdir", manifestFile.Key)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, make([]byte, manifestFile.Size), 0o644))

		file, err := os.Open(path)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, file.Close()) })

		files[role] = file
	}

	fraction := &Sealed{
		BaseFileName: filepath.Join(dir, "seq-db-test"),
		info:         manifest.Info,
	}
	uploader := &recordingUploader{}
	require.NoError(t, fraction.offloadFiles(t.Context(), uploader, files))

	wantKeys := manifest.keys()
	slices.Sort(wantKeys)
	uploadedKeys := slices.Clone(uploader.keys)
	slices.Sort(uploadedKeys)
	assert.Equal(t, wantKeys, uploadedKeys)
}

func TestOffloadUploadsSkipMask(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		for _, masked := range []bool{false, true} {
			name := map[bool]string{false: "split", true: "legacy"}[legacy]
			if masked {
				name += "_masked"
			}

			t.Run(name, func(t *testing.T) {
				base := filepath.Join(t.TempDir(), "seq-db-test")

				version := config.CurrentFracVersion
				suffixes := []string{
					consts.SdocsFileSuffix,
					consts.InfoFileSuffix,
					consts.TokenFileSuffix,
					consts.OffsetsFileSuffix,
					consts.IDFileSuffix,
					consts.LIDFileSuffix,
				}
				if legacy {
					version = config.BinaryDataV2
					suffixes = []string{consts.DocsFileSuffix, consts.IndexFileSuffix}
				}
				for i, suffix := range suffixes {
					require.NoError(t, os.WriteFile(base+suffix, make([]byte, i+1), 0o644))
				}

				const skipMaskSize = 7
				info := &frac.Info{
					Path:          base,
					BinaryDataVer: version,
					From:          seq.MillisToMID(1),
					To:            seq.MillisToMID(2),
				}
				if masked {
					info.SkipMasks = map[string]frac.SkipMaskState{"mask": frac.SkipMaskComplete}
					require.NoError(t, os.WriteFile(base+consts.SkipMaskFileSuffix, make([]byte, skipMaskSize), 0o644))
				}

				f := &Sealed{
					initMu:       &sync.RWMutex{},
					BaseFileName: base,
					info:         info,
					docsCache:    cache.NewConcurrentCache[[]byte](nil, nil),
					indexCache:   NewIndexCache(),
				}
				uploader := &recordingUploader{}
				require.NoError(t, f.Offload(t.Context(), uploader))
				f.Release()

				data, err := os.ReadFile(base + consts.RemoteFractionSuffix)
				require.NoError(t, err)
				manifest, err := parseRemoteManifest(data)
				require.NoError(t, err)

				skipMask, hasSkipMask := manifest.fileByRole(remoteFileSkipmask)
				assert.Equal(t, masked, hasSkipMask, "union must be uploaded only for masked fractions")

				wantKeys := manifest.keys()
				slices.Sort(uploader.keys)
				assert.Equal(t, wantKeys, uploader.keys)

				if masked {
					assert.Equal(t, RemoteFileRef{Key: "seq-db-test.skipmask", Size: skipMaskSize}, skipMask)
				}
			})
		}
	}
}

func TestRemoteFileRefs(t *testing.T) {
	m := testRemoteManifest(false)
	m.Files[remoteFileSkipmask] = RemoteFileRef{Key: "custom-skipmask", Size: 77}

	refs, err := (&Remote{manifest: m}).FileRefs()
	require.NoError(t, err)

	assert.Equal(t, map[string]RemoteFileRef{
		consts.SdocsFileSuffix:    {Key: "seq-db-test.sdocs", Size: 100},
		consts.InfoFileSuffix:     {Key: "seq-db-test.info", Size: 10},
		consts.TokenFileSuffix:    {Key: "seq-db-test.tokens", Size: 20},
		consts.OffsetsFileSuffix:  {Key: "seq-db-test.offsets", Size: 30},
		consts.IDFileSuffix:       {Key: "seq-db-test.ids", Size: 40},
		consts.LIDFileSuffix:      {Key: "seq-db-test.lids", Size: 50},
		consts.SkipMaskFileSuffix: {Key: "custom-skipmask", Size: 77},
	}, refs)
}

func TestRemoteKeysOfRetiredVersion(t *testing.T) {
	m := testRemoteManifest(false)
	m.Files[remoteFileSkipmask] = RemoteFileRef{Key: "custom-skipmask", Size: 1}
	m.Files[remoteFileDocs] = RemoteFileRef{Key: "custom-docs", Size: 1}

	base := filepath.Join(t.TempDir(), "seq-db-test")
	r := &Remote{BaseFileName: base, manifest: m}
	assert.Equal(t, m.keys(), r.remoteKeys())

	// The retired marker wins over the manifest: a version rolled back before
	// publication keeps its pending manifest next to the marker.
	require.NoError(t, os.WriteFile(base+consts.RemoteFractionRetiredSuffix, nil, 0o644))

	assert.Equal(t, []string{"seq-db-test.info", "seq-db-test.skipmask"}, r.remoteKeys())
}

func TestRemoteVersionWriter(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "seq-db-produced")

	source := testRemoteManifest(false)
	inherited := make(map[string]RemoteFileRef, len(source.Files))
	for role, file := range source.Files {
		inherited[remoteFileSuffix(role)] = RemoteFileRef{Key: file.Key, Size: file.Size}
	}

	info := &frac.Info{
		Path:          base,
		BinaryDataVer: config.CurrentFracVersion,
		DataID:        "seq-db-source",
		Version:       1,
		SkipMasks:     map[string]frac.SkipMaskState{"mask": frac.SkipMaskComplete},
	}
	blockInfo := BlockInfo{Info: info}
	infoOnDisk := blockInfo.Pack(nil)
	union := make([]byte, 60)
	require.NoError(t, os.WriteFile(base+consts.SkipMaskFileSuffix, union, 0o644))
	require.NoError(t, os.WriteFile(base+consts.InfoFileSuffix, infoOnDisk, 0o644))

	files := map[string]storage.ImmutableFile{}
	for _, suffix := range []string{consts.SkipMaskFileSuffix, consts.InfoFileSuffix} {
		file, err := os.Open(base + suffix)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, file.Close()) })
		files[suffix] = file
	}

	uploader := &recordingUploader{}
	writer, err := NewRemoteVersionWriter(base, info, inherited, files)
	require.NoError(t, err)

	data, err := os.ReadFile(base + consts.RemoteFractionTmpSuffix)
	require.NoError(t, err, "pending marker must be persisted before any upload")
	manifest, err := parseRemoteManifest(data)
	require.NoError(t, err)
	assert.Equal(t, RemoteFileRef{Key: "seq-db-produced.skipmask", Size: int64(len(union))},
		manifest.Files[remoteFileSkipmask])
	assert.Equal(t, RemoteFileRef{Key: "seq-db-produced.info", Size: int64(len(infoOnDisk))},
		manifest.Files[remoteFileInfo])
	for role, file := range source.Files {
		if role == remoteFileInfo {
			continue
		}
		assert.Equal(t, file, manifest.Files[role], "inherited role %q must keep the source object", role)
	}
	assert.Empty(t, uploader.keys)

	require.NoError(t, writer.Upload(t.Context(), uploader, consts.SkipMaskFileSuffix))
	require.NoError(t, writer.Upload(t.Context(), uploader, consts.InfoFileSuffix))
	assert.ElementsMatch(t, []string{"seq-db-produced.skipmask", "seq-db-produced.info"}, uploader.keys,
		"only new files must be uploaded")
	assert.NoFileExists(t, base+consts.RemoteFractionSuffix)

	require.NoError(t, writer.Publish())

	assert.NoFileExists(t, base+consts.RemoteFractionTmpSuffix)
	published, err := LoadRemoteManifest(base)
	require.NoError(t, err)
	assert.Equal(t, manifest.Info, published)

	require.ErrorContains(t, writer.Upload(t.Context(), uploader, consts.DocsFileSuffix), `has no ".docs" file`)
}

func TestRemoteVersionWriterUnknownFile(t *testing.T) {
	base := filepath.Join(t.TempDir(), "seq-db-produced")
	info := testRemoteManifest(false).Info

	_, err := NewRemoteVersionWriter(base, info,
		map[string]RemoteFileRef{".unknown": {Key: "unknown", Size: 1}}, nil,
	)
	require.ErrorContains(t, err, `unknown fraction file ".unknown"`)

	unknownPath := filepath.Join(t.TempDir(), "seq-db-unknown.unknown")
	require.NoError(t, os.WriteFile(unknownPath, nil, 0o644))
	unknownFile, err := os.Open(unknownPath)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, unknownFile.Close()) })

	_, err = NewRemoteVersionWriter(base, info, nil,
		map[string]storage.ImmutableFile{".unknown": unknownFile},
	)
	require.ErrorContains(t, err, `unknown fraction file ".unknown"`)

	assert.NoFileExists(t, base+consts.RemoteFractionTmpSuffix)
}

type recordingUploader struct {
	mu   sync.Mutex
	keys []string
}

func (u *recordingUploader) Upload(_ context.Context, key string, _ storage.ImmutableFile) error {
	u.mu.Lock()
	u.keys = append(u.keys, key)
	u.mu.Unlock()

	return nil
}
