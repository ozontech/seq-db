package fracmanager

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/sealed"
)

func TestFracManifestStage(t *testing.T) {
	tests := []struct {
		name  string
		files []string
		want  fracStage
	}{
		{
			name: "empty",
		},
		{
			name:  "active",
			files: []string{consts.WalFileSuffix, consts.DocsFileSuffix},
			want:  fracStageActive,
		},
		{
			name:  "sealed",
			files: []string{consts.SdocsFileSuffix, consts.InfoFileSuffix, consts.TokenFileSuffix, consts.OffsetsFileSuffix, consts.IDFileSuffix, consts.LIDFileSuffix},
			want:  fracStageSealed,
		},
		{
			name:  "sealed legacy",
			files: []string{consts.SdocsFileSuffix, consts.IndexFileSuffix},
			want:  fracStageSealed,
		},
		{
			name:  "sealed with skipmask",
			files: []string{consts.SdocsFileSuffix, consts.InfoFileSuffix, consts.TokenFileSuffix, consts.OffsetsFileSuffix, consts.IDFileSuffix, consts.LIDFileSuffix, consts.SkipMaskFileSuffix},
			want:  fracStageSealed,
		},
		{
			name:  "sealed legacy with skipmask",
			files: []string{consts.SdocsFileSuffix, consts.IndexFileSuffix, consts.SkipMaskFileSuffix},
			want:  fracStageSealed,
		},
		{
			name:  "sealed with leftover skipmask tmp file",
			files: []string{consts.SdocsFileSuffix, consts.InfoFileSuffix, consts.TokenFileSuffix, consts.OffsetsFileSuffix, consts.IDFileSuffix, consts.LIDFileSuffix, consts.SkipMaskTmpFileSuffix},
			want:  fracStageSealed,
		},
		{
			name:  "remote",
			files: []string{consts.RemoteFractionSuffix},
			want:  fracStageRemote,
		},
		{
			// Offloading interrupted, local files are intact: offloading is retried.
			name:  "offload intent with local files",
			files: []string{consts.RemoteFractionTmpSuffix, consts.SdocsFileSuffix, consts.InfoFileSuffix, consts.TokenFileSuffix, consts.OffsetsFileSuffix, consts.IDFileSuffix, consts.LIDFileSuffix},
			want:  fracStageSealed,
		},
		{
			// Offloading interrupted, local files are gone: remote zombie.
			name:  "offload intent without local files",
			files: []string{consts.RemoteFractionTmpSuffix},
			want:  fracStageZombieRemote,
		},
		{
			name:  "offload intent with docs renamed",
			files: []string{consts.RemoteFractionTmpSuffix, consts.SdocsDelFileSuffix, consts.InfoFileSuffix, consts.TokenFileSuffix, consts.OffsetsFileSuffix, consts.IDFileSuffix, consts.LIDFileSuffix},
			want:  fracStageZombieRemote,
		},
		{
			name:  "offload intent with docs renamed legacy",
			files: []string{consts.RemoteFractionTmpSuffix, consts.DocsDelFileSuffix, consts.IndexFileSuffix},
			want:  fracStageZombieRemote,
		},
		{
			name:  "offload intent with partial index",
			files: []string{consts.RemoteFractionTmpSuffix, consts.SdocsFileSuffix, consts.TokenFileSuffix, consts.OffsetsFileSuffix, consts.IDFileSuffix, consts.LIDFileSuffix},
			want:  fracStageZombieRemote,
		},
		{
			// Local files are gone but deletion was interrupted.
			name:  "deleting marker",
			files: []string{consts.RemoteFractionDeletingSuffix},
			want:  fracStageZombieRemote,
		},
		{
			// Partially deleted: deletion markers rename data files before removal.
			name:  "zombie",
			files: []string{consts.DocsDelFileSuffix},
			want:  fracStageZombie,
		},
		{
			name:  "unknown",
			files: []string{consts.InfoFileSuffix},
			want:  fracStageUnknown,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := &fracManifest{basePath: "seq-db-xxx"}
			for _, ext := range tt.files {
				require.NoError(t, m.AddExtension(ext))
			}
			assert.Equal(t, tt.want, m.Stage())
		})
	}
}

func TestReplacementRecovery(t *testing.T) {
	tests := []struct {
		name           string
		outputFiles    []string
		plan           string
		legacyPlan     bool
		want           []string
		droppedSources []string
	}{
		{
			name:        "ready output",
			outputFiles: replacementRecoverySealedFiles,
			plan:        "valid",
			want:        []string{"output"},
		},
		{
			name:        "ready output with legacy plan",
			outputFiles: replacementRecoverySealedFiles,
			plan:        "valid",
			legacyPlan:  true,
			want:        []string{"output"},
		},
		{
			name:        "partial output",
			outputFiles: []string{consts.InfoFileSuffix},
			plan:        "valid",
			want:        []string{"source-a", "source-b"},
		},
		{
			name:        "corrupt plan",
			outputFiles: replacementRecoverySealedFiles,
			plan:        "corrupt",
			want:        []string{"source-a", "source-b"},
		},
		{
			name: "plan only",
			plan: "valid",
			want: []string{"source-a", "source-b"},
		},
		{
			name:        "temporary plan",
			outputFiles: replacementRecoverySealedFiles,
			plan:        "temporary",
			want:        []string{"output", "source-a", "source-b"},
		},
		{
			name:           "ready output with dropped participants",
			outputFiles:    replacementRecoverySealedFiles,
			plan:           "valid",
			want:           []string{"output"},
			droppedSources: []string{"source-a", "source-b"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			sources := []string{"source-a", "source-b"}
			for _, id := range sources {
				if slices.Contains(tt.droppedSources, id) {
					continue
				}
				base := filepath.Join(dir, fileBasePattern+id)
				writeReplacementRecoveryFiles(t, base, replacementRecoverySealedFiles)
			}

			outputBase := filepath.Join(dir, fileBasePattern+"output")
			writeReplacementRecoveryFiles(t, outputBase, tt.outputFiles)

			switch tt.plan {
			case "valid":
				require.NoError(t, writeReplacementPlan(outputBase, []string{
					fileBasePattern + "source-a",
					fileBasePattern + "source-b",
				}))
				if tt.legacyPlan {
					require.NoError(t, os.Rename(
						outputBase+consts.ReplacementPlan,
						outputBase+consts.LegacyCompactionPlan,
					))
				}
			case "corrupt":
				require.NoError(t, os.WriteFile(outputBase+consts.ReplacementPlan, []byte("{"), defaultFilePermission))
			case "temporary":
				require.NoError(t, os.WriteFile(outputBase+consts.ReplacementPlanTmp, []byte("{}"), defaultFilePermission))
			}

			files, err := filepath.Glob(filepath.Join(dir, fileBasePattern+"*"))
			require.NoError(t, err)
			files, err = migrateReplacementPlans(files)
			require.NoError(t, err)
			manifests, err := analyzeFiles(files)
			require.NoError(t, err)

			got := make([]string, len(manifests))
			for i, m := range manifests {
				got[i] = filepath.Base(m.basePath)
			}
			want := make([]string, len(tt.want))
			for i, id := range tt.want {
				want[i] = fileBasePattern + id
			}
			require.ElementsMatch(t, want, got)

			wantSet := make(map[string]struct{}, len(tt.want))
			for _, id := range tt.want {
				wantSet[id] = struct{}{}
			}

			for _, id := range sources {
				base := filepath.Join(dir, fileBasePattern+id)
				if slices.Contains(tt.droppedSources, id) {
					requireReplacementRecoveryFilesAbsent(t, base)
					continue
				}
				if _, ok := wantSet[id]; ok {
					require.FileExists(t, base+consts.DocsFileSuffix)
				} else {
					requireReplacementRecoveryFilesAbsent(t, base)
				}
			}

			if _, ok := wantSet["output"]; ok {
				require.FileExists(t, outputBase+consts.DocsFileSuffix)
			} else {
				requireReplacementRecoveryFilesAbsent(t, outputBase)
			}
			require.NoFileExists(t, outputBase+consts.ReplacementPlan)
			require.NoFileExists(t, outputBase+consts.ReplacementPlanTmp)
		})
	}
}

var replacementRecoverySealedFiles = []string{
	consts.DocsFileSuffix,
	consts.InfoFileSuffix,
	consts.TokenFileSuffix,
	consts.OffsetsFileSuffix,
	consts.IDFileSuffix,
	consts.LIDFileSuffix,
}

var replacementRecoveryAllFiles = []string{
	consts.DocsFileSuffix,
	consts.InfoFileSuffix,
	consts.TokenFileSuffix,
	consts.OffsetsFileSuffix,
	consts.IDFileSuffix,
	consts.LIDFileSuffix,
	consts.SkipMaskFileSuffix,
	consts.SkipMaskTmpFileSuffix,
	consts.ReplacementPlan,
	consts.ReplacementPlanTmp,
}

func writeReplacementRecoveryFiles(t *testing.T, base string, suffixes []string) {
	t.Helper()
	for _, suffix := range suffixes {
		var content []byte
		if suffix == consts.InfoFileSuffix {
			bi := sealed.BlockInfo{Info: &frac.Info{Path: base}}
			content = bi.Pack(nil)
		}
		require.NoError(t, os.WriteFile(base+suffix, content, defaultFilePermission))
	}
}

func requireReplacementRecoveryFilesAbsent(t *testing.T, base string) {
	t.Helper()
	for _, suffix := range replacementRecoveryAllFiles {
		require.NoFileExists(t, base+suffix)
	}
}

func TestReplacementRecoveryCorruptReadyOutput(t *testing.T) {
	dir := t.TempDir()

	for _, id := range []string{"source-a", "source-b"} {
		writeReplacementRecoveryFiles(t, filepath.Join(dir, fileBasePattern+id), replacementRecoverySealedFiles)
	}

	outputBase := filepath.Join(dir, fileBasePattern+"output")
	writeReplacementRecoveryFiles(t, outputBase, replacementRecoverySealedFiles)
	require.NoError(t, writeReplacementPlan(outputBase, []string{
		fileBasePattern + "source-a",
		fileBasePattern + "source-b",
	}))
	require.NoError(t, os.WriteFile(outputBase+consts.InfoFileSuffix, []byte("garbage"), defaultFilePermission))

	manifests, err := analyzeFiles(mustGlob(t, filepath.Join(dir, fileBasePattern+"*")))
	require.NoError(t, err)

	got := make([]string, 0, len(manifests))
	for _, m := range manifests {
		got = append(got, filepath.Base(m.basePath))
	}
	require.ElementsMatch(t, []string{
		fileBasePattern + "source-a",
		fileBasePattern + "source-b",
	}, got)

	require.NoFileExists(t, outputBase+consts.DocsFileSuffix)
	require.FileExists(t, filepath.Join(dir, fileBasePattern+"source-a")+consts.DocsFileSuffix)
	require.FileExists(t, filepath.Join(dir, fileBasePattern+"source-b")+consts.DocsFileSuffix)
}

func TestReplacementRecoveryCorruptReadyMissingSource(t *testing.T) {
	dir := t.TempDir()

	writeReplacementRecoveryFiles(t, filepath.Join(dir, fileBasePattern+"source-a"), replacementRecoverySealedFiles)

	outputBase := filepath.Join(dir, fileBasePattern+"output")
	writeReplacementRecoveryFiles(t, outputBase, replacementRecoverySealedFiles)
	require.NoError(t, writeReplacementPlan(outputBase, []string{
		fileBasePattern + "source-a",
		fileBasePattern + "source-b",
	}))
	require.NoError(t, os.WriteFile(outputBase+consts.InfoFileSuffix, []byte("garbage"), defaultFilePermission))

	_, err := analyzeFiles(mustGlob(t, filepath.Join(dir, fileBasePattern+"*")))
	require.Error(t, err)
	require.ErrorContains(t, err, "source-b")

	require.FileExists(t, outputBase+consts.DocsFileSuffix)
	require.FileExists(t, filepath.Join(dir, fileBasePattern+"source-a")+consts.DocsFileSuffix)
}

func TestSkipMaskTmpFileRemovedOnLoad(t *testing.T) {
	dir := t.TempDir()

	base := filepath.Join(dir, fileBasePattern+"sealed")
	writeReplacementRecoveryFiles(t, base, replacementRecoverySealedFiles)
	require.NoError(t, os.WriteFile(base+consts.SkipMaskTmpFileSuffix, nil, defaultFilePermission))

	manifests, err := analyzeFiles(mustGlob(t, filepath.Join(dir, fileBasePattern+"*")))
	require.NoError(t, err)
	require.Len(t, manifests, 1)
	require.Equal(t, fracStageSealed, manifests[0].Stage())
	require.NoFileExists(t, base+consts.SkipMaskTmpFileSuffix)
}

func TestCleanupRemoteFracRemovesLocalSkipMask(t *testing.T) {
	base := filepath.Join(t.TempDir(), fileBasePattern+"remote")

	for _, suffix := range []string{consts.RemoteFractionSuffix, consts.SkipMaskFileSuffix} {
		require.NoError(t, os.WriteFile(base+suffix, nil, defaultFilePermission))
	}

	manifests, err := analyzeFiles([]string{
		base + consts.RemoteFractionSuffix,
		base + consts.SkipMaskFileSuffix,
	})
	require.NoError(t, err)
	require.Len(t, manifests, 1)
	require.Equal(t, fracStageRemote, manifests[0].Stage())

	cleanupFrac(manifests[0])

	require.FileExists(t, base+consts.RemoteFractionSuffix)
	require.NoFileExists(t, base+consts.SkipMaskFileSuffix, "local union must be dropped: remote fraction reads it from remote storage")
}

func TestRemoteReplacementRecovery(t *testing.T) {
	const remoteManifest = `SEQR{"version":1,"info":{"name":"seq-db-source"},` +
		`"files":{"docs":{"key":"seq-db-source.docs","size":1},"index":{"key":"seq-db-source.index","size":1}}}`

	tests := []struct {
		name    string
		output  []string // suffixes of the produced fraction remote markers
		corrupt bool     // produced remote manifest or marker is unreadable
		plan    string   // "", "valid" or "corrupt"
		source  string   // suffix of the source remote marker before the recovery
		loaded  []string // base names of the fractions left for loading
		retired []string // base names of the versions left for the remote cleaner
		kept    []string // suffixes of the produced fraction left on disk besides the retired marker
		marker  string   // suffix of the source remote marker after the recovery
	}{
		{
			name:   "plan_only",
			plan:   "valid",
			source: consts.RemoteFractionSuffix,
			loaded: []string{"seq-db-source"},
			marker: consts.RemoteFractionSuffix,
		},
		{
			name:    "pending_manifest",
			output:  []string{consts.RemoteFractionTmpSuffix},
			plan:    "valid",
			source:  consts.RemoteFractionSuffix,
			loaded:  []string{"seq-db-source"},
			retired: []string{"seq-db-produced"},
			marker:  consts.RemoteFractionSuffix,
		},
		{
			name:    "published",
			output:  []string{consts.RemoteFractionSuffix},
			plan:    "valid",
			source:  consts.RemoteFractionSuffix,
			loaded:  []string{"seq-db-produced"},
			retired: []string{"seq-db-source"},
			kept:    []string{consts.RemoteFractionSuffix},
			marker:  consts.RemoteFractionRetiredSuffix,
		},
		{
			name:    "published_retired_source",
			output:  []string{consts.RemoteFractionSuffix},
			plan:    "valid",
			source:  consts.RemoteFractionRetiredSuffix,
			loaded:  []string{"seq-db-produced"},
			retired: []string{"seq-db-source"},
			kept:    []string{consts.RemoteFractionSuffix},
			marker:  consts.RemoteFractionRetiredSuffix,
		},
		{
			// The source predates remote manifests and has no local file: there
			// is nothing to mark, the version leaves no trace on disk.
			name:   "published_source_without_local_files",
			output: []string{consts.RemoteFractionSuffix},
			plan:   "valid",
			loaded: []string{"seq-db-produced"},
			kept:   []string{consts.RemoteFractionSuffix},
		},
		{
			// The published output is being deleted as a whole fraction.
			name:    "deleting_output",
			output:  []string{consts.RemoteFractionDeletingSuffix},
			plan:    "valid",
			source:  consts.RemoteFractionSuffix,
			loaded:  []string{"seq-db-produced"},
			retired: []string{"seq-db-source"},
			kept:    []string{consts.RemoteFractionDeletingSuffix},
			marker:  consts.RemoteFractionRetiredSuffix,
		},
		{
			name:   "deleting_output_without_source",
			output: []string{consts.RemoteFractionDeletingSuffix},
			plan:   "valid",
			loaded: []string{"seq-db-produced"},
			kept:   []string{consts.RemoteFractionDeletingSuffix},
		},
		{
			// The rollback was interrupted after the version had been marked,
			// but before its plan was removed.
			name:    "rolled_back_with_plan",
			output:  []string{consts.RemoteFractionRetiredSuffix},
			plan:    "valid",
			source:  consts.RemoteFractionSuffix,
			loaded:  []string{"seq-db-source"},
			retired: []string{"seq-db-produced"},
			marker:  consts.RemoteFractionSuffix,
		},
		{
			name:    "rolled_back_with_plan_and_pending_manifest",
			output:  []string{consts.RemoteFractionTmpSuffix, consts.RemoteFractionRetiredSuffix},
			plan:    "valid",
			source:  consts.RemoteFractionSuffix,
			loaded:  []string{"seq-db-source"},
			retired: []string{"seq-db-produced"},
			marker:  consts.RemoteFractionSuffix,
		},
		{
			name:    "corrupt_manifest",
			output:  []string{consts.RemoteFractionSuffix},
			corrupt: true,
			plan:    "valid",
			source:  consts.RemoteFractionSuffix,
			loaded:  []string{"seq-db-source"},
			retired: []string{"seq-db-produced"},
			marker:  consts.RemoteFractionSuffix,
		},
		{
			name:    "corrupt_plan",
			output:  []string{consts.RemoteFractionSuffix},
			plan:    "corrupt",
			source:  consts.RemoteFractionSuffix,
			loaded:  []string{"seq-db-source"},
			retired: []string{"seq-db-produced"},
			marker:  consts.RemoteFractionSuffix,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			source := filepath.Join(dir, "seq-db-source")
			produced := filepath.Join(dir, "seq-db-produced")

			files := make([]string, 0, 4)
			if tt.source != "" {
				require.NoError(t, os.WriteFile(source+tt.source, []byte(remoteManifest), defaultFilePermission))
				files = append(files, source+tt.source)

				require.NoError(t, os.WriteFile(source+consts.TokenFileSuffix, []byte("x"), defaultFilePermission))
				files = append(files, source+consts.TokenFileSuffix)
			}
			if tt.plan != "" {
				plan := `{"participants":["seq-db-source"]}`
				if tt.plan == "corrupt" {
					plan = "{"
				}
				require.NoError(t, os.WriteFile(produced+consts.ReplacementPlan, []byte(plan), defaultFilePermission))
				files = append(files, produced+consts.ReplacementPlan)
			}
			for _, suffix := range tt.output {
				data := []byte(remoteManifest)
				if tt.corrupt {
					data = []byte("SEQR{")
				}
				require.NoError(t, os.WriteFile(produced+suffix, data, defaultFilePermission))
				files = append(files, produced+suffix)
			}

			manifests, err := analyzeFiles(files)
			require.NoError(t, err)

			var loaded, retired []string
			for _, m := range manifests {
				name := filepath.Base(m.basePath)
				if m.Stage() == fracStageRetiredRemote {
					retired = append(retired, name)
					continue
				}
				loaded = append(loaded, name)
			}
			slices.Sort(loaded)
			require.Equal(t, tt.loaded, loaded)
			require.Equal(t, tt.retired, retired)

			// The plan is resolved: the retired markers alone keep their versions from being loaded.
			require.NoFileExists(t, produced+consts.ReplacementPlan)

			var producedFiles []string
			for _, f := range mustGlob(t, produced+"*") {
				producedFiles = append(producedFiles, strings.TrimPrefix(f, produced))
			}
			want := append([]string(nil), tt.kept...)
			if slices.Contains(tt.retired, "seq-db-produced") {
				// The version is not loaded: its local files are dropped, only
				// the marker stays until the cleaner deletes the objects.
				want = append(want, consts.RemoteFractionRetiredSuffix)
			}
			require.ElementsMatch(t, want, producedFiles)

			for _, suffix := range []string{
				consts.RemoteFractionSuffix, consts.RemoteFractionTmpSuffix,
				consts.RemoteFractionDeletingSuffix, consts.RemoteFractionRetiredSuffix,
				consts.TokenFileSuffix,
			} {
				if suffix == tt.marker {
					require.FileExists(t, source+suffix, "recovery must leave the source %s marker", suffix)
				} else {
					require.NoFileExists(t, source+suffix, "recovery must not leave the source %s marker", suffix)
				}
			}
		})
	}
}

func mustGlob(t *testing.T, pattern string) []string {
	t.Helper()

	files, err := filepath.Glob(pattern)
	require.NoError(t, err)
	return files
}
