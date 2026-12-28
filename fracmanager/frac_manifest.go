package fracmanager

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/util"
)

// fracManifest represents a manifest of fraction files
// Contains information about the presence of various file types for a specific fraction
type fracManifest struct {
	basePath  string // base path to fraction files (without extension)
	hasDocs   bool   // presence of main documents file
	hasWal    bool   // presence of WAL with meta
	hasIndex  bool   // presence of index file
	hasSdocs  bool   // presence of sorted documents
	hasRemote bool   // presence of remote fraction (legacy)

	// Presence of ._remote (case when offloading was interrupted)
	hasRemoteTmp bool

	// Presence of .remote.del (case when remote deletion was interrupted)
	hasRemoteDeleting bool

	// Presence of .remote.retired (case when a replaced fraction version is not removed yet)
	hasRemoteRetired bool

	hasSkipMask bool

	// Split index file flags
	hasInfo    bool
	hasToken   bool
	hasOffsets bool
	hasID      bool
	hasLID     bool

	// Deletion marker file flags
	hasDocsDel  bool // documents deletion marker
	hasSdocsDel bool // sorted documents deletion marker
	hasIndexDel bool // index deletion marker

	hasReplacementPlan bool
}

// hasAllIndexFiles reports whether all 5 split index files are present.
func (m *fracManifest) hasAllIndexFiles() bool {
	return (m.hasInfo && m.hasToken && m.hasOffsets && m.hasID && m.hasLID) || m.hasIndex
}

func (m *fracManifest) hasDocsFile() bool {
	return m.hasSdocs || m.hasDocs
}

func (m *fracManifest) hasRemoteFile() bool {
	return m.hasRemote
}

// AddExtension adds information about a file with the specified extension
// Called during filesystem analysis to build a complete picture of fraction files
func (m *fracManifest) AddExtension(ext string) error {
	switch ext {
	case consts.DocsFileSuffix:
		m.hasDocs = true
	case consts.WalFileSuffix:
		m.hasWal = true
	case consts.SdocsFileSuffix:
		m.hasSdocs = true
	case consts.IndexFileSuffix:
		m.hasIndex = true
	case consts.RemoteFractionSuffix:
		m.hasRemote = true

	case consts.InfoFileSuffix:
		m.hasInfo = true
	case consts.TokenFileSuffix:
		m.hasToken = true
	case consts.OffsetsFileSuffix:
		m.hasOffsets = true
	case consts.IDFileSuffix:
		m.hasID = true
	case consts.LIDFileSuffix:
		m.hasLID = true

	case consts.DocsDelFileSuffix:
		m.hasDocsDel = true
	case consts.SdocsDelFileSuffix:
		m.hasSdocsDel = true
	case consts.IndexDelFileSuffix:
		m.hasIndexDel = true

	case consts.SkipMaskFileSuffix:
		m.hasSkipMask = true

	case consts.ReplacementPlan:
		m.hasReplacementPlan = true

	case consts.RemoteFractionTmpSuffix:
		m.hasRemoteTmp = true

	case consts.RemoteFractionDeletingSuffix:
		m.hasRemoteDeleting = true

	case consts.RemoteFractionRetiredSuffix:
		m.hasRemoteRetired = true

	case consts.IndexTmpFileSuffix, consts.InfoTmpFileSuffix,
		consts.TokenTmpFileSuffix, consts.OffsetsTmpFileSuffix,
		consts.IDTmpFileSuffix, consts.LIDTmpFileSuffix,
		consts.DocsTmpFileSuffix, consts.SdocsTmpFileSuffix,
		consts.SkipMaskTmpFileSuffix,
		consts.ReplacementPlanTmp:

		// Just handle temporary files (which were not commited).
		// We will just drop them in all possible cases.

	default:
		return fmt.Errorf("unknown fraction file type %s", ext)
	}
	return nil
}

// fracStage represents the lifecycle stage of a fraction
// Used to determine fraction state and corresponding cleanup operations
type fracStage int

const (
	fracStageUnknown       fracStage = iota // unknown state - requires analysis
	fracStageActive                         // active fraction - accepts new data
	fracStageSealed                         // sealed fraction - read-only
	fracStageRemote                         // remote fraction - data stored in external storage
	fracStageZombie                         // partially deleted fraction - requires cleanup
	fracStageZombieRemote                   // remote deletion was interrupted -- requires cleanup
	fracStageRetiredRemote                  // replaced version - requires cleanup of its own objects
)

// Stage determines the current stage of the fraction based on file presence
// Key method for making fraction management decisions
func (m *fracManifest) Stage() fracStage {
	if m.hasRemoteRetired {
		return fracStageRetiredRemote
	}
	if m.hasRemoteDeleting {
		return fracStageZombieRemote
	}
	if m.hasRemoteFile() {
		return fracStageRemote
	}
	if m.hasAllIndexFiles() && m.hasDocsFile() {
		return fracStageSealed
	}
	if m.hasWal && m.hasDocs {
		return fracStageActive
	}
	if m.hasRemoteTmp {
		// Offloading intent marker without commit: if local data files are
		// gone too, the fraction is a remote zombie - its partial files in
		// remote storage can never be overwritten and must be cleaned there.
		// Otherwise local files are intact and offloading will be retried.
		if !(m.hasDocsFile() && m.hasAllIndexFiles()) {
			return fracStageZombieRemote
		}
	}
	if m.hasDocsDel || m.hasSdocsDel || m.hasIndexDel {
		return fracStageZombie
	}
	return fracStageUnknown
}

func removeDocs(m *fracManifest) {
	if m.hasDocs {
		util.RemoveFile(m.basePath + consts.DocsFileSuffix)
		m.hasDocs = false
	}
}

func removeSdocs(m *fracManifest) {
	if m.hasSdocs {
		util.RemoveFile(m.basePath + consts.SdocsFileSuffix)
		m.hasSdocs = false
	}
}

func removeSkipMask(m *fracManifest) {
	if m.hasSkipMask {
		util.RemoveFile(m.basePath + consts.SkipMaskFileSuffix)
		m.hasSkipMask = false
	}
}

func removeWal(m *fracManifest) {
	if m.hasWal {
		util.RemoveFile(m.basePath + consts.WalFileSuffix)
		m.hasWal = false
	}
}

func removeReplacementPlan(m *fracManifest) {
	util.RemoveFile(m.basePath + consts.ReplacementPlan)
	util.RemoveFile(m.basePath + consts.ReplacementPlanTmp)
	m.hasReplacementPlan = false
}

var indexDataFileSuffixes = []string{
	consts.TokenFileSuffix,
	consts.OffsetsFileSuffix,
	consts.IDFileSuffix,
	consts.LIDFileSuffix,
	consts.IndexFileSuffix,
}

var indexFileSuffixes = slices.Concat([]string{consts.InfoFileSuffix}, indexDataFileSuffixes)

func removeIndexFiles(m *fracManifest) {
	for _, suffix := range indexFileSuffixes {
		util.RemoveFile(m.basePath + suffix)
	}
	m.hasInfo = false
	m.hasToken = false
	m.hasOffsets = false
	m.hasID = false
	m.hasLID = false
	m.hasIndex = false
}

func removeSdocsDel(m *fracManifest) {
	if m.hasSdocsDel {
		util.RemoveFile(m.basePath + consts.SdocsDelFileSuffix)
		m.hasSdocsDel = false
	}
}

func removeDocsDel(m *fracManifest) {
	if m.hasDocsDel {
		util.RemoveFile(m.basePath + consts.DocsDelFileSuffix)
		m.hasDocsDel = false
	}
}

func removeIndexTmp(m *fracManifest) {
	for _, suffix := range []string{
		consts.IndexTmpFileSuffix,
		consts.InfoTmpFileSuffix,
		consts.TokenTmpFileSuffix,
		consts.OffsetsTmpFileSuffix,
		consts.IDTmpFileSuffix,
		consts.LIDTmpFileSuffix,
		consts.SkipMaskTmpFileSuffix,
	} {
		util.RemoveFile(m.basePath + suffix)
	}
}

func removeSdocsTmp(m *fracManifest) {
	util.RemoveFile(m.basePath + consts.SdocsTmpFileSuffix)
}

func removeDocsTmp(m *fracManifest) {
	util.RemoveFile(m.basePath + consts.DocsTmpFileSuffix)
}

// analyzeFiles analyzes fraction files and groups them by fraction ID
// Creates manifests that represent the complete state of each fraction.
func analyzeFiles(files []string) ([]*fracManifest, error) {
	ids := make([]string, 0, len(files))
	manifests := make(map[string]*fracManifest)

	for _, file := range files {
		basePath, ext, id, err := parseFilePath(file)
		if err != nil {
			return nil, err
		}

		manifest, exists := manifests[id]
		if !exists {
			manifest = &fracManifest{basePath: basePath}
			manifests[id] = manifest
			ids = append(ids, id)
		}

		if err := manifest.AddExtension(ext); err != nil {
			return nil, err
		}
	}

	sort.Strings(ids)
	return filterValid(ids, manifests)
}

// filterValid filters valid fractions and handles invalid ones
// Removes partially deleted and unknown fractions.
// Remote zombies (interrupted offloading, no local files) are passed
// through: the loader registers them for remote deletion.
func filterValid(ids []string, manifests map[string]*fracManifest) ([]*fracManifest, error) {
	// We need to drop stale (replaced) fractions first.
	ids, err := dropReplaced(ids, manifests)
	if err != nil {
		return nil, err
	}

	validated := make([]*fracManifest, 0, len(manifests))

	for _, id := range ids {
		manifest := manifests[id]
		if manifest == nil {
			return nil, errors.New("inconsistent fraction file analysis")
		}

		switch manifest.Stage() {
		case fracStageUnknown:
			// Processing partially replaced fraction.
			if manifest.hasReplacementPlan {
				logger.Warn(
					"dropping partially replaced fraction",
					zap.String("base_path", manifest.basePath),
				)
				removeAllFiles(manifest.basePath)
				continue
			}

			logger.Error("unknown fraction stage", zap.Object("manifest", manifest))
			fractionLoadErrors.Inc()
			removeAllFiles(manifest.basePath)
			continue

		case fracStageZombie:
			logger.Warn("cleaning up partially deleted fraction files", zap.String("base_path", manifest.basePath))
			removeAllFiles(manifest.basePath)
			continue

		case fracStageZombieRemote:
			removeAllExceptRemoteTmp(manifest.basePath)
		}

		cleanupFrac(manifest)
		validated = append(validated, manifest)
	}

	return validated, nil
}

func hasRemoteFiles(m *fracManifest) bool {
	return m.hasRemote || m.hasRemoteTmp || m.hasRemoteDeleting || m.hasRemoteRetired
}

func dropReplaced(ids []string, manifests map[string]*fracManifest) ([]string, error) {
	plans, err := readReplacementPlans(manifests)
	if err != nil {
		return nil, err
	}

	filtered := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		filtered[id] = struct{}{}
	}

	for id, plan := range plans {
		m := manifests[id]

		if hasRemoteFiles(m) {
			if err := dropRemoteReplaced(m, plan, manifests); err != nil {
				return nil, err
			}
			continue
		}

		if plan == nil {
			// Corrupt plan: drop the output and keep the sources.
			removeAllFiles(m.basePath)
			delete(filtered, id)
			continue
		}

		if m.Stage() != fracStageSealed {
			// Incomplete output: produced artifacts are dropped later
			// during stage cleanup, sources are kept.
			continue
		}

		if _, err := readFractionInfo(m.basePath); err != nil {
			if err := canRollback(plan, manifests); err != nil {
				return nil, err
			}

			logger.Warn(
				"rolling back corrupt replacement output",
				zap.Error(err),
				zap.String("base_path", m.basePath),
			)
			removeAllFiles(m.basePath)
			delete(filtered, id)
			continue
		}

		for _, pname := range plan.Participants {
			pid := strings.TrimPrefix(pname, fileBasePattern)

			pm := manifests[pid]
			if pm == nil {
				// It is possible that replacement participants
				// were dropped but the plan itself was not deleted.
				continue
			}

			logger.Warn(
				"dropping fraction: it was merged into another one",
				zap.String("merged_base_path", m.basePath),
				zap.String("participant_base_path", pm.basePath),
			)

			delete(filtered, pid)
			removeAllFiles(pm.basePath)
		}
	}

	return slices.Collect(maps.Keys(filtered)), nil
}

func dropRemoteReplaced(m *fracManifest, plan *replacementPlan, manifests map[string]*fracManifest) error {
	published := plan != nil && (m.hasRemote || m.hasRemoteDeleting)
	if published && m.hasRemote {
		if _, err := sealed.LoadRemoteManifest(m.basePath); err != nil {
			published = false
		}
	}

	if published {
		for _, pname := range plan.Participants {
			pm := manifests[strings.TrimPrefix(pname, fileBasePattern)]
			if pm == nil {
				continue
			}

			logger.Warn(
				"retiring replaced remote fraction",
				zap.String("merged_base_path", m.basePath),
				zap.String("participant_base_path", pm.basePath),
			)

			if err := retireRemoteVersion(pm.basePath); err != nil {
				return fmt.Errorf("retire replaced remote fraction: %w", err)
			}
			pm.hasRemoteRetired = true
		}
	} else {
		logger.Warn(
			"rolling back incomplete remote replacement output",
			zap.String("base_path", m.basePath),
		)

		if err := retireRemoteVersion(m.basePath); err != nil {
			return fmt.Errorf("roll back remote replacement output: %w", err)
		}
		m.hasRemoteRetired = true
	}

	removeReplacementPlanFiles(m.basePath)

	return nil
}

func markRemoteVersionRetired(basePath string) error {
	marker := basePath + consts.RemoteFractionRetiredSuffix
	err := util.DurableRenameFile(basePath+consts.RemoteFractionSuffix, marker)
	if errors.Is(err, os.ErrNotExist) {
		err = util.DurableTouchFile(marker)
	}
	if err != nil {
		return err
	}

	util.RemoveFile(basePath + consts.RemoteFractionTmpSuffix)

	return nil
}

func readReplacementPlans(manifests map[string]*fracManifest) (map[string]*replacementPlan, error) {
	// nil plan marks a fraction with an undecodable plan:
	// its output must be dropped and sources kept.
	plans := make(map[string]*replacementPlan)

	for _, m := range manifests {
		if !m.hasReplacementPlan {
			continue
		}

		data, err := os.ReadFile(m.basePath + consts.ReplacementPlan)
		if err != nil {
			return nil, fmt.Errorf("read replacement plan: %w", err)
		}

		var plan replacementPlan
		if err := json.Unmarshal(data, &plan); err != nil {
			logger.Warn(
				"dropping possibly correctly replaced fraction: cannot decode replacement plan",
				zap.Error(err),
				zap.String("base_path", m.basePath),
			)
			plans[fractionID(m.basePath)] = nil
			continue
		}

		plans[fractionID(m.basePath)] = &plan
	}

	return plans, nil
}

func canRollback(plan *replacementPlan, manifests map[string]*fracManifest) error {
	for _, pname := range plan.Participants {
		pid := strings.TrimPrefix(pname, fileBasePattern)
		if _, ok := manifests[pid]; !ok {
			return fmt.Errorf(
				"replacement source %q is missing, refusing to roll back corrupt output",
				pname,
			)
		}
	}
	return nil
}

func readFractionInfo(basePath string) (*frac.Info, error) {
	data, err := os.ReadFile(basePath + consts.InfoFileSuffix)
	if err != nil {
		return nil, err
	}

	var bi sealed.BlockInfo
	if err := bi.Unpack(data); err != nil {
		return nil, err
	}
	return bi.Info, nil
}

// cleanupFrac performs cleanup of unnecessary files depending on fraction stage
// Called after stage determination to optimize storage
func cleanupFrac(m *fracManifest) {
	switch m.Stage() {
	case fracStageRemote:
		cleanupRemoteFrac(m)
	case fracStageSealed:
		cleanupSealedFrac(m)
	case fracStageActive:
		removeSdocs(m)
	}
	cleanupTemporary(m) // always clean up temporary files
}

// cleanupRemoteFrac cleans files for remote fractions
// Removes local file copies since data is stored remotely
func cleanupRemoteFrac(m *fracManifest) {
	removeWal(m)
	removeDocs(m)
	removeSdocs(m)
	removeIndexFiles(m)
	removeSkipMask(m)
}

// cleanupSealedFrac cleans files for sealed fractions
// Removes redundant files after finishing work with the fraction
func cleanupSealedFrac(m *fracManifest) {
	removeWal(m)
	removeReplacementPlan(m)
	if m.hasSdocs {
		removeDocs(m) // remove orig docs, but keeping sorted
	}
}

// cleanupTemporary cleans temporary and marker files
// Executed for all fractions regardless of stage
func cleanupTemporary(m *fracManifest) {
	removeSdocsDel(m)
	removeDocsDel(m)
	removeIndexTmp(m)
	removeDocsTmp(m)
	removeSdocsTmp(m)
}

// removeAllFiles completely removes all fraction files
// Used for cleaning up partially deleted or corrupted fractions
func removeAllFiles(basePath string) {
	removeFiles(basePath, true)
}

func removeAllExceptRemoteTmp(basePath string) {
	removeFiles(basePath, false)
}

var localFileSuffixes = []string{
	consts.DocsFileSuffix, consts.DocsDelFileSuffix, consts.DocsTmpFileSuffix,
	consts.SdocsFileSuffix, consts.SdocsDelFileSuffix, consts.SdocsTmpFileSuffix,
	consts.IndexFileSuffix, consts.IndexDelFileSuffix, consts.IndexTmpFileSuffix,

	consts.InfoFileSuffix, consts.InfoTmpFileSuffix,
	consts.TokenFileSuffix, consts.TokenTmpFileSuffix,
	consts.OffsetsFileSuffix, consts.OffsetsTmpFileSuffix,
	consts.IDFileSuffix, consts.IDTmpFileSuffix,
	consts.LIDFileSuffix, consts.LIDTmpFileSuffix,
	consts.SkipMaskFileSuffix, consts.SkipMaskTmpFileSuffix,

	consts.WalFileSuffix,
}

// removeLocalFiles drops the local files of a fraction. Its remote markers
// and the replacement plan are kept.
func removeLocalFiles(basePath string) {
	for _, suffix := range localFileSuffixes {
		util.RemoveFile(basePath + suffix)
	}
}

func removeFiles(basePath string, removeRemoteTmp bool) {
	removeLocalFiles(basePath)

	files := []string{
		consts.RemoteFractionSuffix,
		consts.ReplacementPlan, consts.ReplacementPlanTmp,
	}
	if removeRemoteTmp {
		files = append(files, consts.RemoteFractionTmpSuffix, consts.RemoteFractionDeletingSuffix)
	}

	for _, suffix := range files {
		util.RemoveFile(basePath + suffix)
	}
}

// parseFilePath extracts components from a fraction file path
// Returns base path, extension, and fraction identifier
// Used for grouping files by fractions
func parseFilePath(filePath string) (string, string, string, error) {
	filename := filepath.Base(filePath)

	if !strings.HasPrefix(filename, fileBasePattern) {
		return "", "", "", fmt.Errorf("invalid fraction file name %s", filePath)
	}

	suffix := extractSuffix(filename)
	basePath := filePath[:len(filePath)-len(suffix)]
	return basePath, suffix, fractionID(basePath), nil
}

func fractionID(basePath string) string {
	return strings.TrimPrefix(filepath.Base(basePath), fileBasePattern)
}

// extractSuffix extracts file extension (suffix) from filename
// Helper function for analyzing fraction file names
func extractSuffix(filename string) string {
	i := strings.Index(filename, ".")
	if i < 0 {
		return ""
	}
	return filename[i:]
}

func (f *fracManifest) MarshalLogObject(enc zapcore.ObjectEncoder) error {
	enc.AddString("basePath", f.basePath)
	enc.AddBool("hasDocs", f.hasDocs)
	enc.AddBool("hasWal", f.hasWal)
	enc.AddBool("hasIndex", f.hasIndex)
	enc.AddBool("hasSdocs", f.hasSdocs)
	enc.AddBool("hasRemote", f.hasRemote)
	enc.AddBool("hasRemoteTmp", f.hasRemoteTmp)
	enc.AddBool("hasRemoteDeleting", f.hasRemoteDeleting)
	enc.AddBool("hasRemoteRetired", f.hasRemoteRetired)

	enc.AddBool("hasSkipMask", f.hasSkipMask)
	enc.AddBool("hasReplacementPlan", f.hasReplacementPlan)

	enc.AddBool("hasInfo", f.hasInfo)
	enc.AddBool("hasToken", f.hasToken)
	enc.AddBool("hasOffsets", f.hasOffsets)
	enc.AddBool("hasID", f.hasID)
	enc.AddBool("hasLID", f.hasLID)

	enc.AddBool("hasDocsDel", f.hasDocsDel)
	enc.AddBool("hasSdocsDel", f.hasSdocsDel)
	enc.AddBool("hasIndexDel", f.hasIndexDel)

	return nil
}
