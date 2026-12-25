package skipmask

import (
	"errors"
	"fmt"
	"io/fs"
	"os"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/seq"
)

func ReadUnion(basePath string, info *frac.Info) ([]seq.LID, error) {
	path := basePath + consts.SkipMaskFileSuffix
	hasRecords := len(info.SkipMasks) > 0

	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		if !hasRecords {
			return nil, nil
		}
		return nil, fmt.Errorf("committed skip mask %q is missing", path)
	}
	if err != nil {
		return nil, err
	}
	if !hasRecords {
		return nil, fmt.Errorf("skip mask %q has no records in fraction info", path)
	}

	var out SkipMaskBinOut
	if _, err := UnmarshalSkipMask(&out, data); err != nil {
		return nil, fmt.Errorf("corrupted skip mask %q: %w", path, err)
	}
	return out.LIDs, nil
}
