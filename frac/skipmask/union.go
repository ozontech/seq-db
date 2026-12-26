package skipmask

import (
	"fmt"

	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
)

func ReadUnion(file storage.ImmutableFile, info *frac.Info) ([]seq.LID, error) {
	if len(info.SkipMasks) == 0 {
		return nil, fmt.Errorf("skip mask %q has no records in fraction info", file.Name())
	}

	stat, err := file.Stat()
	if err != nil {
		return nil, err
	}

	data := make([]byte, stat.Size())
	if _, err := file.ReadAt(data, 0); err != nil {
		return nil, err
	}

	var out SkipMaskBinOut
	if _, err := UnmarshalSkipMask(&out, data); err != nil {
		return nil, fmt.Errorf("corrupted skip mask %q: %w", file.Name(), err)
	}
	return out.LIDs, nil
}
