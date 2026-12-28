package skipmask

import (
	"fmt"

	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
)

func ReadAll(file storage.ImmutableFile, limiter *storage.ReadLimiter) ([]seq.LID, error) {
	stat, err := file.Stat()
	if err != nil {
		return nil, err
	}

	data := make([]byte, stat.Size())
	if _, err := limiter.ReadAt(file, data, 0); err != nil {
		return nil, err
	}

	var out SkipMaskBinOut
	if _, err := UnmarshalSkipMask(&out, data); err != nil {
		return nil, fmt.Errorf("corrupted skip mask %q: %w", file.Name(), err)
	}
	return out.LIDs, nil
}
