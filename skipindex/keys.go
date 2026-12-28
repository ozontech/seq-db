package skipindex

import (
	"iter"

	"github.com/ozontech/seq-db/util/blockedbloom"
)

func (f Field) keys(value []byte) iter.Seq[uint64] {
	return func(yield func(uint64) bool) {
		if f.GramSize == 0 {
			yield(blockedbloom.HashKey(value))
			return
		}

		n := int(f.GramSize)
		for start := 0; start+n <= len(value); start++ {
			if !yield(blockedbloom.HashKey(value[start : start+n])) {
				return
			}
		}
	}
}
