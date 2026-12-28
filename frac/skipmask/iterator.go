package skipmask

import (
	"sort"

	"go.uber.org/zap"

	"github.com/ozontech/seq-db/logger"
)

type Iterator struct {
	loader *Loader

	minLID uint32
	maxLID uint32

	blockIndex   int
	tryNextBlock bool
	initialized  bool

	lids []uint32
}

func NewIterator(
	loader *Loader,
	minLID uint32,
	maxLID uint32,
) *Iterator {
	return &Iterator{
		loader:       loader,
		minLID:       minLID,
		maxLID:       maxLID,
		tryNextBlock: true,
	}
}

func (it *Iterator) hasLIDsInRange() bool {
	if it.loader.headers[it.blockIndex].MinLID > it.maxLID {
		return false
	}
	if it.loader.headers[it.blockIndex].MaxLID < it.minLID {
		return false
	}

	return true
}

// narrowLIDsRange cuts LIDs between from and to. Returns new lids
func (it *Iterator) narrowLIDsRange(lids []uint32) []uint32 {
	if len(lids) == 0 {
		return lids
	}

	first := lids[0]
	last := lids[len(lids)-1]

	if it.minLID > first {
		left := sort.Search(len(lids), func(i int) bool { return lids[i] >= it.minLID })
		lids = lids[left:]
	}

	if it.maxLID <= last {
		right := sort.Search(len(lids), func(i int) bool { return lids[i] > it.maxLID })
		lids = lids[:right]
	}

	return lids
}

func (it *Iterator) ensureHeaders(reverse bool) {
	if it.initialized {
		return
	}

	headers := it.loader.headers
	if headers == nil {
		var err error
		headers, err = it.loader.GetHeaders()
		if err != nil {
			logger.Panic("can't load skip mask file headers", zap.Error(err))
		}
		it.loader.headers = headers
		it.tryNextBlock = len(headers) > 0
	}

	if reverse && it.tryNextBlock {
		it.blockIndex = len(headers) - 1
	}
	it.initialized = true
}
