package skipmask

import (
	"sort"

	"go.uber.org/zap"

	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/node"
)

// IteratorDesc iterates skip-mask LIDs in desc order.
type IteratorDesc Iterator

func (it *IteratorDesc) String() string {
	return "SKIP_MASK_ITERATOR_DESC"
}

func (it *IteratorDesc) Next() node.LID {
	(*Iterator)(it).ensureHeaders(true)

	for len(it.lids) == 0 {
		if !it.tryNextBlock {
			return node.NullLID()
		}

		it.loadNextLIDsBlock()
		it.lids = (*Iterator)(it).narrowLIDsRange(it.lids)
	}

	i := len(it.lids) - 1
	lid := it.lids[i]
	it.lids = it.lids[:i]
	return node.NewDescLID(lid)
}

func (it *IteratorDesc) NextGeq(nextID node.LID) node.LID {
	(*Iterator)(it).ensureHeaders(true)
	target := nextID.Unpack()

	for {
		if len(it.lids) > 0 {
			i := sort.Search(len(it.lids), func(i int) bool {
				return it.lids[i] > target
			})
			if i > 0 {
				lid := it.lids[i-1]
				it.lids = it.lids[:i-1]
				return node.NewDescLID(lid)
			}
			it.lids = nil
		}

		if !it.tryNextBlock || !it.seekBlock(target) {
			return node.NullLID()
		}

		it.loadNextLIDsBlock()
		it.lids = (*Iterator)(it).narrowLIDsRange(it.lids)
	}
}

func (it *IteratorDesc) loadNextLIDsBlock() {
	hasLIDsInRange := (*Iterator)(it).hasLIDsInRange()
	if !hasLIDsInRange {
		it.needTryNextBlock()
		return
	}

	lids, err := it.loader.GetBlock(it.blockIndex)
	if err != nil {
		logger.Panic("error loading LIDs block", zap.Error(err))
	}

	it.lids = lids
	it.needTryNextBlock()
}

func (it *IteratorDesc) needTryNextBlock() {
	it.tryNextBlock = it.blockIndex > 0
	it.blockIndex--
}

func (it *IteratorDesc) seekBlock(target uint32) bool {
	if target < it.minLID {
		it.tryNextBlock = false
		return false
	}
	if target > it.maxLID {
		target = it.maxLID
	}

	headers := it.loader.headers
	end := it.blockIndex + 1
	if end <= 0 || end > len(headers) {
		it.tryNextBlock = false
		return false
	}

	i := sort.Search(end, func(i int) bool {
		return headers[i].MinLID > target
	}) - 1
	if i < 0 || headers[i].MaxLID < it.minLID {
		it.tryNextBlock = false
		return false
	}

	it.blockIndex = i
	return true
}

type BatchedIteratorDesc IteratorDesc

func NewBatchedIteratorDesc(loader *Loader, minLID, maxLID uint32) *BatchedIteratorDesc {
	return (*BatchedIteratorDesc)(NewIterator(loader, minLID, maxLID))
}

func (*BatchedIteratorDesc) String() string {
	return "SKIP_MASK_ITERATOR_DESC_BATCHED"
}

func (it *BatchedIteratorDesc) NextBatch() node.LIDBatch {
	return it.NextBatchGeq(node.NewDescZeroLID())
}

func (it *BatchedIteratorDesc) NextBatchGeq(nextID node.LID) node.LIDBatch {
	desc := (*IteratorDesc)(it)
	(*Iterator)(it).ensureHeaders(true)
	target := min(nextID.Unpack(), it.maxLID)

	for it.tryNextBlock && desc.seekBlock(target) {
		desc.loadNextLIDsBlock()
		batch := node.NewSliceBatch(it.lids).Narrow(it.minLID, target)
		if !batch.IsEmpty() {
			return batch
		}
	}

	return node.EmptyBatch()
}
