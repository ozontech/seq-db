package skipmask

import (
	"sort"

	"go.uber.org/zap"

	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/node"
)

// IteratorAsc iterates skip-mask LIDs in asc order.
type IteratorAsc Iterator

func (it *IteratorAsc) String() string {
	return "SKIP_MASK_ITERATOR_ASC"
}

func (it *IteratorAsc) Next() node.LID {
	(*Iterator)(it).ensureHeaders(false)

	for len(it.lids) == 0 {
		if !it.tryNextBlock {
			return node.NullLID()
		}

		it.loadNextLIDsBlock()
		it.lids = (*Iterator)(it).narrowLIDsRange(it.lids)
	}

	lid := it.lids[0]
	it.lids = it.lids[1:]
	return node.NewAscLID(lid)
}

func (it *IteratorAsc) NextGeq(nextID node.LID) node.LID {
	(*Iterator)(it).ensureHeaders(false)
	target := nextID.Unpack()

	for {
		if len(it.lids) > 0 {
			i := sort.Search(len(it.lids), func(i int) bool {
				return it.lids[i] >= target
			})
			if i < len(it.lids) {
				lid := it.lids[i]
				it.lids = it.lids[i+1:]
				return node.NewAscLID(lid)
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

func (it *IteratorAsc) loadNextLIDsBlock() {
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

func (it *IteratorAsc) needTryNextBlock() {
	it.tryNextBlock = it.blockIndex < len(it.loader.headers)-1
	it.blockIndex++
}

func (it *IteratorAsc) seekBlock(target uint32) bool {
	if target > it.maxLID {
		it.tryNextBlock = false
		return false
	}
	if target < it.minLID {
		target = it.minLID
	}

	headers := it.loader.headers
	start := it.blockIndex
	if start < 0 || start >= len(headers) {
		it.tryNextBlock = false
		return false
	}

	i := sort.Search(len(headers)-start, func(i int) bool {
		return headers[start+i].MaxLID >= target
	}) + start
	if i == len(headers) || headers[i].MinLID > it.maxLID {
		it.tryNextBlock = false
		return false
	}

	it.blockIndex = i
	return true
}

type BatchedIteratorAsc IteratorAsc

func NewBatchedIteratorAsc(loader *Loader, minLID, maxLID uint32) *BatchedIteratorAsc {
	return (*BatchedIteratorAsc)(NewIterator(loader, minLID, maxLID))
}

func (*BatchedIteratorAsc) String() string {
	return "SKIP_MASK_ITERATOR_ASC_BATCHED"
}

func (it *BatchedIteratorAsc) NextBatch() node.LIDBatch {
	return it.NextBatchGeq(node.NewAscZeroLID())
}

func (it *BatchedIteratorAsc) NextBatchGeq(nextID node.LID) node.LIDBatch {
	asc := (*IteratorAsc)(it)
	(*Iterator)(it).ensureHeaders(false)
	target := max(nextID.Unpack(), it.minLID)

	for it.tryNextBlock && asc.seekBlock(target) {
		asc.loadNextLIDsBlock()
		batch := node.NewSliceBatch(it.lids).Narrow(target, it.maxLID)
		if !batch.IsEmpty() {
			return batch
		}
	}

	return node.EmptyBatch()
}
