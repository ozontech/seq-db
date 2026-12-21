package sealed

import (
	"go.uber.org/zap"

	"github.com/ozontech/seq-db/frac/processor"
	"github.com/ozontech/seq-db/frac/sealed/token"
	"github.com/ozontech/seq-db/logger"
	"github.com/ozontech/seq-db/seq"
)

type tokenBlocks interface {
	GetTokenBlock(index uint32) *token.Block
}

type sealedTokenValueIterator struct {
	blocks     tokenBlocks
	entries    []*token.TableEntry
	tids       []uint32
	entryIdx   int
	entry      *token.TableEntry
	block      *token.Block
	blockIndex uint32
	hasBlock   bool
}

func (ti *sealedTokenIndex) ValueIterator(field string, tids []uint32) processor.TokenValueIterator {
	if field == seq.TokenAll {
		return &sealedTokenValueIterator{tids: tids}
	}
	entries := ti.tokenTableLoader.Load().SelectEntries(field, "")
	return &sealedTokenValueIterator{
		blocks:  ti.tokenBlockLoader,
		entries: entries,
		tids:    tids,
	}
}

func (it *sealedTokenValueIterator) NextValue(source uint32) string {
	tid := it.tids[source]
	if tid == allTID {
		return ""
	}
	entry := it.entry
	if entry == nil || tid < entry.StartTID || tid > entry.GetLastTID() {
		entry = it.seek(tid)
	}
	if !it.hasBlock || it.blockIndex != entry.BlockIndex {
		it.blockIndex = entry.BlockIndex
		it.block = it.blocks.GetTokenBlock(entry.BlockIndex)
		it.hasBlock = true
	}
	return string(it.block.GetToken(entry.GetIndexInTokensBlock(tid)))
}

func (it *sealedTokenValueIterator) seek(tid uint32) *token.TableEntry {
	if it.entry != nil && tid < it.entry.StartTID {
		logger.Panic("token value iterator moved backwards",
			zap.Uint32("tid", tid),
			zap.Uint32("entry_start", it.entry.StartTID),
		)
	}
	for it.entryIdx < len(it.entries) {
		entry := it.entries[it.entryIdx]
		if tid < entry.StartTID {
			break
		}
		if tid <= entry.GetLastTID() {
			it.entry = entry
			return entry
		}
		it.entryIdx++
	}
	logger.Panic("token tid is out of range", zap.Uint32("tid", tid))
	return nil
}
