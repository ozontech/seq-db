package active

import "github.com/ozontech/seq-db/frac/processor"

type activeTokenValueIterator struct {
	tidToVal [][]byte
	tids     []uint32
}

func (si *activeTokenIndex) ValueIterator(_ string, tids []uint32) processor.TokenValueIterator {
	si.tokenList.tidMu.RLock()
	vals := si.tokenList.tidToVal
	si.tokenList.tidMu.RUnlock()
	return &activeTokenValueIterator{
		tidToVal: vals,
		tids:     tids,
	}
}

func (it *activeTokenValueIterator) NextValue(source uint32) string {
	return string(it.tidToVal[it.tids[source]])
}
