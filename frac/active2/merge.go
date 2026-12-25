package active2

import (
	"cmp"
	"slices"
	"strings"

	"github.com/ozontech/seq-db/seq"
)

// mergeIndexes merges several in-memory indexes into one.
func mergeIndexes(indexes []*memIndex) *memIndex {
	dst := &memIndex{
		fieldsTokens: make(map[string]tokenRange),
	}

	for _, idx := range indexes {
		dst.docsSize += idx.docsSize
		dst.docsCount += idx.docsCount
		dst.hasNested = dst.hasNested || idx.hasNested
	}

	lidsMap := mergeIDs(dst, indexes)
	mergeTokens(dst, indexes, lidsMap)

	return dst
}

// mergeIDs merges documents from all indexes into a single ID DESC stream
// and drops duplicate documents; returns the old LID → new LID mapping per
// index, zero means the document was dropped as a duplicate.
func mergeIDs(dst *memIndex, indexes []*memIndex) [][]uint32 {
	type docRef struct {
		id  seq.ID
		pos seq.DocPos
		src int
		old uint32
	}

	refs := make([]docRef, 0, dst.docsCount)
	for i, idx := range indexes {
		for j, id := range idx.ids {
			refs = append(refs, docRef{id: id, pos: idx.positions[j], src: i, old: uint32(j + 1)})
		}
	}
	// the stable sort keeps the original order inside (id, src) groups,
	// it defines the LID order of the nested documents
	slices.SortStableFunc(refs, func(a, b docRef) int {
		if r := seq.Compare(b.id, a.id); r != 0 {
			return r
		}
		return cmp.Compare(a.src, b.src)
	})

	dst.ids = make([]seq.ID, 0, dst.docsCount)
	dst.positions = make([]seq.DocPos, 0, dst.docsCount)

	lidsMap := make([][]uint32, len(indexes))
	for i, idx := range indexes {
		lidsMap[i] = make([]uint32, idx.docsCount+1) // LIDs start from 1, index 0 stays zero
	}

	var doubles int
	var prev docRef
	for _, ref := range refs {
		if ref.id == prev.id && ref.src != prev.src {
			doubles++
			continue
		}
		prev = ref

		lidsMap[ref.src][ref.old] = uint32(len(dst.ids) + 1)
		dst.ids = append(dst.ids, ref.id)
		dst.positions = append(dst.positions, ref.pos)
	}

	dst.docsCount -= uint32(doubles)

	return lidsMap
}

// mergeTokens merges tokens from all indexes with remapped LIDs; tokens
// whose documents were all dropped as duplicates are removed.
func mergeTokens(dst *memIndex, indexes []*memIndex, lidsMap [][]uint32) {
	type tokenRef struct {
		field string
		value string
		src   int
		tid   uint32
	}

	total := 0
	for _, idx := range indexes {
		total += len(idx.tokens)
	}

	refs := make([]tokenRef, 0, total)
	for i, idx := range indexes {
		for _, field := range idx.fields {
			r := idx.fieldsTokens[string(field)]
			for tid := r.start; tid < r.start+r.count; tid++ {
				refs = append(refs, tokenRef{
					field: string(field),
					value: string(idx.tokens[tid]),
					src:   i,
					tid:   tid,
				})
			}
		}
	}
	slices.SortStableFunc(refs, func(a, b tokenRef) int {
		if r := strings.Compare(a.field, b.field); r != 0 {
			return r
		}
		return strings.Compare(a.value, b.value)
	})

	dst.tokens = make([][]byte, 0, len(refs))
	dst.tokenLIDs = make([][]uint32, 0, len(refs))
	dst.fields = make([][]byte, 0)

	prevField := ""
	prevStart := uint32(0)

	for i := 0; i < len(refs); {
		var j int
		for j = i + 1; j < len(refs) && refs[j].field == refs[i].field && refs[j].value == refs[i].value; j++ {
		}

		lids := make([]uint32, 0, j-i)
		for _, ref := range refs[i:j] {
			m := lidsMap[ref.src]
			for _, old := range indexes[ref.src].tokenLIDs[ref.tid] {
				if lid := m[old]; lid != 0 {
					lids = append(lids, lid)
				}
			}
		}
		slices.Sort(lids)

		// the token is alive if at least one of its LIDs survived the dedup;
		// the reserved _all_ token has no LIDs of its own and always stays
		if len(lids) > 0 || refs[i].field == seq.TokenAll {
			ref := refs[i]
			if len(dst.tokens) == 0 || ref.field != prevField {
				if len(dst.tokens) > 0 {
					dst.fieldsTokens[prevField] = tokenRange{
						start: prevStart,
						count: uint32(len(dst.tokens)) - prevStart,
					}
				}
				prevField = ref.field
				prevStart = uint32(len(dst.tokens))
				dst.fields = append(dst.fields, []byte(ref.field))
			}
			dst.tokens = append(dst.tokens, []byte(ref.value))
			dst.tokenLIDs = append(dst.tokenLIDs, lids)
		}

		i = j
	}

	if len(dst.tokens) > 0 {
		dst.fieldsTokens[prevField] = tokenRange{
			start: prevStart,
			count: uint32(len(dst.tokens)) - prevStart,
		}
	}
}
