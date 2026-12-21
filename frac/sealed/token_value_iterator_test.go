package sealed

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/config"
	"github.com/ozontech/seq-db/frac/sealed/token"
	"github.com/ozontech/seq-db/seq"
)

func TestSealedTokenValueIteratorScrollsBlocks(t *testing.T) {
	blocks := &fakeTokenBlocks{
		blocks: []*token.Block{
			tokenBlock("a", "b", "c"),
			tokenBlock("d", "e"),
		},
	}
	entries := []*token.TableEntry{
		{StartTID: 1, StartIndex: 0, BlockIndex: 0, ValCount: 2},
		{StartTID: 3, StartIndex: 2, BlockIndex: 0, ValCount: 1},
		{StartTID: 4, StartIndex: 0, BlockIndex: 1, ValCount: 2},
	}
	tids := []uint32{1, 2, 3, 4, 5}
	it := &sealedTokenValueIterator{blocks: blocks, entries: entries, tids: tids}

	assert.Equal(t, "a", it.NextValue(0))
	assert.Equal(t, "a", it.NextValue(0))
	assert.Equal(t, "c", it.NextValue(2))
	assert.Equal(t, []uint32{0}, blocks.loads)

	assert.Equal(t, "e", it.NextValue(4))
	assert.Equal(t, []uint32{0, 1}, blocks.loads)
}

func TestSealedTokenValueIteratorAllTID(t *testing.T) {
	ti := &sealedTokenIndex{}
	it := ti.ValueIterator(seq.TokenAll, []uint32{allTID})

	assert.Equal(t, "", it.NextValue(0))
}

func TestSealedTokenValueIteratorSkipsLeadingBlock(t *testing.T) {
	blocks := &fakeTokenBlocks{
		blocks: []*token.Block{
			tokenBlock("a", "b"),
			tokenBlock("d", "e"),
		},
	}
	entries := []*token.TableEntry{
		{StartTID: 1, StartIndex: 0, BlockIndex: 0, ValCount: 2},
		{StartTID: 4, StartIndex: 0, BlockIndex: 1, ValCount: 2},
	}
	tids := []uint32{1, 2, 3, 4, 5}
	it := &sealedTokenValueIterator{blocks: blocks, entries: entries, tids: tids}

	assert.Equal(t, "e", it.NextValue(4))
	assert.Equal(t, []uint32{1}, blocks.loads)
}

func TestSealedTokenValueIteratorRejectsBackwardsSource(t *testing.T) {
	blocks := &fakeTokenBlocks{
		blocks: []*token.Block{
			tokenBlock("a", "b"),
			tokenBlock("c"),
		},
	}
	entries := []*token.TableEntry{
		{StartTID: 1, StartIndex: 0, BlockIndex: 0, ValCount: 2},
		{StartTID: 3, StartIndex: 0, BlockIndex: 1, ValCount: 1},
	}
	it := &sealedTokenValueIterator{
		blocks:  blocks,
		entries: entries,
		tids:    []uint32{1, 2, 3},
	}

	require.Equal(t, "c", it.NextValue(2))
	assert.Panics(t, func() { it.NextValue(0) })
}

type fakeTokenBlocks struct {
	blocks []*token.Block
	loads  []uint32
}

func (f *fakeTokenBlocks) GetTokenBlock(index uint32) *token.Block {
	f.loads = append(f.loads, index)
	return f.blocks[index]
}

func tokenBlock(tokens ...string) *token.Block {
	payload := make([]byte, 0)
	offsets := []uint32{0}
	for _, tok := range tokens {
		payload = append(payload, tok...)
		offsets = append(offsets, uint32(len(payload)))
	}
	return &token.Block{
		Payload: payload,
		Offsets: offsets,
		FracVer: config.BinaryDataV6,
	}
}
