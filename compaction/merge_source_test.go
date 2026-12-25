package compaction

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"iter"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/seq"
)

type mockSealingSource struct {
	ids        []seq.ID
	pos        []seq.DocPos
	blocks     []uint64
	docsOnDisk uint64
	epoch      uint64
	fields     map[string]map[string][]uint32

	maskedLIDs []seq.LID
	maskedErr  error

	skipMasks map[string]frac.SkipMaskState
}

func (m *mockSealingSource) Info() *frac.Info {
	return &frac.Info{
		DocsRaw:    m.docsOnDisk,
		DocsTotal:  uint32(len(m.ids)),
		DocsOnDisk: m.docsOnDisk,

		Epoch:        m.epoch,
		CreationTime: uint64(time.Now().UnixMilli()),

		SkipMasks: m.skipMasks,

		From: slices.MinFunc(m.ids, func(x, y seq.ID) int {
			return cmp.Compare(x.MID, y.MID)
		}).MID,

		To: slices.MaxFunc(m.ids, func(x, y seq.ID) int {
			return cmp.Compare(x.MID, y.MID)
		}).MID,
	}
}

func (m *mockSealingSource) BlockOffsets() []uint64 {
	return m.blocks
}

func (m *mockSealingSource) IDs() iter.Seq2[frac.DocLocation, error] {
	return func(yield func(frac.DocLocation, error) bool) {
		docloc := frac.DocLocation{First: seq.SystemID, Second: seq.SystemDocPos}
		if !yield(docloc, nil) {
			return
		}

		for i, id := range m.ids {
			docloc = frac.DocLocation{First: id, Second: m.pos[i]}
			if !yield(docloc, nil) {
				return
			}
		}
	}
}

func (m *mockSealingSource) TokenTriplets() iter.Seq2[string, iter.Seq2[frac.TokenLIDs, error]] {
	fields := make([]string, 0, len(m.fields))
	for f := range m.fields {
		fields = append(fields, f)
	}

	slices.Sort(fields)
	return func(yield func(string, iter.Seq2[frac.TokenLIDs, error]) bool) {
		for _, field := range fields {
			if !yield(field, m.postingsForField(field)) {
				return
			}
		}
	}
}

func (m *mockSealingSource) postingsForField(field string) iter.Seq2[frac.TokenLIDs, error] {
	return func(yield func(frac.TokenLIDs, error) bool) {
		tokens := make([]string, 0, len(m.fields[field]))
		for t := range m.fields[field] {
			tokens = append(tokens, t)
		}

		slices.Sort(tokens)
		for _, tok := range tokens {
			posting := frac.TokenLIDs{
				First:  []byte(tok),
				Second: m.fields[field][tok],
			}

			if !yield(posting, nil) {
				return
			}
		}
	}
}

func (m *mockSealingSource) DocsReader() (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(make([]byte, m.docsOnDisk))), nil
}

func (m *mockSealingSource) SkipMaskLIDs() ([]seq.LID, error) {
	return m.maskedLIDs, m.maskedErr
}

func (m *mockSealingSource) LastError() error {
	return nil
}

func TestMergeSourceInheritedSkipMaskLIDs(t *testing.T) {
	//  -------------------------
	//  seq.MID       6 5 | 3 2 1
	//  seq.LID (old) 1 2 | 1 2 3
	//  seq.LID (new) 1 2 | 3 4 5
	//  -------------------------
	newFirst := func(lids ...seq.LID) *mockSealingSource {
		return &mockSealingSource{
			ids:    []seq.ID{{MID: 3}, {MID: 2}, {MID: 1}},
			pos:    []seq.DocPos{seq.PackDocPos(0, 0), seq.PackDocPos(0, 1024), seq.PackDocPos(0, 2048)},
			blocks: []uint64{0},

			maskedLIDs: lids,
		}
	}

	newSecond := func(lids ...seq.LID) *mockSealingSource {
		return &mockSealingSource{
			ids:    []seq.ID{{MID: 6}, {MID: 5}},
			pos:    []seq.DocPos{seq.PackDocPos(0, 0), seq.PackDocPos(0, 2048)},
			blocks: []uint64{0},

			maskedLIDs: lids,
		}
	}

	fillMapping := func(s *MergeSource) {
		s.BlockOffsets()

		for _, err := range s.IDs() {
			require.NoError(t, err)
		}
	}

	t.Run("no_masks", func(t *testing.T) {
		source := NewMergeSource("inmemory", []Source{newFirst(), newSecond()})
		fillMapping(source)

		lids, err := source.inheritedSkipMaskLIDs()
		require.NoError(t, err)
		require.Empty(t, lids)
	})

	t.Run("remapped_union", func(t *testing.T) {
		source := NewMergeSource("inmemory", []Source{newFirst(1, 3), newSecond(2)})
		fillMapping(source)

		lids, err := source.inheritedSkipMaskLIDs()
		require.NoError(t, err)
		require.Equal(t, []seq.LID{2, 3, 5}, lids)
	})

	t.Run("merged_in_new_lid_space", func(t *testing.T) {
		source := NewMergeSource("inmemory", []Source{newFirst(1), newSecond(2)})
		fillMapping(source)

		lids, err := source.inheritedSkipMaskLIDs()
		require.NoError(t, err)
		require.Equal(t, []seq.LID{2, 3}, lids)
	})

	t.Run("source_error", func(t *testing.T) {
		second := newSecond(1)
		second.maskedErr = errors.New("union is broken")

		source := NewMergeSource("inmemory", []Source{newFirst(), second})
		fillMapping(source)

		_, err := source.inheritedSkipMaskLIDs()
		require.ErrorContains(t, err, `union is broken`)
	})
}

func TestMergeSourceInheritedSkipMaskStates(t *testing.T) {
	complete := map[string]frac.SkipMaskState{"a": frac.SkipMaskComplete}
	partial := map[string]frac.SkipMaskState{"a": frac.SkipMaskPartial}

	tests := []struct {
		name    string
		sources []map[string]frac.SkipMaskState

		want map[string]frac.SkipMaskState
	}{
		{
			name:    "no_masks",
			sources: []map[string]frac.SkipMaskState{nil, nil},
			want:    map[string]frac.SkipMaskState{},
		},
		{
			name:    "all_sources_complete",
			sources: []map[string]frac.SkipMaskState{complete, complete},
			want:    map[string]frac.SkipMaskState{"a": frac.SkipMaskComplete},
		},
		{
			name:    "one_source_is_partial",
			sources: []map[string]frac.SkipMaskState{complete, partial},
			want:    map[string]frac.SkipMaskState{"a": frac.SkipMaskPartial},
		},
		{
			name:    "one_source_has_no_record",
			sources: []map[string]frac.SkipMaskState{complete, nil},
			want:    map[string]frac.SkipMaskState{"a": frac.SkipMaskPartial},
		},
		{
			name: "each_mask_has_no_record_in_one_source",
			sources: []map[string]frac.SkipMaskState{
				{"a": frac.SkipMaskComplete},
				{"b": frac.SkipMaskComplete},
			},
			want: map[string]frac.SkipMaskState{
				"a": frac.SkipMaskPartial,
				"b": frac.SkipMaskPartial,
			},
		},
		{
			name: "single_source",
			sources: []map[string]frac.SkipMaskState{
				{"a": frac.SkipMaskComplete, "b": frac.SkipMaskPartial},
			},
			want: map[string]frac.SkipMaskState{
				"a": frac.SkipMaskComplete,
				"b": frac.SkipMaskPartial,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sources := make([]Source, len(tc.sources))
			for i := range sources {
				sources[i] = &mockSealingSource{
					ids:       []seq.ID{{MID: seq.MID(i + 1)}},
					skipMasks: tc.sources[i],
				}
			}

			source := NewMergeSource("inmemory", sources)

			require.Equal(t, tc.want, source.Info().SkipMasks)
		})
	}
}

func TestMergeSource(t *testing.T) {
	first := &mockSealingSource{
		ids: []seq.ID{
			{MID: 3},
			{MID: 2},
			{MID: 1},
		},

		pos: []seq.DocPos{
			seq.PackDocPos(0, 0),
			seq.PackDocPos(0, 1024),
			seq.PackDocPos(0, 2048),
		},

		fields: map[string]map[string][]uint32{
			"level": {
				"error": {1, 3},
				"info":  {2, 3},
			},
		},

		blocks:     []uint64{0},
		docsOnDisk: 1024,
		epoch:      7,
	}

	second := &mockSealingSource{
		ids: []seq.ID{
			{MID: 6},
			{MID: 5},
		},

		pos: []seq.DocPos{
			seq.PackDocPos(0, 0),
			seq.PackDocPos(0, 2048),
		},

		fields: map[string]map[string][]uint32{
			"level": {
				"debug": {1},
				"info":  {2},
			},
		},

		blocks:     []uint64{0},
		docsOnDisk: 2048,
		epoch:      7,
	}

	source := NewMergeSource("inmemory", []Source{first, second})

	t.Run("offsets", func(t *testing.T) {
		// Validate correctness of [storage.DocBlock] calculation.
		offsets := source.BlockOffsets()
		require.Equal(t, []uint64{0, 1024}, offsets)
	})

	t.Run("ids", func(t *testing.T) {
		var (
			ids    []seq.ID
			docpos []seq.DocPos
		)

		for loc, err := range source.IDs() {
			require.NoError(t, err)
			ids = append(ids, loc.First)
			docpos = append(docpos, loc.Second)
		}

		require.Equal(t,
			[]seq.ID{
				seq.SystemID,
				// [seq.ID] from the second source.
				{MID: 6},
				{MID: 5},
				// [seq.ID] from the first source.
				{MID: 3},
				{MID: 2},
				{MID: 1},
			},
			ids,
		)

		require.Equal(t,
			[]seq.DocPos{
				seq.SystemDocPos,
				// [seq.DocPos] from the second source.
				seq.PackDocPos(1, 0), seq.PackDocPos(1, 2048),
				// [seq.DocPos] from the first source.
				seq.PackDocPos(0, 0), seq.PackDocPos(0, 1024), seq.PackDocPos(0, 2048),
			},
			docpos,
		)
	})

	t.Run("tokens-lids", func(t *testing.T) {
		var (
			fields []string
			tokens [][]byte
			lids   [][]uint32
		)

		for field, fieldIt := range source.TokenTriplets() {
			fields = append(fields, field)

			for posting, err := range fieldIt {
				require.NoError(t, err)
				tokens = append(tokens, posting.First)
				lids = append(lids, slices.Clone(posting.Second))
			}
		}

		// Both sources have the same and the only field.
		require.Equal(t, []string{"level"}, fields)

		// Ensure tokens are sorted in ascending order.
		require.Equal(t,
			[][]byte{[]byte("debug"), []byte("error"), []byte("info")},
			tokens,
		)

		// Ensure correctness of lids remapping:
		//  -------------------------
		//  seq.MID       6 5 | 3 2 1
		//  seq.LID (old) 1 2 | 1 2 3
		//  seq.LID (new) 1 2 | 3 4 5
		//  -------------------------
		require.Equal(t,
			[][]uint32{
				// Sequence of [seq.LID] for token `debug`.
				{1},
				// Sequence of [seq.LID] for token `error`.
				{3, 5},
				// Sequence of [seq.LID] for token `info`.
				{2, 4, 5},
			},
			lids,
		)
	})

	t.Run("info", func(t *testing.T) {
		merged := source.Info()
		finfo, sinfo := first.Info(), second.Info()

		// Validate correctness of fraction time-range.
		require.Equal(t, merged.From, min(finfo.From, sinfo.From))
		require.Equal(t, merged.To, max(finfo.To, sinfo.To))

		// Validate correctness of total documents of merged fractions.
		require.Equal(t, merged.DocsTotal, finfo.DocsTotal+sinfo.DocsTotal)
		require.Equal(t, merged.DocsOnDisk, finfo.DocsOnDisk+sinfo.DocsOnDisk)
		require.Equal(t, merged.DocsRaw, finfo.DocsRaw+sinfo.DocsRaw)

		require.Equal(t, uint64(7), merged.Epoch)

		// Validate correctness of distribution.
		require.NotNil(t, merged.Distribution)
		require.True(t, merged.IsIntersecting(finfo.From, finfo.To))
		require.True(t, merged.IsIntersecting(sinfo.From, sinfo.To))
		require.True(t, merged.IsIntersecting(min(finfo.From, sinfo.From), max(finfo.To, sinfo.To)))
	})
}

func BenchmarkMergeSource(b *testing.B) {
	const (
		numSources    = 4
		docsPerSource = 512_000

		// Total count of pairs of (field, token) will be
		// [numFields] * [numTokens].
		numFields = 512
		numTokens = 16384
	)

	rng := rand.New(rand.NewSource(42))

	fieldNames := make([]string, numFields)
	for i := range fieldNames {
		fieldNames[i] = fmt.Sprintf("field-%d", i)
	}

	tokenNames := make([]string, numTokens)
	for i := range tokenNames {
		tokenNames[i] = fmt.Sprintf("token-%d", i)
	}

	makeSource := func(midOffset seq.MID) Source {
		ids := make([]seq.ID, docsPerSource)
		pos := make([]seq.DocPos, docsPerSource)

		for j := range ids {
			// IDs must be in descending MID order within each source.
			ids[j] = seq.ID{MID: midOffset + seq.MID(docsPerSource-j)}
			pos[j] = seq.PackDocPos(0, uint64(j*64))
		}

		// Assign each lid to a random (field, token) pair from the vocabulary
		// so that total lids per source equals [docsPerSource].
		fields := make(map[string]map[string][]uint32)
		for lid := uint32(1); lid <= uint32(docsPerSource); lid++ {
			field := fieldNames[rng.Intn(numFields)]
			token := tokenNames[rng.Intn(numTokens)]

			if fields[field] == nil {
				fields[field] = make(map[string][]uint32)
			}

			fields[field][token] = append(fields[field][token], lid)
		}

		for _, tokens := range fields {
			for tok, lids := range tokens {
				slices.Sort(lids)
				tokens[tok] = lids
			}
		}

		return &mockSealingSource{
			ids:        ids,
			pos:        pos,
			blocks:     []uint64{0},
			docsOnDisk: docsPerSource * 64,
			fields:     fields,
		}
	}

	sources := make([]Source, numSources)
	for i := range sources {
		sources[i] = makeSource(seq.MID(i * docsPerSource))
	}

	b.ResetTimer()
	b.ReportAllocs()

	for b.Loop() {
		ms := NewMergeSource("bench", sources)

		ms.BlockOffsets()
		for _, e := range ms.IDs() {
			_ = e
		}

		for _, tokIt := range ms.TokenTriplets() {
			for _, e := range tokIt {
				_ = e
			}
		}
	}
}
