package frac_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/frac/active"
	"github.com/ozontech/seq-db/seq"
)

func setupFieldSortTest(t *testing.T, field string) *FractionTestSuite {
	t.Helper()
	s := &FractionTestSuite{sortDocsField: field}
	s.SetT(t)
	s.SetupSuiteCommon()
	t.Cleanup(s.TearDownSuiteCommon)
	s.SetupTestCommon()
	t.Cleanup(s.TearDownTestCommon)
	return s
}

func TestSortDocsByField(t *testing.T) {
	aOld := `{"timestamp":"2000-01-01T00:00:01Z","service":"a"}`
	b := `{"timestamp":"2000-01-01T00:00:02Z","service":"b"}`
	aNew := `{"timestamp":"2000-01-01T00:00:03Z","service":"a"}`
	missing := `{"timestamp":"2000-01-01T00:00:04Z"}`
	empty := `{"timestamp":"2000-01-01T00:00:05Z","service":""}`
	spansZA := `{"timestamp":"2000-01-01T00:00:01Z","spans":[{"span_id":"z"},{"span_id":"a"}]}`
	spanB := `{"timestamp":"2000-01-01T00:00:02Z","spans":[{"span_id":"b"}]}`

	for _, tc := range []struct {
		name        string
		field       string
		docs        []string
		blocksByLID []uint32
	}{
		{
			name: "keyword then timestamp", field: "service",
			docs:        []string{aOld, b, aNew},
			blocksByLID: []uint32{1, 3, 2},
		},
		{
			name: "same timestamp sorted by RID", field: "service",
			docs:        []string{aOld, aOld},
			blocksByLID: []uint32{1, 2},
		},
		{
			name: "missing field last", field: "service",
			docs:        []string{missing, aOld},
			blocksByLID: []uint32{2, 1},
		},
		{
			name: "empty keyword first", field: "service",
			docs:        []string{aOld, empty},
			blocksByLID: []uint32{1, 2},
		},
		{
			name: "field absent in all documents", field: "status",
			docs:        []string{aOld, b},
			blocksByLID: []uint32{1, 2},
		},
		{
			name: "minimum keyword and shared body for nested LIDs", field: "spans.span_id",
			docs:        []string{spansZA, spanB},
			blocksByLID: []uint32{2, 2, 1, 1, 1},
		},
		{
			name: "nested LIDs without sort field", field: "service",
			docs:        []string{spansZA, spanB},
			blocksByLID: []uint32{1, 1, 2, 2, 2},
		},
		{
			name: "one document", field: "service",
			docs:        []string{aOld},
			blocksByLID: []uint32{1},
		},
		{name: "empty fraction", field: "service"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := setupFieldSortTest(t, tc.field)
			s.sealParams.DocBlockSize = 1
			a := s.newActive(tc.docs)
			defer a.Release()
			src := active.NewActiveSealingSource(a)
			require.NoError(t, src.SortDocs(s.sealParams, nil, tc.field))
			var blocksByLID []uint32
			for loc, err := range src.IDs() {
				require.NoError(t, err)
				if loc.First == seq.SystemID {
					require.Equal(t, seq.SystemDocPos, loc.Second)
					continue
				}
				block, offset := loc.Second.Unpack()
				require.Zero(t, offset)
				blocksByLID = append(blocksByLID, block)
			}
			require.Equal(t, tc.blocksByLID, blocksByLID)
			require.Len(t, src.BlockOffsets(), len(tc.docs)+1)
		})
	}
}
