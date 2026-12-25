package skipmask

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/seq"
)

func TestReadUnion(t *testing.T) {
	t.Parallel()

	lids := []seq.LID{1, 5, MaxLIDsBlockLen + 3}

	tests := []struct {
		name      string
		payload   []byte
		write     bool
		skipMasks map[string]frac.SkipMaskState

		want    []seq.LID
		wantErr string
	}{
		{
			name: "no_file_no_records",
		},
		{
			name:      "missing_committed_union",
			skipMasks: map[string]frac.SkipMaskState{"mask": frac.SkipMaskComplete},
			wantErr:   "is missing",
		},
		{
			name:    "union_without_records",
			payload: MarshalSkipMask(nil, &SkipMaskBinIn{LIDs: lids}),
			write:   true,
			wantErr: "has no records in fraction info",
		},
		{
			name:      "corrupted_union",
			payload:   MarshalSkipMask(nil, &SkipMaskBinIn{LIDs: lids})[:7],
			write:     true,
			skipMasks: map[string]frac.SkipMaskState{"mask": frac.SkipMaskComplete},
			wantErr:   "corrupted skip mask",
		},
		{
			name:      "valid_union",
			payload:   MarshalSkipMask(nil, &SkipMaskBinIn{LIDs: lids}),
			write:     true,
			skipMasks: map[string]frac.SkipMaskState{"mask": frac.SkipMaskComplete},
			want:      lids,
		},
		{
			name:      "empty_union",
			payload:   MarshalSkipMask(nil, &SkipMaskBinIn{}),
			write:     true,
			skipMasks: map[string]frac.SkipMaskState{"mask": frac.SkipMaskComplete},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			basePath := filepath.Join(t.TempDir(), "frac")

			if tc.write {
				require.NoError(t, os.WriteFile(basePath+consts.SkipMaskFileSuffix, tc.payload, 0o644))
			}

			got, err := ReadUnion(basePath, &frac.Info{SkipMasks: tc.skipMasks})

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
