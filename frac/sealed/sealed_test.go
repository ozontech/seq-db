package sealed

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/skipmask"
	"github.com/ozontech/seq-db/seq"
)

func TestSealedSkipMaskLIDs(t *testing.T) {
	t.Parallel()

	lids := []seq.LID{2, 9, 1500}

	tests := []struct {
		name      string
		skipMasks map[string]frac.SkipMaskState
		write     bool

		want    []seq.LID
		wantErr string
	}{
		{
			name: "no_masks",
		},
		{
			name:      "committed_union_is_missing",
			skipMasks: map[string]frac.SkipMaskState{"mask": frac.SkipMaskComplete},
			wantErr:   "is missing",
		},
		{
			name:    "union_without_records",
			write:   true,
			wantErr: "has no records in fraction info",
		},
		{
			name:      "committed_union",
			skipMasks: map[string]frac.SkipMaskState{"mask": frac.SkipMaskComplete},
			write:     true,
			want:      lids,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			basePath := filepath.Join(t.TempDir(), "frac")

			if tc.write {
				payload := skipmask.MarshalSkipMask(nil, &skipmask.SkipMaskBinIn{LIDs: lids})
				require.NoError(t, os.WriteFile(basePath+consts.SkipMaskFileSuffix, payload, 0o644))
			}

			f := &Sealed{
				BaseFileName: basePath,
				info:         &frac.Info{SkipMasks: tc.skipMasks},
			}

			got, err := f.SkipMaskLIDs()

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
