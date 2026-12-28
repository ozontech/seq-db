package sealed

import (
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/skipmask"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
)

func TestRemoteSkipMaskLIDs(t *testing.T) {
	t.Parallel()

	r := &Remote{
		initMu: &sync.RWMutex{},
		info:   &frac.Info{},
	}

	got, err := r.SkipMaskLIDs()
	require.NoError(t, err)
	require.Empty(t, got)
	require.Nil(t, r.skipMaskFile, "union must not be requested when fraction has no mask records")
}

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
			wantErr:   "open skip mask file",
		},
		{
			name:  "union_without_records_is_ignored",
			write: true,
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
				initMu:       &sync.RWMutex{},
				readLimiter:  storage.NewReadLimiter(1, nil),
				BaseFileName: basePath,
				info:         &frac.Info{SkipMasks: tc.skipMasks},
			}

			got, err := f.SkipMaskLIDs()

			if f.skipMaskFile != nil {
				require.NoError(t, f.skipMaskFile.Close())
			}

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
