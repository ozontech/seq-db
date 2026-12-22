package storeapi

import (
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/alecthomas/units"
	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/fracmanager"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/skipmaskmanager"
)

type testMappingProvider struct{}

func (testMappingProvider) GetMapping() seq.Mapping {
	return seq.Mapping{
		"service": seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
	}
}

func TestNewStoreDisablesOffloadingWithSkipMasks(t *testing.T) {
	rule := skipmaskmanager.SkipMaskParams{Query: "service:hidden", From: 0, To: seq.MID(math.MaxUint64)}

	tests := []struct {
		name       string
		skipMasks  []skipmaskmanager.SkipMaskParams
		offloading bool
		want       bool
	}{
		{name: "skip masks and offloading", skipMasks: []skipmaskmanager.SkipMaskParams{rule}, offloading: true, want: false},
		{name: "skip masks without offloading", skipMasks: []skipmaskmanager.SkipMaskParams{rule}, offloading: false, want: false},
		{name: "offloading without skip masks", offloading: true, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dataDir := filepath.Join(t.TempDir(), "store")
			require.NoError(t, os.MkdirAll(dataDir, 0o755))

			cfg := StoreConfig{
				FracManager: *fracmanager.FillConfigWithDefault(&fracmanager.Config{
					DataDir:           dataDir,
					FracSize:          16 * uint64(units.MiB),
					TotalSize:         1 * uint64(units.GiB),
					OffloadingEnabled: tt.offloading,
					Fraction:          frac.Config{},
				}),
				API: APIConfig{
					Search: SearchConfig{
						WorkersCount:          2,
						FractionsPerIteration: 2,
					},
				},
			}

			store, err := NewStore(t.Context(), cfg, nil, testMappingProvider{}, tt.skipMasks)
			require.NoError(t, err)
			t.Cleanup(store.Stop)

			require.Equal(t, tt.want, store.Config.FracManager.OffloadingEnabled)
		})
	}
}
