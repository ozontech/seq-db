package skipmaskmanager

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/seq"
)

type testMappingProvider struct{}

func (testMappingProvider) GetMapping() seq.Mapping {
	return seq.Mapping{
		"service": seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
	}
}

func testMaskParams(query string) SkipMaskParams {
	return SkipMaskParams{Query: query, From: 0, To: 10}
}

func testSkipMaskID(params SkipMaskParams) string {
	sum := sha256.Sum256([]byte(params.String()))
	return hex.EncodeToString(sum[:])
}

func TestNewSkipMask(t *testing.T) {
	params := testMaskParams("service:hidden")

	sm, err := newSkipMask(params)
	require.NoError(t, err)

	sum := sha256.Sum256([]byte("service:hidden_0_10"))
	require.Equal(t, hex.EncodeToString(sum[:]), sm.MaskID())

	same, err := newSkipMask(params)
	require.NoError(t, err)
	require.Equal(t, sm.MaskID(), same.MaskID())

	other, err := newSkipMask(testMaskParams("service:visible"))
	require.NoError(t, err)
	require.NotEqual(t, sm.MaskID(), other.MaskID())
}

func TestNewSkipMaskInvalid(t *testing.T) {
	tests := []struct {
		name   string
		params SkipMaskParams
	}{
		{
			name:   "empty query",
			params: SkipMaskParams{From: 0, To: 10},
		},
		{
			name:   "from equals to",
			params: SkipMaskParams{Query: "service:hidden", From: 10, To: 10},
		},
		{
			name:   "from greater than to",
			params: SkipMaskParams{Query: "service:hidden", From: 20, To: 10},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := newSkipMask(tt.params)
			require.Error(t, err)
		})
	}
}
