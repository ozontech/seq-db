package fracmanager

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/ozontech/seq-db/config"
)

func TestDefaultCacheWeights(t *testing.T) {
	cm := NewCacheMaintainer(103_000, nil)
	for name, weight := range map[string]uint64{
		"index":       3,
		"mids":        8,
		"token_table": 8,
		"expr_tids":   3,
		"tokens":      36,
		"lids":        37,
		"docblock":    8,
	} {
		assert.Equal(t, weight*900, cm.layers[name].cleaner.SizeLimit(), name)
	}
}

func TestCacheWeights(t *testing.T) {
	weights := config.CacheWeights{
		Index:          1,
		MIDsRIDsParams: 2,
		TokenTable:     3,
		ExprTIDs:       4,
		Tokens:         5,
		LIDs:           6,
		DocBlock:       7,
	}
	cm := newCacheMaintainer(28_000, weights, nil)
	assert.Len(t, cm.cleaners, 7)
	for i, name := range []string{"index", "mids", "token_table", "expr_tids", "tokens", "lids", "docblock"} {
		assert.Equal(t, uint64(i+1)*900, cm.layers[name].cleaner.SizeLimit(), name)
	}
	assert.Same(t, cm.layers["mids"].cleaner, cm.layers["rids"].cleaner)
	assert.Same(t, cm.layers["mids"].cleaner, cm.layers["params"].cleaner)
}
