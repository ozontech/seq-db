package mappingprovider

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/seq"
)

const initialMappingData = `mapping-list:
  - name: "k8s_pod"
    type: "keyword"
`

const changedMappingData = `mapping-list:
  - name: "k8s_pod"
    type: "keyword"
  - name: "trace_id"
    type: "keyword"
`

func TestMappingProvider(t *testing.T) {
	dir := t.TempDir()
	mappingFilePath := filepath.Join(dir, "mappings.yaml")

	err := os.WriteFile(mappingFilePath, []byte(initialMappingData), 0o644)
	require.NoError(t, err)

	mappingProvider, err := New(mappingFilePath, WithUpdatePeriod(100*time.Millisecond))
	require.NoError(t, err)

	assert.Equal(t, seq.Mapping{"k8s_pod": seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0)}, mappingProvider.GetMapping())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mappingProvider.WatchUpdates(ctx)

	err = os.WriteFile(mappingFilePath, []byte(changedMappingData), 0o644)
	require.NoError(t, err)

	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, seq.Mapping{
			"k8s_pod":  seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
			"trace_id": seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		}, mappingProvider.GetMapping())
	}, 5*time.Second, 500*time.Millisecond)
}

func TestMappingProviderSortingKeywordField(t *testing.T) {
	keyword := seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0)
	keywordMapping := seq.Mapping{"k8s_pod": keyword}
	for _, tc := range []struct {
		name      string
		mapping   seq.Mapping
		field     string
		indexAll  bool
		expectErr bool
		expected  seq.Mapping
	}{
		{name: "keyword", mapping: keywordMapping, field: "k8s_pod", expected: keywordMapping},
		{name: "missing", mapping: keywordMapping, field: "service", expected: seq.Mapping{"k8s_pod": keyword, "service": keyword}},
		{name: "text", mapping: seq.Mapping{"k8s_pod": seq.NewSingleType(seq.TokenizerTypeText, "", 0)}, field: "k8s_pod", expectErr: true},
		{name: "path", mapping: seq.Mapping{"k8s_pod": seq.NewSingleType(seq.TokenizerTypePath, "", 0)}, field: "k8s_pod", expectErr: true},
		{name: "sorting disabled", mapping: keywordMapping, expected: keywordMapping},
		{name: "index all", field: "service", indexAll: true},
		{name: "index all with mapping", mapping: keywordMapping, field: "service", indexAll: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := New("", WithMapping(tc.mapping), WithSortingKeywordField(tc.field), WithIndexAllFields(tc.indexAll))
			if tc.expectErr {
				require.ErrorContains(t, err, "must have type keyword")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.expected, p.GetMapping())
		})
	}
	assert.Equal(t, seq.Mapping{"k8s_pod": keyword}, keywordMapping)
}

func newSortingProvider(t *testing.T) (*MappingProvider, string) {
	path := filepath.Join(t.TempDir(), "mapping.yaml")
	require.NoError(t, os.WriteFile(path, []byte(initialMappingData), 0o600))
	p, err := New(path, WithSortingKeywordField("k8s_pod"))
	require.NoError(t, err)
	return p, path
}

func TestMappingProviderReloadRejectsNonKeywordSortingField(t *testing.T) {
	p, path := newSortingProvider(t)
	original, checksum := p.GetMapping(), p.checksum

	require.NoError(t, os.WriteFile(path, []byte(strings.ReplaceAll(initialMappingData, "keyword", "text")), 0o600))
	p.reloadMapping()

	require.Equal(t, original, p.GetMapping())
	require.Equal(t, checksum, p.checksum)
}

func TestMappingProviderReloadAddsMissingSortingField(t *testing.T) {
	p, path := newSortingProvider(t)

	require.NoError(t, os.WriteFile(path, []byte(strings.ReplaceAll(initialMappingData, "k8s_pod", "service")), 0o600))
	p.reloadMapping()

	keyword := seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0)
	expected := seq.Mapping{"service": keyword, "k8s_pod": keyword}
	require.Equal(t, expected, p.GetMapping())
	require.Equal(t, seq.NewRawMapping(expected).GetRawMappingBytes(), p.GetRawMapping().GetRawMappingBytes())
}
