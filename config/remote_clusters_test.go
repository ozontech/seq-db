package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRemoteClusters(t *testing.T) {
	t.Parallel()
	cfg, err := Parse(createCfgFile(t, `mapping:
  path: mapping.yaml
remote_clusters:
  max_concurrent_clusters: 3
  fail_partial_response: true
  clusters:
    z22:
      addresses: ["store-a:9004", "store-b:9004"]
    z504:
      addresses: ["store-c:9004"]
      read_path:
        strategy: random
`))
	require.NoError(t, err)
	require.NoError(t, cfg.Validate("proxy"))
	require.Equal(t, 3, cfg.RemoteClusters.MaxConcurrentClusters)
	require.True(t, cfg.RemoteClusters.FailPartialResponse)
	require.Len(t, cfg.RemoteClusters.Clusters, 2)
	require.Equal(t, []string{"store-a:9004", "store-b:9004"}, cfg.RemoteClusters.Clusters["z22"].Addresses)
	require.Equal(t, "first_available", cfg.RemoteClusters.Clusters["z22"].ReadPath.Strategy)
	require.Equal(t, "random", cfg.RemoteClusters.Clusters["z504"].ReadPath.Strategy)
}

func TestRemoteClustersValidation(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		yaml string
		err  string
	}{
		{name: "negative concurrency", yaml: "  max_concurrent_clusters: -1\n", err: "max_concurrent_clusters"},
		{name: "no addresses", yaml: "  clusters:\n    z22: {}\n", err: "addresses"},
		{name: "invalid strategy", yaml: "  clusters:\n    z22:\n      addresses: [store-a:9004]\n      read_path:\n        strategy: parallel\n", err: "strategy"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			text := "mapping:\n  path: mapping.yaml\nremote_clusters:\n" + test.yaml
			cfg, err := Parse(createCfgFile(t, text))
			require.NoError(t, err)
			require.ErrorContains(t, cfg.Validate("proxy"), test.err)
		})
	}
}

func TestRemoteClustersRequireSeparateProxy(t *testing.T) {
	t.Parallel()
	cfg, err := Parse(createCfgFile(t, `mapping:
  path: auto
remote_clusters:
  clusters:
    z22:
      addresses: ["store-a:9004"]
`))
	require.NoError(t, err)
	require.NoError(t, cfg.Validate("proxy"))
	require.ErrorContains(t, cfg.Validate("single"), "remote_clusters")
	require.ErrorContains(t, cfg.Validate("store"), "remote_clusters")

	cfg.Cluster.HotStores = []string{"local:9004"}
	require.ErrorContains(t, cfg.Validate("proxy"), "cannot be combined")
}
