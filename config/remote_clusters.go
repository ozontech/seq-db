package config

import (
	"cmp"
	"fmt"
	"strings"
)

type RemoteClusters struct {
	MaxConcurrentClusters int                `config:"max_concurrent_clusters" default:"10"`
	FailPartialResponse   bool               `config:"fail_partial_response"`
	Clusters              map[string]Cluster `config:"clusters"`
}

type Cluster struct {
	Addresses []string `config:"addresses"`
	ReadPath  struct {
		Strategy string `config:"strategy"`
	} `config:"read_path"`
}

func (c *RemoteClusters) setDefaults() {
	for alias, cluster := range c.Clusters {
		cluster.ReadPath.Strategy = cmp.Or(cluster.ReadPath.Strategy, "first_available")
		c.Clusters[alias] = cluster
	}
}

func (c *RemoteClusters) validate() error {
	if c.MaxConcurrentClusters <= 0 {
		return fmt.Errorf("remote_clusters.max_concurrent_clusters must be greater than zero")
	}
	for alias, cluster := range c.Clusters {
		if strings.TrimSpace(alias) == "" {
			return fmt.Errorf("remote_clusters: cluster alias must not be empty")
		}
		if len(cluster.Addresses) == 0 {
			return fmt.Errorf("remote_clusters.clusters.%s.addresses must not be empty", alias)
		}
		for _, address := range cluster.Addresses {
			if strings.TrimSpace(address) == "" {
				return fmt.Errorf("remote_clusters.clusters.%s.addresses contains an empty address", alias)
			}
		}
		switch cluster.ReadPath.Strategy {
		case "random", "first_available":
		default:
			return fmt.Errorf("remote_clusters.clusters.%s.read_path.strategy must be random or first_available", alias)
		}
	}
	return nil
}
