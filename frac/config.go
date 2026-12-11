package frac

type Config struct {
	Search SearchConfig

	EnableSortDocs bool
	SortDocsField  string
	KeepWalFile    bool
}

type SearchConfig struct {
	AggLimits         AggLimits
	QueryOptimization QueryOptimizationConfig
}

type AggLimits struct {
	MaxFieldTokens     int // MaxFieldTokens max AggQuery.Field uniq values to parse.
	MaxFieldValues     int // MaxFieldValues max AggQuery.Field uniq values to hold per aggregation request.
	MaxGroupTokens     int // MaxGroupTokens max AggQuery.GroupBy unique values.
	MaxTIDsPerFraction int // MaxTIDsPerFraction max number of tokens per fraction.
}

type QueryOptimizationConfig struct {
	BatchExecution        BatchExecutionConfig
	MaterializedColumnAgg MaterializedColumnAggConfig
	ReorderAndNodes       bool
}

type BatchExecutionConfig struct {
	Enabled bool
	// CostThreshold is the minimum estimated non-batched iteration
	// cost required to enable batch-at-a-time query evaluation.
	CostThreshold int
}

type MaterializedColumnAggConfig struct {
	Enabled bool
}
