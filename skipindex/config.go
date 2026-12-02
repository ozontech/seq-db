package skipindex

import "time"

type Config struct {
	Enabled bool
	DataDir string

	BuildDelay   time.Duration
	TickInterval time.Duration

	Retention time.Duration
	TotalSize uint64

	Fields []Field
}

type Field struct {
	Name              string
	GramSize          uint32
	FalsePositiveRate float64
}
