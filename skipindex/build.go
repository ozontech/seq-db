package skipindex

import (
	"fmt"
	"io"
	"iter"
	"os"

	"github.com/axiomhq/hyperloglog"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/fracmanager"
	"github.com/ozontech/seq-db/util"
	"github.com/ozontech/seq-db/util/blockedbloom"
)

type tokenSource interface {
	FieldTokens(string) iter.Seq[[]byte]
}

type fractionSource interface {
	Epochs() map[uint64]uint64
	OldestOpenEpoch() uint64
	AcquireEpoch(uint64) ([]tokenSource, func(), bool)
}

type fracManagerSource struct {
	*fracmanager.FracManager
}

func (s fracManagerSource) AcquireEpoch(epoch uint64) ([]tokenSource, func(), bool) {
	fractions, release, ok := s.FracManager.AcquireEpoch(epoch)

	sources := make([]tokenSource, 0, len(fractions))
	for _, f := range fractions {
		sources = append(sources, sealed.NewSealedSource(f))
	}

	return sources, release, ok
}

func (b *Builder) build(epoch uint64, sources []tokenSource) (int64, error) {
	tmp := b.epochBasePath(epoch) + consts.SkipIndexTmpFileSuffix

	f, err := os.Create(tmp)
	if err != nil {
		return 0, err
	}
	defer os.Remove(tmp)
	defer f.Close()

	size, err := writeIndex(f, epoch, b.cfg.Fields, sources)
	if err != nil {
		return 0, err
	}

	if err := f.Sync(); err != nil {
		return 0, err
	}

	if err := f.Close(); err != nil {
		return 0, err
	}

	if err := util.DurableRenameFile(tmp, b.epochPath(epoch)); err != nil {
		return 0, err
	}

	return size, nil
}

func writeIndex(
	file *os.File, epoch uint64,
	fields []Field, sources []tokenSource,
) (int64, error) {
	size := directorySize(fields)

	prefix := make([]byte, firstSectionOffset(size))
	directory := prefix[headerSize : headerSize+size]
	entry := directory

	offset, err := file.Seek(int64(len(prefix)), io.SeekStart)
	if err != nil {
		return 0, err
	}

	for _, field := range fields {
		filter, err := buildFilter(sources, field)
		if err != nil {
			return 0, fmt.Errorf("build field %q: %w", field.Name, err)
		}

		written, err := filter.WriteTo(file)
		if err != nil {
			return 0, fmt.Errorf("write field %q: %w", field.Name, err)
		}

		s := section{field: field, offset: offset, size: written}
		entry = s.putEntry(entry)
		offset += written
	}

	putHeader(prefix[:headerSize], directory, epoch)
	if _, err := file.WriteAt(prefix, 0); err != nil {
		return 0, fmt.Errorf("write skip index directory: %w", err)
	}

	return offset, nil
}

func buildFilter(sources []tokenSource, field Field) (*blockedbloom.Filter, error) {
	sketch := hyperloglog.New14()
	scanHashes(sources, field, sketch.InsertHash)

	count := sketch.Estimate()
	filter, err := blockedbloom.New(count, field.FalsePositiveRate)
	if err != nil {
		return nil, err
	}

	scanHashes(sources, field, filter.Add)
	return filter, nil
}

func scanHashes(sources []tokenSource, field Field, consume func(uint64)) {
	gramSize := uint64(field.GramSize)
	for _, source := range sources {
		for value := range source.FieldTokens(field.Name) {
			if gramSize == 0 {
				consume(blockedbloom.HashKey(value))
				continue
			}

			if gramSize > uint64(len(value)) {
				continue
			}

			n := int(gramSize)
			for start := 0; start <= len(value)-n; start++ {
				consume(blockedbloom.HashKey(value[start : start+n]))
			}
		}
	}
}
