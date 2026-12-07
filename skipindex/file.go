package skipindex

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/ozontech/seq-db/util/blockedbloom"
)

const epochFilePrefix = "epoch-"

type EpochFile struct {
	file     *os.File
	size     int64
	epoch    uint64
	sections map[string]section

	mu      sync.RWMutex
	readers map[string]*blockedbloom.BlockReader
}

func Open(path string) (*EpochFile, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}

	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, err
	}

	epoch, sections, err := readDirectory(file, info.Size())
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("open skip index %q: %w", path, err)
	}

	return &EpochFile{
		file:     file,
		size:     info.Size(),
		epoch:    epoch,
		sections: sections,
		readers:  make(map[string]*blockedbloom.BlockReader, len(sections)),
	}, nil
}

func (f *EpochFile) Close() error {
	return f.file.Close()
}

func (f *EpochFile) Epoch() uint64 {
	return f.epoch
}

func (f *EpochFile) Size() uint64 {
	return uint64(f.size)
}

func (f *EpochFile) Filter(field string) (Field, *blockedbloom.BlockReader, error) {
	s, ok := f.sections[field]
	if !ok {
		return Field{}, nil, nil
	}

	f.mu.RLock()
	reader, ok := f.readers[field]
	f.mu.RUnlock()

	if ok {
		return s.field, reader, nil
	}

	reader, err := f.openReader(s)
	if err != nil {
		return Field{}, nil, fmt.Errorf(
			"open skip index field %q: %w",
			field, err,
		)
	}

	return s.field, reader, nil
}

func (f *EpochFile) openReader(s section) (*blockedbloom.BlockReader, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if reader, ok := f.readers[s.field.Name]; ok {
		return reader, nil
	}

	reader, err := blockedbloom.Open(io.NewSectionReader(f.file, s.offset, s.size))
	if err != nil {
		return nil, err
	}

	f.readers[s.field.Name] = reader
	return reader, nil
}

func readDirectory(file *os.File, fileSize int64) (uint64, map[string]section, error) {
	if fileSize < headerSize {
		return 0, nil, fmt.Errorf("%w: truncated header", errInvalidFile)
	}

	var header [headerSize]byte
	if _, err := io.ReadFull(file, header[:]); err != nil {
		return 0, nil, fmt.Errorf("read header: %w", err)
	}

	epoch, size, err := decodeHeader(header)
	if err != nil {
		return 0, nil, err
	}

	if int64(headerSize+size) > fileSize {
		return 0, nil, fmt.Errorf("%w: truncated directory", errInvalidFile)
	}

	directory := make([]byte, size)
	if _, err := io.ReadFull(file, directory); err != nil {
		return 0, nil, fmt.Errorf("read directory: %w", err)
	}

	want := binary.LittleEndian.Uint32(header[offsetFileChecksum:])
	if directoryChecksum(header[:], directory) != want {
		return 0, nil, fmt.Errorf("%w: directory checksum mismatch", errInvalidFile)
	}

	offset := int64(firstSectionOffset(size))
	sections, err := readSections(directory, offset, fileSize)

	return epoch, sections, err
}

func readSections(data []byte, offset, fileSize int64) (map[string]section, error) {
	sections := make(map[string]section)

	for len(data) > 0 {
		s, rest, err := decodeSection(data)
		if err != nil {
			return nil, err
		}

		name := s.field.Name
		valid := s.offset == offset &&
			s.size > 0 &&
			s.size%sectionAlignment == 0 &&
			s.size <= fileSize-offset

		if !valid {
			return nil, fmt.Errorf(
				"%w: invalid section bounds for field %q",
				errInvalidFile, name,
			)
		}

		sections[name] = s
		offset += s.size

		data = rest
	}

	if offset != fileSize {
		return nil, fmt.Errorf("%w: invalid file size", errInvalidFile)
	}

	return sections, nil
}
