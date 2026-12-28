package skipindex

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
)

// Skip index header format: MMMM : VVVV : EEEE-EEEE : DDDD : CCCC
// Directory entry format:   OOOO-OOOO : SSSS-SSSS : FFFF-FFFF : GGGG : NNNN
//                           followed by N bytes of field name
// Multi-byte integers are little-endian.

const (
	fileMagic   = "SKIP"
	fileVersion = 1
)

const (
	offsetFileMagic         = 0  // 4 bytes (M) Magic
	offsetFileVersion       = 4  // 4 bytes (V) Version
	offsetFileEpoch         = 8  // 8 bytes (E) Epoch
	offsetFileDirectorySize = 16 // 4 bytes (D) Directory size
	offsetFileChecksum      = 20 // 4 bytes (C) Header and directory checksum
)

const (
	offsetEntrySectionOffset = 0  // 8 bytes (O) Section offset
	offsetEntrySectionSize   = 8  // 8 bytes (S) Section size
	offsetEntryFPR           = 16 // 8 bytes (F) False positive rate
	offsetEntryGramSize      = 24 // 4 bytes (G) Gram size
	offsetEntryNameSize      = 28 // 4 bytes (N) Field name size
)

const (
	headerSize       = 24
	entrySize        = 32
	sectionAlignment = 4096
	maxDirectorySize = 1 << 20
)

var errInvalidFile = errors.New("invalid skip index file")

type section struct {
	field  Field
	offset int64
	size   int64
}

func directorySize(fields []Field) int {
	var size int
	for _, field := range fields {
		size += entrySize + len(field.Name)
	}
	return size
}

func firstSectionOffset(directorySize int) int {
	directoryEnd := headerSize + directorySize
	// Directory is padded until [sectionAlignment].
	return (directoryEnd + sectionAlignment - 1) / sectionAlignment * sectionAlignment
}

func putHeader(header, directory []byte, epoch uint64) {
	copy(header[offsetFileMagic:], fileMagic)

	binary.LittleEndian.PutUint32(header[offsetFileVersion:], fileVersion)
	binary.LittleEndian.PutUint64(header[offsetFileEpoch:], epoch)
	binary.LittleEndian.PutUint32(header[offsetFileDirectorySize:], uint32(len(directory)))

	checksum := directoryChecksum(header, directory)
	binary.LittleEndian.PutUint32(header[offsetFileChecksum:], checksum)
}

func (s section) putEntry(entry []byte) []byte {
	binary.LittleEndian.PutUint64(entry[offsetEntrySectionOffset:], uint64(s.offset))
	binary.LittleEndian.PutUint64(entry[offsetEntrySectionSize:], uint64(s.size))
	binary.LittleEndian.PutUint64(entry[offsetEntryFPR:], math.Float64bits(s.field.FalsePositiveRate))
	binary.LittleEndian.PutUint32(entry[offsetEntryGramSize:], s.field.GramSize)
	binary.LittleEndian.PutUint32(entry[offsetEntryNameSize:], uint32(len(s.field.Name)))

	n := copy(entry[entrySize:], s.field.Name)
	return entry[entrySize+n:]
}

func directoryChecksum(header, directory []byte) uint32 {
	checksum := crc32.ChecksumIEEE(header[:offsetFileChecksum])
	return crc32.Update(checksum, crc32.IEEETable, directory)
}

func decodeHeader(header [headerSize]byte) (uint64, int, error) {
	if string(header[offsetFileMagic:offsetFileVersion]) != fileMagic {
		return 0, 0, fmt.Errorf("%w: invalid magic", errInvalidFile)
	}

	version := binary.LittleEndian.Uint32(header[offsetFileVersion:])
	if version != fileVersion {
		return 0, 0, fmt.Errorf("unsupported skip index version %d", version)
	}

	epoch := binary.LittleEndian.Uint64(header[offsetFileEpoch:])
	if epoch == 0 {
		return 0, 0, fmt.Errorf("%w: invalid epoch %d", errInvalidFile, epoch)
	}

	size := binary.LittleEndian.Uint32(header[offsetFileDirectorySize:])
	if size < entrySize || size > maxDirectorySize {
		return 0, 0, fmt.Errorf("%w: invalid directory size %d", errInvalidFile, size)
	}

	return epoch, int(size), nil
}

func decodeSection(entry []byte) (section, []byte, error) {
	if len(entry) < entrySize {
		return section{}, nil, fmt.Errorf(
			"%w: truncated directory entry",
			errInvalidFile,
		)
	}

	nameSize := binary.LittleEndian.Uint32(entry[offsetEntryNameSize:])
	if nameSize == 0 || nameSize > uint32(len(entry)-entrySize) {
		return section{}, nil, fmt.Errorf(
			"%w: invalid field name size %d",
			errInvalidFile, nameSize,
		)
	}

	nameEnd := entrySize + int(nameSize)
	fpr := binary.LittleEndian.Uint64(entry[offsetEntryFPR:])

	s := section{
		field: Field{
			Name:              string(entry[entrySize:nameEnd]),
			GramSize:          binary.LittleEndian.Uint32(entry[offsetEntryGramSize:]),
			FalsePositiveRate: math.Float64frombits(fpr),
		},
		offset: int64(binary.LittleEndian.Uint64(entry[offsetEntrySectionOffset:])),
		size:   int64(binary.LittleEndian.Uint64(entry[offsetEntrySectionSize:])),
	}

	return s, entry[nameEnd:], nil
}
