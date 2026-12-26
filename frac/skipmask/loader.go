package skipmask

import (
	"encoding/binary"
	"fmt"
	"io"

	"github.com/RoaringBitmap/roaring/v2"

	"github.com/ozontech/seq-db/cache"
	"github.com/ozontech/seq-db/storage"
)

type Loader struct {
	file         storage.ImmutableFile
	headers      []BlockHeader
	headersCache *cache.ConcurrentCache[[]BlockHeader]
	cashKey      uint32
}

func NewLoader(file storage.ImmutableFile, headersCache *cache.ConcurrentCache[[]BlockHeader]) *Loader {
	return &Loader{
		file:         file,
		headersCache: headersCache,
		cashKey:      HashFilePath(file.Name()),
	}
}

func (l *Loader) GetHeaders() ([]BlockHeader, error) {
	return l.headersCache.Get(l.cashKey, l)
}

func (l *Loader) Load(uint32) ([]BlockHeader, int, error) {
	headers, err := l.loadHeaders()
	if err != nil {
		return headers, 0, err
	}
	size := len(headers) * int(BlockHeaderSizeBytes)
	return headers, size, nil
}

func (l *Loader) loadHeaders() ([]BlockHeader, error) {
	numBuf := make([]byte, 1+4) // block version 1 byte + number of blocks 4 bytes
	n, err := l.file.ReadAt(numBuf, 0)
	if err != nil {
		return nil, fmt.Errorf("can't read headers from disk: %s", err.Error())
	}
	if n == 0 {
		return nil, fmt.Errorf("can't read headers from disk: n=0")
	}

	version := skipMaskBinVersion(numBuf[0])
	if _, ok := availableVersions[version]; !ok {
		return nil, fmt.Errorf("invalid LIDs binary version: %d", version)
	}

	headersPos := n
	numberOfBlocks := binary.LittleEndian.Uint32(numBuf[1:])
	headersBuf := make([]byte, numberOfBlocks*uint32(BlockHeaderSizeBytes))

	n, err = l.file.ReadAt(headersBuf, int64(headersPos))
	if err != nil && err != io.EOF {
		return nil, fmt.Errorf("can't read headers, %s", err.Error())
	}
	if n != len(headersBuf) {
		return nil, fmt.Errorf("can't read headers, read=%d, requested=%d", n, len(headersBuf))
	}

	headers := make([]BlockHeader, 0, numberOfBlocks)
	for range numberOfBlocks {
		header := BlockHeader{}
		headersBuf, err = header.unmarshal(headersBuf)
		if err != nil {
			return nil, fmt.Errorf("can't unmarshal lids header: %s", err)
		}
		headers = append(headers, header)
	}

	if len(headersBuf) > 0 {
		return nil, fmt.Errorf("unexpected tail when unmarshaling LIDs headers")
	}

	return headers, nil
}

func (l *Loader) LoadBlock(index int, add func(uint32)) error {
	if err := l.ensureHeaders(); err != nil {
		return err
	}

	if len(l.headers) < index+1 {
		return fmt.Errorf("can't load block: headers len=%d, index=%d", len(l.headers), index)
	}

	header := l.headers[index]

	blockBuf := make([]byte, header.Size)
	n, err := l.file.ReadAt(blockBuf, int64(header.Offset))
	if err != nil {
		return err
	}
	if n != len(blockBuf) {
		return fmt.Errorf("can't read lids block, read=%d, requested=%d", n, len(blockBuf))
	}

	blockBuf, err = unmarshalLIDsBlock(blockBuf, header, add)
	if err != nil {
		return err
	}

	if len(blockBuf) > 0 {
		return fmt.Errorf("unexpected tail when unmarshaling LIDs block")
	}

	return nil
}

func (l *Loader) LoadToBitmap(bitmap *roaring.Bitmap, minLID, maxLID uint32) error {
	if err := l.ensureHeaders(); err != nil {
		return err
	}

	for i, header := range l.headers {
		if header.MaxLID < minLID || header.MinLID > maxLID {
			continue
		}

		err := l.LoadBlock(i, func(lid uint32) {
			bitmap.Add(lid)
		})
		if err != nil {
			return err
		}
	}

	return nil
}

func (l *Loader) ensureHeaders() error {
	if l.headers == nil {
		headers, err := l.GetHeaders()
		if err != nil {
			return err
		}
		l.headers = headers
	}

	return nil
}
