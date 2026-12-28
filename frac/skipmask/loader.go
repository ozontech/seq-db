package skipmask

import (
	"encoding/binary"
	"fmt"
	"io"

	"github.com/RoaringBitmap/roaring/v2"

	"github.com/ozontech/seq-db/cache"
	"github.com/ozontech/seq-db/storage"
)

const headersCacheKey = 1

type Loader struct {
	file         storage.ImmutableFile
	limiter      *storage.ReadLimiter
	headers      []BlockHeader
	headersCache *cache.ConcurrentCache[[]BlockHeader]
	blocksCache  *cache.ConcurrentCache[[]uint32]
}

func NewLoader(
	file storage.ImmutableFile,
	limiter *storage.ReadLimiter,
	headersCache *cache.ConcurrentCache[[]BlockHeader],
	blocksCache *cache.ConcurrentCache[[]uint32],
) *Loader {
	return &Loader{
		file:         file,
		limiter:      limiter,
		headersCache: headersCache,
		blocksCache:  blocksCache,
	}
}

func (l *Loader) GetHeaders() ([]BlockHeader, error) {
	return l.headersCache.Get(headersCacheKey, l)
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
	n, err := l.readAt(numBuf, 0)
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
	headersBuf := make([]byte, uint64(numberOfBlocks)*uint64(BlockHeaderSizeBytes))

	n, err = l.readAt(headersBuf, int64(headersPos))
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

func (l *Loader) GetBlock(index int) ([]uint32, error) {
	if err := l.ensureHeaders(); err != nil {
		return nil, err
	}

	return l.blocksCache.Get(uint32(index), (*blockLoader)(l))
}

type blockLoader Loader

func (l *blockLoader) Load(index uint32) ([]uint32, int, error) {
	if len(l.headers) <= int(index) {
		return nil, 0, fmt.Errorf("can't load block: headers len=%d, index=%d", len(l.headers), index)
	}

	header := l.headers[index]

	blockBuf := make([]byte, header.Size)
	n, err := (*Loader)(l).readAt(blockBuf, int64(header.Offset))
	if err != nil {
		return nil, 0, err
	}
	if n != len(blockBuf) {
		return nil, 0, fmt.Errorf("can't read lids block, read=%d, requested=%d", n, len(blockBuf))
	}

	lids := make([]uint32, 0, header.Length)
	blockBuf, err = unmarshalLIDsBlock(blockBuf, header, func(lid uint32) {
		lids = append(lids, lid)
	})
	if err != nil {
		return nil, 0, err
	}

	if len(blockBuf) > 0 {
		return nil, 0, fmt.Errorf("unexpected tail when unmarshaling LIDs block")
	}

	return lids, len(lids) * int(sizeOfUint32), nil
}

func (l *Loader) LoadToBitmap(bitmap *roaring.Bitmap, minLID, maxLID uint32) error {
	if err := l.ensureHeaders(); err != nil {
		return err
	}

	for i, header := range l.headers {
		if header.MaxLID < minLID || header.MinLID > maxLID {
			continue
		}

		lids, err := l.GetBlock(i)
		if err != nil {
			return err
		}
		bitmap.AddMany(lids)
	}

	return nil
}

func (l *Loader) readAt(buf []byte, offset int64) (int, error) {
	return l.limiter.ReadAt(l.file, buf, offset)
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
