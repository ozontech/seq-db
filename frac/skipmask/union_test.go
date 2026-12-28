package skipmask

import (
	"bytes"
	"io/fs"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
)

type memFile struct {
	*bytes.Reader
	name string
}

func newMemFile(name string, data []byte) *memFile {
	return &memFile{Reader: bytes.NewReader(data), name: name}
}

func (f *memFile) Name() string { return f.name }

func (f *memFile) Stat() (fs.FileInfo, error) {
	return memFileInfo{name: f.name, size: f.Reader.Size()}, nil
}

func (f *memFile) Close() error { return nil }

type memFileInfo struct {
	name string
	size int64
}

func (i memFileInfo) Name() string       { return i.name }
func (i memFileInfo) Size() int64        { return i.size }
func (i memFileInfo) Mode() fs.FileMode  { return 0 }
func (i memFileInfo) ModTime() time.Time { return time.Time{} }
func (i memFileInfo) IsDir() bool        { return false }
func (i memFileInfo) Sys() any           { return nil }

func TestReadAll(t *testing.T) {
	t.Parallel()

	lids := []seq.LID{1, 5, MaxLIDsBlockLen + 3}

	tests := []struct {
		name string
		file *memFile

		want    []seq.LID
		wantErr string
	}{
		{
			name:    "corrupted_union",
			file:    newMemFile("seq-db-test.skipmask", MarshalSkipMask(nil, &SkipMaskBinIn{LIDs: lids})[:7]),
			wantErr: "corrupted skip mask",
		},
		{
			name: "valid_union",
			file: newMemFile("seq-db-test.skipmask", MarshalSkipMask(nil, &SkipMaskBinIn{LIDs: lids})),
			want: lids,
		},
		{
			name: "empty_union",
			file: newMemFile("seq-db-test.skipmask", MarshalSkipMask(nil, &SkipMaskBinIn{})),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, err := ReadAll(tc.file, storage.NewReadLimiter(1, nil))

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
