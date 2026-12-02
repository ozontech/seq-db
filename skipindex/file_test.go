package skipindex

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/util/blockedbloom"
)

func TestEpochFile(t *testing.T) {
	const epoch = 42

	fields := []Field{
		{Name: "trace_id", FalsePositiveRate: 0.001},
		{Name: "service", FalsePositiveRate: 0.01},
		{Name: "request", GramSize: 4, FalsePositiveRate: 0.05},
	}

	tokens := make([]string, 1000)
	for i := range tokens {
		tokens[i] = fmt.Sprintf("token-%04d", i)
	}

	b := Builder{cfg: Config{DataDir: t.TempDir(), Fields: fields}}
	_, err := b.build(epoch, []tokenSource{&testLocal{tokens: tokens}})
	require.NoError(t, err)

	raw, err := os.ReadFile(b.epochPath(epoch))
	require.NoError(t, err)

	index, err := Open(b.epochPath(epoch))
	require.NoError(t, err)
	defer index.Close()

	t.Run("roundtrip", func(t *testing.T) {
		// The epoch is read back from the header.
		assert.Equal(t, uint64(epoch), index.Epoch())

		for _, field := range fields {
			metadata, reader, err := index.Filter(field.Name)
			require.NoError(t, err)
			// Field parameters are read back from the directory.
			assert.Equal(t, field, metadata)

			for _, token := range tokens {
				keys := []string{token}
				if n := int(field.GramSize); n > 0 {
					keys = keys[:0]
					for i := 0; i+n <= len(token); i++ {
						keys = append(keys, token[i:i+n])
					}
				}

				for _, key := range keys {
					ok, err := reader.MayContain(blockedbloom.HashKey([]byte(key)))
					require.NoError(t, err)
					// Every key written to the file is found after it is opened.
					assert.True(t, ok, "%s: %s", field.Name, key)
				}
			}
		}
	})

	t.Run("missing_field", func(t *testing.T) {
		_, reader, err := index.Filter("missing")
		require.NoError(t, err)
		// A field without a section has no filter, which is not an error.
		assert.Nil(t, reader)
	})

	t.Run("invalid", func(t *testing.T) {
		flip := func(offset int) func([]byte) []byte {
			return func(data []byte) []byte {
				data[offset] ^= 1
				return data
			}
		}

		for _, tc := range []struct {
			name   string
			mutate func([]byte) []byte
		}{
			{"magic", flip(offsetFileMagic)},
			{"epoch", flip(offsetFileEpoch)},
			{"directory_size", flip(offsetFileDirectorySize)},
			{"checksum", flip(offsetFileChecksum)},
			{"directory", flip(headerSize + entrySize)},
			{"truncated_header", func(data []byte) []byte { return data[:headerSize-1] }},
			{"truncated_section", func(data []byte) []byte { return data[:len(data)-1] }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "corrupt")
				data := tc.mutate(append([]byte(nil), raw...))
				require.NoError(t, os.WriteFile(path, data, 0o600))

				_, err := Open(path)
				// A corrupted or truncated file is rejected as invalid.
				assert.ErrorIs(t, err, errInvalidFile)
			})
		}
	})

	t.Run("unknown_version", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "version")
		data := append([]byte(nil), raw...)
		data[offsetFileVersion]++
		require.NoError(t, os.WriteFile(path, data, 0o600))

		_, err := Open(path)
		require.Error(t, err)
		// A file of another version is not corrupted, so it is not reported as invalid.
		assert.NotErrorIs(t, err, errInvalidFile)
	})
}
