package indexer

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/tokenizer"
)

type MetaDataSuite struct {
	suite.Suite
}

func TestMetaDataSuite(t *testing.T) {
	suite.Run(t, new(MetaDataSuite))
}

func (s *MetaDataSuite) TestLazyRoundTrip() {
	src := MetaData{
		ID:   seq.ID{MID: 0x1122334455667788, RID: 0x99AABBCCDDEEFF00},
		Size: 12345,
		Tokens: []tokenizer.MetaToken{
			{Key: []byte("level"), Value: []byte("error")},
			{Key: []byte("service"), Value: []byte("seq-db")},
			{Key: []byte("_all_"), Value: []byte("seq-db error")},
		},
	}

	bin := src.MarshalTo(nil)

	var lazy MetaData
	require.NoError(s.T(), lazy.Unmarshal(bin))
	require.Equal(s.T(), src.ID, lazy.ID)
	require.Equal(s.T(), src.Size, lazy.Size)
	require.Equal(s.T(), uint32(len(src.Tokens)), lazy.TokensCount())

	var got []tokenizer.MetaToken
	require.NoError(s.T(), lazy.DecodeTokens(func(key, val []byte) error {
		got = append(got, tokenizer.MetaToken{Key: slices.Clone(key), Value: slices.Clone(val)})
		return nil
	}))
	require.Equal(s.T(), src.Tokens, got)
}

func (s *MetaDataSuite) TestLazyRejectsLegacyVersion() {
	bin := MarshalToWithVersion(metaDataVersion1)

	var lazy MetaData
	require.ErrorContains(s.T(), lazy.Unmarshal(bin), "no longer supported")
}

func (s *MetaDataSuite) TestLazyRejectsGarbage() {
	var lazy MetaData
	require.Error(s.T(), lazy.Unmarshal([]byte{1, 2, 3}))
}

func MarshalToWithVersion(version uint16) []byte {
	m := MetaData{ID: seq.ID{MID: 1, RID: 2}, Size: 3, Tokens: []tokenizer.MetaToken{
		{Key: []byte("k"), Value: []byte("v")},
	}}
	b := m.MarshalTo(nil)
	b[2] = byte(version)
	b[3] = byte(version >> 8)
	return b
}
