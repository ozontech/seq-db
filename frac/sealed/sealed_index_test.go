package sealed

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/ozontech/seq-db/node"
	"github.com/ozontech/seq-db/seq"
)

func TestTokenKeyHash(t *testing.T) {
	a := assert.New(t)

	// stable within the process
	a.Equal(tokenKeyHash("service:api-gateway"), tokenKeyHash("service:api-gateway"))

	// different keys hash differently (sampling, not a proof)
	a.NotEqual(tokenKeyHash("service:api"), tokenKeyHash("service:api2"))
	a.NotEqual(tokenKeyHash("msg:*timeout"), tokenKeyHash("msg:timeout*"))
}

func TestAllLIDs(t *testing.T) {
	ti := &sealedTokenIndex{docsTotal: 5}
	read := func(n node.Node) []uint32 {
		var res []uint32
		for lid := n.Next(); !lid.IsNull(); lid = n.Next() {
			res = append(res, lid.Unpack())
		}
		return res
	}

	assert.Equal(t, []uint32{1, 2, 3, 4, 5}, read(ti.allLIDs(0, 10, seq.DocsOrderDesc)))
	assert.Equal(t, []uint32{4, 3, 2}, read(ti.allLIDs(2, 4, seq.DocsOrderAsc)))
	assert.Empty(t, read(ti.allLIDs(4, 3, seq.DocsOrderDesc)))
}
