package node

import (
	"github.com/ozontech/seq-db/resources"
)

type TreeArena struct {
	releases resources.CallStack
	uint32s  resources.SliceOnBytes[uint32]
}

func NewTreeArena() *TreeArena {
	a := &TreeArena{}
	a.uint32s = resources.NewUint32s(&a.releases)
	return a
}

func (a *TreeArena) Uint32s(size int) []uint32 {
	return a.uint32s.GetSlice(size)
}

func (a *TreeArena) Scope() *TreeArena {
	sub := &TreeArena{}
	sub.uint32s = resources.NewUint32s(&sub.releases)
	a.releases.Defer(sub.Release)
	return sub
}

func (a *TreeArena) Release() {
	a.releases.CallAll()
}
