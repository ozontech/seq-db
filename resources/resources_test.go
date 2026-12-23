package resources

import (
	"slices"
	"testing"
)

func TestSizedPoolCapacity(t *testing.T) {
	pool := NewSizedPool[int](8)

	for _, size := range []int{1, 100, 256, 257, 512, 1024} {
		data := pool.Get(size)
		if len(data) != size {
			t.Fatalf("len: got %d, want %d", len(data), size)
		}
		idx, want := index(uint(size))
		if cap(data) < want || cap(data) > 1<<(idx+9) {
			t.Fatalf("size %d: unexpected capacity %d", size, cap(data))
		}
	}
}

func TestSizedPoolOversize(t *testing.T) {
	pool := NewSizedPool[int](2)

	data := pool.Get(1 << 12)
	if len(data) != 1<<12 || cap(data) != 1<<12 {
		t.Fatalf("oversize: len %d, cap %d", len(data), cap(data))
	}
}

func TestSizedPoolPutNonBorderCapacity(t *testing.T) {
	pool := NewSizedPool[int](8)

	pool.Put(make([]int, 0, 300))

	data := pool.Get(100)
	if len(data) != 100 || cap(data) < 256 {
		t.Fatalf("len %d, cap %d", len(data), cap(data))
	}
}

func TestSliceOnBytes(t *testing.T) {
	releases := &CallStack{}
	uint32s := NewUint32s(releases)
	uint64s := NewUint64s(releases)

	a := uint32s.GetSlice(10)
	for i := range a {
		a[i] = uint32(i) * 0xDEADBEEF
	}
	b := uint64s.GetSlice(10)
	for i := range b {
		b[i] = uint64(i) * 0xDEADBEEFDEADBEEF
	}

	for i, v := range a {
		if v != uint32(i)*0xDEADBEEF {
			t.Fatalf("uint32s corrupted at %d", i)
		}
	}
	for i, v := range b {
		if v != uint64(i)*0xDEADBEEFDEADBEEF {
			t.Fatalf("uint64s corrupted at %d", i)
		}
	}
	releases.CallAll()
}

func TestCallStackOrder(t *testing.T) {
	var order []int
	s := &CallStack{}

	s.Defer(func() { order = append(order, 1) })
	s.Defer(func() { order = append(order, 2) })
	s.Defer(func() { order = append(order, 3) })

	s.CallAll()
	s.CallAll()

	if !slices.Equal(order, []int{3, 2, 1}) {
		t.Fatalf("LIFO order expected, got %v", order)
	}
}

func TestMapsPoolRelease(t *testing.T) {
	pool := &TypedPool[map[string]int]{}
	releases := &CallStack{}
	maps := NewMapsPool(pool, releases)

	m := maps.Alloc(4)
	m["k"] = 1
	releases.CallAll()

	if len(m) != 0 {
		t.Fatal("map must be cleared on release")
	}
}

func TestObjectsPoolReset(t *testing.T) {
	type obj struct{ v int }
	pool := &TypedPool[*obj]{}
	pool.Put(&obj{v: 7})

	releases := &CallStack{}
	objects := NewObjectsPool(pool, releases)

	o := objects.Get(
		func() *obj { return &obj{} },
		func(o *obj) { o.v = 0 },
	)
	if o.v != 0 {
		t.Fatal("pooled object must be reset")
	}
}
