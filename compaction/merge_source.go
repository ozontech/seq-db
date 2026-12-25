package compaction

import (
	"bytes"
	"fmt"
	"io"
	"iter"
	"slices"
	"sync"

	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/seq"
)

type Source interface {
	frac.Source
	DocsReader() (io.ReadCloser, error)
	SkipMaskLIDs() ([]seq.LID, error)
}

type MergeSource struct {
	filename string

	// sources is a slice of [frac.Source]
	// which provide view into underlying fractions.
	sources []Source

	info     *frac.Info
	infoOnce sync.Once

	offsets     []uint64
	offsetsOnce sync.Once

	// docBlockCount is populated during [MergeSource.BlockOffsets] call.
	// This slice is used for changing block indexes in [seq.DocPos].
	docBlockCount []int

	// lidMapping describes the transformation of lids
	// after k-merge of several fractions.
	//
	// i-th index of [lidMapping] correponds to i-th fraction.
	// j-th index of i-th [lidMapping] corresponds to rename of j-th lid.
	lidMapping [][]uint32
}

func NewMergeSource(filename string, sources []Source) *MergeSource {
	lidMapping := make([][]uint32, len(sources))

	for i, src := range sources {
		lidMapping[i] = make(
			[]uint32,
			// Increment for [seq.SystemID].
			src.Info().DocsTotal+1,
		)
	}

	s := &MergeSource{
		filename:   filename,
		sources:    sources,
		lidMapping: lidMapping,
	}

	s.info = s.prepareInfo()
	return s
}

func (s *MergeSource) prepareInfo() *frac.Info {
	info := frac.NewInfo(s.filename, 0, 0)

	var (
		from     seq.MID = seq.MaxID.MID
		to       seq.MID = seq.MinID.MID
		creation uint64  = info.CreationTime
	)

	for _, src := range s.sources {
		creation = min(creation, src.Info().CreationTime)
		from = min(from, src.Info().From)
		to = max(to, src.Info().To)
	}

	info.From, info.To = from, to
	info.SealingTime = info.CreationTime
	info.Epoch = s.sources[0].Info().Epoch

	// TODO(dkharms): This is workaround which will
	// force compacted fraction to stay in the same bin.
	info.CreationTime = creation

	info.InitEmptyDistribution()
	return info
}

func (s *MergeSource) Info() *frac.Info {
	s.infoOnce.Do(func() {
		for i := range s.sources {
			sinfo := s.sources[i].Info()

			s.info.DocsRaw += sinfo.DocsRaw
			s.info.DocsTotal += sinfo.DocsTotal
			s.info.DocsOnDisk += sinfo.DocsOnDisk
			s.info.HasNested = s.info.HasNested || sinfo.HasNested

			// NOTE(dkharms): [IndexOnDisk] is calculated later.
		}

		s.info.SkipMasks = s.inheritedSkipMaskStates()
	})

	return s.info
}

func (s *MergeSource) inheritedSkipMaskStates() map[string]frac.SkipMaskState {
	maskIDs := make(map[string]struct{})
	for _, src := range s.sources {
		for maskID := range src.Info().SkipMasks {
			maskIDs[maskID] = struct{}{}
		}
	}

	states := make(map[string]frac.SkipMaskState, len(maskIDs))
	for maskID := range maskIDs {
		states[maskID] = frac.SkipMaskComplete
		for _, src := range s.sources {
			if src.Info().SkipMasks[maskID] != frac.SkipMaskComplete {
				states[maskID] = frac.SkipMaskPartial
				break
			}
		}
	}

	return states
}

func (s *MergeSource) BlockOffsets() []uint64 {
	s.offsetsOnce.Do(func() {
		var (
			docsSize uint64
			offsets  []uint64
		)

		s.docBlockCount = append(s.docBlockCount, 0)
		for i := 0; i < len(s.sources); i++ {
			for _, offset := range s.sources[i].BlockOffsets() {
				offsets = append(offsets, uint64(offset)+docsSize)
			}
			docsSize += s.sources[i].Info().DocsOnDisk
			s.docBlockCount = append(s.docBlockCount, len(offsets))
		}

		s.offsets = offsets
	})

	return s.offsets
}

func (s *MergeSource) IDs() iter.Seq2[frac.DocLocation, error] {
	// TODO(dkharms): For now, I will use stupid-simple linear scan for k-way merge.
	//
	// Its time complexity O(k*n) so it's not efficient enough if we compare it
	// against time complexity of min-heap (which is O(n*log(k)))
	// or another great data structure -- tournament tree -- which is O(n*log(k)) as well.
	//
	// However, tournament tree performs less comparisons than min-heap
	// and it is around log(k) vs 2*log(k).

	type cursor struct {
		next func() (frac.DocLocation, error, bool)
		stop func()

		loc    frac.DocLocation
		lidOld uint32

		ok bool
	}

	return func(yield func(frac.DocLocation, error) bool) {
		var cursors []cursor

		defer func() {
			for _, c := range cursors {
				c.stop()
			}
		}()

		for i := range s.sources {
			src := s.sources[i]
			next, stop := iter.Pull2(src.IDs())

			// Skip [seq.SystemID] and [seq.SystemDocPos].
			_, _, _ = next()

			loc, err, ok := next()
			cursors = append(cursors, cursor{
				next: next, stop: stop,
				loc: loc, lidOld: 1,
				ok: ok && err == nil,
			})

			if err != nil {
				yield(frac.DocLocation{}, err)
				return
			}
		}

		lid := uint32(1)
		// We've previosly dropped [seq.SystemID] from
		// iterators however we do have to emit one such id.
		if !yield(frac.DocLocation{First: seq.SystemID, Second: seq.SystemDocPos}, nil) {
			return
		}

		for {
			var (
				id  seq.ID = seq.MinID
				idx int    = -1
			)

			for i, c := range cursors {
				// We exhausted i-th cursor so there is nothing pull.
				if !c.ok {
					continue
				}

				// TODO(dkharms): Do we need to handle collisions here?
				// And if so how we should handle them?
				if seq.Less(id, c.loc.First) {
					id = c.loc.First
					idx = i
				}
			}

			// All pull-iterators are exhausted.
			// Close all iterators and return.
			if idx == -1 {
				break
			}

			c := cursors[idx]

			minID, lidOld := c.loc.First, c.lidOld
			s.info.AddMID(uint64(minID.MID))

			blockIdx, offset := c.loc.Second.Unpack()
			minDocPos := seq.PackDocPos(uint32(s.docBlockCount[idx]+int(blockIdx)), offset)

			if !yield(frac.DocLocation{First: minID, Second: minDocPos}, nil) {
				return
			}

			// Rename lid from picked cursor to the new value.
			s.lidMapping[idx][lidOld] = lid

			var err error
			c.loc, err, c.ok = c.next()
			c.lidOld += 1

			if err != nil {
				yield(frac.DocLocation{}, err)
				return
			}

			lid += 1
			cursors[idx] = c
		}
	}
}

func (s *MergeSource) inheritedSkipMaskLIDs() ([]seq.LID, error) {
	// NOTE: this is essentially the same linear scan k-way merge as in other methods.

	var (
		unions = make([][]seq.LID, len(s.sources))
		total  int
	)

	for i, src := range s.sources {
		lids, err := s.remapSkipMaskLIDs(i, src)
		if err != nil {
			return nil, err
		}

		unions[i] = lids
		total += len(lids)
	}

	merged := make([]seq.LID, 0, total)
	for {
		minIdx := -1
		for i, lids := range unions {
			if len(lids) == 0 {
				continue
			}
			if minIdx < 0 || lids[0] < unions[minIdx][0] {
				minIdx = i
			}
		}
		if minIdx < 0 {
			return merged, nil
		}

		merged = append(merged, unions[minIdx][0])
		unions[minIdx] = unions[minIdx][1:]
	}
}

func (s *MergeSource) remapSkipMaskLIDs(i int, src Source) ([]seq.LID, error) {
	lids, err := src.SkipMaskLIDs()
	if err != nil {
		return nil, fmt.Errorf("source %q: %w", src.Info().Name(), err)
	}

	mapping := s.lidMapping[i]
	remapped := make([]seq.LID, len(lids))

	for j, lid := range lids {
		remapped[j] = seq.LID(mapping[lid])
	}

	return remapped, nil
}

func (s *MergeSource) TokenTriplets() iter.Seq2[string, iter.Seq2[frac.TokenLIDs, error]] {
	// TODO(dkharms): For now, I will use stupid-simple linear scan for k-way merge.
	//
	// Its time complexity O(k*n) so it's not efficient enough if we compare it
	// against time complexity of min-heap (which is O(n*log(k)))
	// or another great data structure -- tournament tree -- which is O(n*log(k)) as well.
	//
	// However, tournament tree performs less comparisons than min-heap
	// and it is around log(k) vs 2*log(k).

	type cursor struct {
		next func() (string, iter.Seq2[frac.TokenLIDs, error], bool)
		stop func()

		field string
		tokIt iter.Seq2[frac.TokenLIDs, error]

		ok bool
	}

	minimal := func(cursors []cursor) (string, bool) {
		var (
			set   bool
			field string
		)

		for _, c := range cursors {
			if !c.ok {
				continue
			}

			if !set {
				field = c.field
				set = true
				continue
			}

			field = min(field, c.field)
		}

		return field, set
	}

	return func(yield func(string, iter.Seq2[frac.TokenLIDs, error]) bool) {
		var cursors []cursor

		for i := range s.sources {
			src := s.sources[i]

			next, stop := iter.Pull2(src.TokenTriplets())
			field, tokIt, has := next()

			cursors = append(cursors, cursor{
				next: next, stop: stop,
				field: field, tokIt: tokIt,
				ok: has,
			})
		}

		defer func() {
			for _, c := range cursors {
				c.stop()
			}
		}()

		for {
			field, ok := minimal(cursors)
			if !ok {
				break
			}

			var (
				idxs  []int
				iters []iter.Seq2[frac.TokenLIDs, error]
			)

			for i, c := range cursors {
				if !c.ok || c.field != field {
					continue
				}

				idxs = append(idxs, i)
				iters = append(iters, c.tokIt)
			}

			if !yield(field, s.postingsForField(idxs, iters)) {
				return
			}

			// Advance all cursors that were on this field.
			for _, idx := range idxs {
				c := cursors[idx]
				c.field, c.tokIt, c.ok = c.next()
				cursors[idx] = c
			}
		}
	}
}

func (s *MergeSource) postingsForField(
	idxs []int, iters []iter.Seq2[frac.TokenLIDs, error],
) iter.Seq2[frac.TokenLIDs, error] {
	type cursor struct {
		next func() (frac.TokenLIDs, error, bool)
		stop func()

		idx     int
		posting frac.TokenLIDs

		ok bool
	}

	minimal := func(cursors []cursor) ([]byte, bool) {
		var (
			set   bool
			token []byte
		)

		for _, c := range cursors {
			if !c.ok {
				continue
			}

			if !set {
				token = c.posting.First
				set = true
				continue
			}

			if bytes.Compare(c.posting.First, token) < 0 {
				token = c.posting.First
			}
		}

		return token, set
	}

	// NB: This buffer will be reused across
	// all calls within current field.
	var lidRenamed []uint32

	return func(yield func(frac.TokenLIDs, error) bool) {
		var cursors []cursor

		defer func() {
			for _, c := range cursors {
				c.stop()
			}
		}()

		for i := range iters {
			next, stop := iter.Pull2(iters[i])
			posting, err, ok := next()

			cursors = append(cursors, cursor{
				next: next, stop: stop,
				idx: idxs[i], posting: posting,
				ok: ok && err == nil,
			})

			if err != nil {
				yield(frac.TokenLIDs{}, err)
				return
			}
		}

		for {
			token, ok := minimal(cursors)
			if !ok {
				break
			}

			// Collect and remap lids from all cursors at this token, then advance them.
			for i, c := range cursors {
				if !c.ok || !bytes.Equal(c.posting.First, token) {
					continue
				}

				for _, lid := range c.posting.Second {
					lidRenamed = append(lidRenamed, s.lidMapping[c.idx][lid])
				}

				var err error
				c.posting, err, c.ok = c.next()

				if err != nil {
					yield(frac.TokenLIDs{}, err)
					return
				}

				cursors[i] = c
			}

			slices.Sort(lidRenamed)
			if !yield(frac.TokenLIDs{First: token, Second: lidRenamed}, nil) {
				return
			}

			lidRenamed = lidRenamed[:0]
		}
	}
}
