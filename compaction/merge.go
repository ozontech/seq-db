package compaction

import (
	"errors"
	"io"
	"os"

	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/frac/skipmask"
	"github.com/ozontech/seq-db/indexwriter"
)

const (
	mergeStageIndex = "index"
	mergeStageUnion = "union"
	mergeStageInfo  = "info"
)

// mergeWriteHook is a test-only injection point: it lets tests abort Merge at
// an exact stage (before skip mask union, after it, after info) to simulate a
// hard shutdown and verify startup recovery against real intermediate
// on-disk states. Nil in production.
var mergeWriteHook func(stage string) error

func Merge(filename string, params frac.SealParams, srcs ...Source) (*sealed.PreloadedData, error) {
	w := indexwriter.New(params)
	src := NewMergeSource(filename, srcs)

	if err := createAndWrite(
		filename+consts.OffsetsTmpFileSuffix,
		filename+consts.OffsetsFileSuffix,
		func(f *os.File) error { return w.WriteOffsetsFile(f, src) },
	); err != nil {
		return nil, err
	}

	if err := createAndWrite(
		filename+consts.IDTmpFileSuffix,
		filename+consts.IDFileSuffix,
		func(f *os.File) error { return w.WriteIDFile(f, src) },
	); err != nil {
		return nil, err
	}

	if err := createAndWriteBoth(
		filename+consts.TokenTmpFileSuffix,
		filename+consts.TokenFileSuffix,
		filename+consts.LIDTmpFileSuffix,
		filename+consts.LIDFileSuffix,
		func(tf, lf *os.File) error { return w.WriteTokenTriplet(tf, lf, src) },
	); err != nil {
		return nil, err
	}

	if err := mergeWriteHookStage(mergeStageIndex); err != nil {
		return nil, err
	}

	if err := writeInheritedSkipMask(filename, src); err != nil {
		return nil, err
	}

	if err := mergeWriteHookStage(mergeStageUnion); err != nil {
		return nil, err
	}

	if err := createAndWrite(
		filename+consts.InfoTmpFileSuffix,
		filename+consts.InfoFileSuffix,
		func(f *os.File) error { return w.WriteInfoFile(f, src) },
	); err != nil {
		return nil, err
	}

	if err := mergeWriteHookStage(mergeStageInfo); err != nil {
		return nil, err
	}

	if err := mergeDocs(filename, srcs...); err != nil {
		return nil, err
	}

	info := src.Info()
	info.IndexOnDisk = 0

	for _, suffix := range []string{
		consts.InfoFileSuffix,
		consts.TokenFileSuffix,
		consts.OffsetsFileSuffix,
		consts.IDFileSuffix,
		consts.LIDFileSuffix,
	} {
		st, err := os.Stat(info.Path + suffix)
		if err != nil {
			return nil, err
		}
		info.IndexOnDisk += uint64(st.Size())
	}

	if st, err := os.Stat(info.Path + consts.SkipMaskFileSuffix); err == nil {
		info.IndexOnDisk += uint64(st.Size())
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	lidsTable := w.LIDsTable()
	preloaded := &sealed.PreloadedData{
		Info:       info,
		TokenTable: w.TokenTable(),
		BlocksData: sealed.BlocksData{
			LIDsTable:     &lidsTable,
			IDsTable:      w.IDsTable(),
			BlocksOffsets: src.BlockOffsets(),
		},
	}

	return preloaded, nil
}

// mergeWriteHookStage invokes the test-only mergeWriteHook for the given
// stage and is a no-op when the hook is not set.
func mergeWriteHookStage(stage string) error {
	if mergeWriteHook == nil {
		return nil
	}
	return mergeWriteHook(stage)
}

func writeInheritedSkipMask(filename string, src *MergeSource) error {
	if len(src.Info().SkipMasks) == 0 {
		return nil
	}

	lids, err := src.inheritedSkipMaskLIDs()
	if err != nil {
		return err
	}

	payload := skipmask.MarshalSkipMask(nil, &skipmask.SkipMaskBinIn{LIDs: lids})
	return createAndWrite(
		filename+consts.SkipMaskTmpFileSuffix,
		filename+consts.SkipMaskFileSuffix,
		func(f *os.File) error {
			_, err := f.Write(payload)
			return err
		},
	)
}

func mergeDocs(filename string, srcs ...Source) error {
	return createAndWrite(
		filename+consts.DocsTmpFileSuffix,
		filename+consts.DocsFileSuffix,
		func(f *os.File) error {
			for _, src := range srcs {
				if err := copyDocs(f, src); err != nil {
					return err
				}
			}
			return nil
		},
	)
}

func copyDocs(dst *os.File, src Source) error {
	r, err := src.DocsReader()
	if err != nil {
		return err
	}
	defer r.Close()

	_, err = io.CopyN(dst, r, int64(src.Info().DocsOnDisk))
	return err
}

func syncAndClose(f *os.File) error {
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func createAndWrite(
	tmp, final string,
	write func(*os.File) error,
) error {
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}

	if err := errors.Join(write(f), syncAndClose(f)); err != nil {
		return err
	}

	return os.Rename(tmp, final)
}

func createAndWriteBoth(
	atmp, afinal,
	btmp, bfinal string,
	write func(*os.File, *os.File) error,
) error {
	a, err := os.Create(atmp)
	if err != nil {
		return err
	}

	b, err := os.Create(btmp)
	if err != nil {
		a.Close()
		return err
	}

	writeErr := write(a, b)
	if err := errors.Join(writeErr, syncAndClose(a), syncAndClose(b)); err != nil {
		return err
	}

	if err := os.Rename(atmp, afinal); err != nil {
		return err
	}

	return os.Rename(btmp, bfinal)
}
