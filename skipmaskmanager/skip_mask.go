package skipmaskmanager

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/ozontech/seq-db/parser"
	"github.com/ozontech/seq-db/seq"
)

type SkipMaskParams struct {
	Query string
	From  seq.MID
	To    seq.MID
}

func (p SkipMaskParams) String() string {
	return fmt.Sprintf("%s_%d_%d", p.Query, p.From, p.To)
}

func (p SkipMaskParams) validate() error {
	if p.Query == "" {
		return errors.New("query is empty")
	}
	if p.From >= p.To {
		return fmt.Errorf("from must be less than to: from=%d, to=%d", p.From, p.To)
	}
	return nil
}

type SkipMask struct {
	params SkipMaskParams
	ast    parser.SeqQLQuery

	maskID string
}

func newSkipMask(params SkipMaskParams) (*SkipMask, error) {
	if err := params.validate(); err != nil {
		return nil, err
	}

	sum := sha256.Sum256([]byte(params.String()))

	return &SkipMask{
		params: params,
		maskID: hex.EncodeToString(sum[:]),
	}, nil
}

func (f *SkipMask) parseAST(mapping seq.Mapping) error {
	ast, err := parser.ParseSeqQL(f.params.Query, mapping)
	if err != nil {
		return err
	}
	if err := ast.ValidateStreamPipes(); err != nil {
		return err
	}

	f.ast = ast
	return nil
}

func (f *SkipMask) MaskID() string {
	return f.maskID
}
