package skipindex

import (
	"fmt"

	"github.com/ozontech/seq-db/parser"
	"github.com/ozontech/seq-db/pattern"
	"github.com/ozontech/seq-db/util/blockedbloom"
)

type Plan struct {
	root     *parser.ASTNode
	literals map[string][]*parser.Literal
}

type Verdict struct {
	Skip   bool
	absent map[parser.Token]struct{}
}

func NewPlan(root *parser.ASTNode) *Plan {
	p := Plan{
		root:     root,
		literals: make(map[string][]*parser.Literal),
	}

	p.collect(root)
	if len(p.literals) == 0 {
		return nil
	}

	return &p
}

func (p *Plan) Check(index *EpochFile) (Verdict, error) {
	v := Verdict{absent: make(map[parser.Token]struct{})}

	for name, literals := range p.literals {
		field, reader, err := index.Filter(name)
		if err != nil {
			return Verdict{}, err
		}

		if reader == nil {
			continue
		}

		for _, literal := range literals {
			ok, err := mayContain(field, reader, literal)
			if err != nil {
				return Verdict{}, fmt.Errorf("check field %q: %w", name, err)
			}

			if !ok {
				v.absent[literal] = struct{}{}
			}
		}
	}

	v.Skip = v.empty(p.root)
	return v, nil
}

func (p *Plan) collect(node *parser.ASTNode) {
	for _, child := range node.Children {
		p.collect(child)
	}

	literal, ok := node.Value.(*parser.Literal)
	if ok && hasText(literal) {
		p.literals[literal.Field] = append(p.literals[literal.Field], literal)
	}
}

func (v Verdict) empty(node *parser.ASTNode) bool {
	switch token := node.Value.(type) {
	case *parser.Literal:
		_, ok := v.absent[token]
		return ok
	case *parser.Range, *parser.IPRange, *parser.Re:
		return false
	case *parser.Logical:
		return v.emptyLogical(token, node.Children)
	default:
		panic(fmt.Errorf("BUG: unknown token type: %T", token))
	}
}

func (v Verdict) emptyLogical(logical *parser.Logical, children []*parser.ASTNode) bool {
	switch logical.Operator {
	case parser.LogicalAnd:
		return v.empty(children[0]) || v.empty(children[1])
	case parser.LogicalOr:
		return v.empty(children[0]) && v.empty(children[1])
	case parser.LogicalNAnd:
		return v.empty(children[1])
	case parser.LogicalNot:
		return false
	default:
		panic(fmt.Errorf("BUG: unknown logical operator: %d", logical.Operator))
	}
}

func mayContain(
	field Field,
	reader *blockedbloom.BlockReader,
	literal *parser.Literal,
) (bool, error) {
	if field.GramSize == 0 && !pattern.IsExactLiteral(literal) {
		return true, nil
	}

	for _, term := range literal.Terms {
		if term.Kind != parser.TermText {
			continue
		}

		for key := range field.keys([]byte(term.Data)) {
			ok, err := reader.MayContain(key)
			if err != nil || !ok {
				return false, err
			}
		}
	}

	return true, nil
}

func hasText(literal *parser.Literal) bool {
	for _, term := range literal.Terms {
		if term.Kind == parser.TermText {
			return true
		}
	}
	return false
}
