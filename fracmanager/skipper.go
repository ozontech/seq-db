package fracmanager

import "github.com/ozontech/seq-db/parser"

type Skipper interface {
	Plan(root *parser.ASTNode) SkipPlan
}

type SkipPlan interface {
	Check(epoch uint64) bool
}

type NoSkipper struct{}

func (NoSkipper) Plan(*parser.ASTNode) SkipPlan {
	return NoSkipPlan{}
}

type NoSkipPlan struct{}

func (NoSkipPlan) Check(uint64) bool {
	return false
}
