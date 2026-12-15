package fracmanager

import "github.com/ozontech/seq-db/parser"

type Skipper interface {
	Plan(root *parser.ASTNode) SkipPlan
}

type SkipPlan interface {
	Check(epoch uint64) bool
}
