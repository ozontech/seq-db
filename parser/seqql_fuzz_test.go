package parser

import (
	"testing"

	"github.com/ozontech/seq-db/seq"
)

// Run it like that: go test ./parser -fuzz FuzzParseSeqQL -fuzztime 10s
func FuzzParseSeqQL(f *testing.F) {
	mapping := seq.Mapping{
		"service":    seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"pod":        seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"message":    seq.NewSingleType(seq.TokenizerTypeText, "", 0),
		"uri":        seq.NewSingleType(seq.TokenizerTypePath, "", 0),
		"exists_fld": seq.NewSingleType(seq.TokenizerTypeExists, "", 0),
		"obj_fld":    seq.NewSingleType(seq.TokenizerTypeObject, "", 0),
		"tags_fld":   seq.NewSingleType(seq.TokenizerTypeTags, "", 0),
		"nested_fld": seq.NewSingleType(seq.TokenizerTypeNested, "", 0),
	}

	seeds := []string{
		``,
		`*`,
		`service:value`,
		`service:seq-db AND pod:seq-db-0`,
		`service:"some value"`,
		`service:*`,
		`service:in(a, b)`,
		`service:re(foo.*)`,
		`service:re("ab?c")`,
		`service:ip_range(1.1.1.1, 2.2.2.2)`,
		`service:[1 to 10]`,
		`message:"some text"`,
		`message:some`,
		`uri:"/my/path"`,
		`uri:/my/path`,
		`uri:*`,
		`exists_fld:*`,
		`exists_fld:"*"`,
		`exists_fld:value`,
		`_exists_:exists_fld`,
		`obj_fld:*`,
		`tags_fld:*`,
		`nested_fld:*`,
		`NOT service:value`,
		`service:value AND message:some`,
		`service:value OR uri:/my/path`,
		`(service:value OR message:some) AND NOT exists_fld:value`,
		`service:value | fields message`,
		`service:value | fields message, exists_fld`,
		`service:value | stats count by (message)`,
		`service:value | sort asc`,
		`* | sort asc`,
		`service:value | sort desc`,
		`service:value | limit 10`,
		`service:value | offset 10`,
		`service:value | fields message | stats count by (exists_fld) | filter message:some | sort desc | limit 10 | offset 5`,
	}

	for _, seed := range seeds {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, query string) {
		_, err := ParseSeqQL(query, mapping)
		if err != nil {
			return
		}
	})
}

func Test1(t *testing.T) {
	mapping := seq.Mapping{
		"service":    seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"pod":        seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"message":    seq.NewSingleType(seq.TokenizerTypeText, "", 0),
		"uri":        seq.NewSingleType(seq.TokenizerTypePath, "", 0),
		"exists_fld": seq.NewSingleType(seq.TokenizerTypeExists, "", 0),
		"obj_fld":    seq.NewSingleType(seq.TokenizerTypeObject, "", 0),
		"tags_fld":   seq.NewSingleType(seq.TokenizerTypeTags, "", 0),
		"nested_fld": seq.NewSingleType(seq.TokenizerTypeNested, "", 0),
	}

	_, err := ParseSeqQL("string(\"service:re(\"", mapping)
	if err != nil {
		return
	}
}
