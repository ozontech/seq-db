package skipindex

import (
	"iter"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ozontech/seq-db/parser"
	"github.com/ozontech/seq-db/seq"
)

var testQueryFields = []Field{
	{Name: "service", FalsePositiveRate: 0.0001},
	{Name: "request", GramSize: 4, FalsePositiveRate: 0.0001},
	{Name: "text", GramSize: 4, FalsePositiveRate: 0.0001},
}

func TestPlanCheck(t *testing.T) {
	index := testIndex(t, testFields{
		"service": {"api", "proxy"},
		"request": {"connection timeout", "ошибка сети", "abc"},
		"text":    {"connection", "refused"},
	})

	for _, tc := range []struct {
		name  string
		query string
		skip  bool
	}{
		{"token_present", `service:api`, false},
		{"token_absent", `service:store`, true},
		{"token_case", `service:API`, false},
		// Whole tokens do not say anything about their parts.
		{"token_prefix", `service:store*`, false},
		{"token_contains", `service:*store*`, false},

		{"gram_exact_present", `request:"connection timeout"`, false},
		{"gram_exact_absent", `request:"connection refused"`, true},
		{"gram_prefix_absent", `request:refused*`, true},
		{"gram_suffix_present", `request:*timeout`, false},
		{"gram_suffix_absent", `request:*refused`, true},
		{"gram_contains_present", `request:*tion*`, false},
		{"gram_contains_absent", `request:*refused*`, true},
		{"gram_single_absent", `request:*disk*`, true},
		{"gram_first_absent", `request:*xtimeout*`, true},
		{"gram_last_absent", `request:*timeouts*`, true},
		// Every fragment has to be present.
		{"gram_fragments_present", `request:*conn*time*`, false},
		{"gram_fragments_absent", `request:*conn*refused*`, true},
		// Fragments shorter than a gram cannot be checked.
		{"gram_short", `request:*xyz*`, false},
		{"gram_short_exact", `request:xyz`, false},
		{"gram_short_fragment", `request:*xyz*time*`, false},
		{"gram_multibyte_present", `request:*СЕТИ*`, false},
		{"gram_multibyte_absent", `request:*диск*`, true},

		// A text query is split into several literals.
		{"text_present", `text:"connection refused"`, false},
		{"text_absent", `text:"connection timeout"`, true},

		// Fields without a filter and non-literals are never absent.
		{"missing_field", `trace_id:abc`, false},
		{"range", `service:[x, z] OR service:store`, false},

		{"and", `service:api AND service:proxy`, false},
		{"and_left_absent", `service:store AND service:api`, true},
		{"and_right_absent", `service:api AND service:store`, true},
		{"and_unknown", `trace_id:abc AND service:store`, true},

		{"or_left_absent", `service:store OR service:api`, false},
		{"or_right_absent", `service:api OR service:store`, false},
		{"or_both_absent", `service:store OR request:*refused*`, true},
		{"or_unknown", `trace_id:abc OR service:store`, false},

		{"not_present", `NOT service:api`, false},
		{"not_absent", `NOT service:store`, false},
		{"nand_negated_absent", `service:api AND NOT service:store`, false},
		{"nand_regular_absent", `service:store AND NOT service:api`, true},

		{"nested", `service:api AND (service:store OR request:*refused*)`, true},
		{"nested_present", `service:api AND (service:store OR request:*time*)`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := NewPlan(testQuery(t, tc.query))
			require.NotNil(t, plan, tc.query)

			verdict, err := plan.Check(index)
			require.NoError(t, err)
			// The epoch is skipped only if the query cannot match anything in it.
			assert.Equal(t, tc.skip, verdict.Skip, tc.query)
		})
	}
}

type testFields map[string][]string

func (f testFields) FieldTokens(name string) iter.Seq[[]byte] {
	return func(yield func([]byte) bool) {
		for _, value := range f[name] {
			if !yield([]byte(value)) {
				return
			}
		}
	}
}

func testQuery(t *testing.T, query string) *parser.ASTNode {
	t.Helper()

	parsed, err := parser.ParseSeqQL(query, seq.TestMapping)
	require.NoError(t, err, query)

	return parsed.Root
}

func testIndex(t *testing.T, tokens testFields) *EpochFile {
	t.Helper()

	b := Builder{cfg: Config{DataDir: t.TempDir(), Fields: testQueryFields}}
	_, err := b.build(1, []tokenSource{tokens})
	require.NoError(t, err)

	index, err := Open(b.epochPath(1))
	require.NoError(t, err)
	t.Cleanup(func() { index.Close() })

	return index
}
