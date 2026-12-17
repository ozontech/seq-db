package frac_test

import (
	"cmp"
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/alecthomas/units"
	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/stretchr/testify/suite"

	"github.com/ozontech/seq-db/cache"
	"github.com/ozontech/seq-db/compaction"
	"github.com/ozontech/seq-db/config"
	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/frac"
	"github.com/ozontech/seq-db/frac/active"
	"github.com/ozontech/seq-db/frac/processor"
	"github.com/ozontech/seq-db/frac/sealed"
	"github.com/ozontech/seq-db/indexer"
	"github.com/ozontech/seq-db/node"
	"github.com/ozontech/seq-db/parser"
	"github.com/ozontech/seq-db/sealing"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/storage"
	"github.com/ozontech/seq-db/storage/s3"
	"github.com/ozontech/seq-db/tokenizer"
)

type testSkipMaskProvider struct{}

func (testSkipMaskProvider) GetIDsIteratorByFrac(fracName string, minLID, maxLID uint32, reverse bool) (node.Node, bool, func() error, error) {
	return node.NewStatic([]uint32{}, true), false, func() error { return nil }, nil
}
func (testSkipMaskProvider) GetIDsBitmapByFrac(fracName string, minLID, maxLID uint32) (*roaring.Bitmap, error) {
	return nil, nil
}
func (testSkipMaskProvider) RemoveFrac(_ string) {}

var testMappingYAML = []byte(`mapping-list:
  - type: keyword
    name: client_ip
  - type: keyword
    name: id
  - type: keyword
    name: k8s_container
  - type: keyword
    name: k8s_namespace
  - type: keyword
    name: k8s_pod
  - type: keyword
    name: level
  - type: text
    name: message
  - type: object
    name: object_field
    mapping-list:
      - type: keyword
        name: level
      - type: keyword
        name: service
  - type: exists
    name: exists_field
  - type: keyword
    name: pod
  - type: keyword
    name: request_took
  - type: path
    name: request_uri
  - type: keyword
    name: service
  - type: keyword
    name: source
  - type: tags
    name: tags_field
  - type: keyword
    name: tags_field.level
  - type: keyword
    name: tags_field.service
  - type: nested
    name: spans
    mapping-list:
      - type: keyword
        name: span_id
  - type: keyword
    name: status
  - type: keyword
    name: trace_id
  - type: keyword
    name: v
  - type: keyword
    name: rps
`)

type FractionTestSuite struct {
	suite.Suite
	tmpDir        string
	config        *frac.Config
	sortDocsField string
	mapping       seq.Mapping
	mappingYAML   []byte
	tokenizers    map[seq.TokenizerType]tokenizer.Tokenizer
	activeIndexer *active.ActiveIndexer
	stopIndexer   func()
	sealParams    frac.SealParams

	fraction frac.Fraction

	insertDocuments func(docs ...[]string)
}

func (s *FractionTestSuite) SetupSuiteCommon() {
	s.activeIndexer, s.stopIndexer = active.NewActiveIndexer(4, 10)
}

func (s *FractionTestSuite) TearDownSuiteCommon() {
	s.stopIndexer()
}

func (s *FractionTestSuite) SetupTestCommon() {
	s.config = &frac.Config{EnableSortDocs: s.sortDocsField != "", SortDocsField: s.sortDocsField}
	s.config.Search.QueryOptimization = frac.QueryOptimizationConfig{
		BatchExecution: frac.BatchExecutionConfig{
			Enabled:       true,
			CostThreshold: 1000,
		},
		MaterializedColumnAgg: frac.MaterializedColumnAggConfig{
			Enabled: true,
		},
		ReorderAndNodes: true,
	}
	s.tokenizers = map[seq.TokenizerType]tokenizer.Tokenizer{
		seq.TokenizerTypeKeyword: tokenizer.NewKeywordTokenizer(20, false, true),
		seq.TokenizerTypeText:    tokenizer.NewTextTokenizer(20, false, true, 100),
		seq.TokenizerTypePath:    tokenizer.NewPathTokenizer(512, false, true),
		seq.TokenizerTypeExists:  tokenizer.NewExistsTokenizer(),
	}
	s.mappingYAML = testMappingYAML

	var err error
	s.mapping, err = seq.ReadMapping(s.mappingYAML)
	s.Require().NoError(err)

	s.sealParams = frac.SealParams{
		IDsZstdLevel:           1,
		LIDsZstdLevel:          1,
		TokenListZstdLevel:     1,
		DocsPositionsZstdLevel: 1,
		TokenTableZstdLevel:    1,
		DocBlocksZstdLevel:     1,
		LIDBlockSize:           256,
		TokenBlockSize:         128,
		DocBlockSize:           128 * int(units.KiB),
		LIDsBitmapThreshold:    25,
	}

	s.tmpDir, err = os.MkdirTemp(os.TempDir(), "fraction_test_*")
	s.Require().NoError(err)
}

func (s *FractionTestSuite) TearDownTestCommon() {
	if s.fraction != nil {
		s.fraction = nil
	}
	err := os.RemoveAll(s.tmpDir)
	s.NoError(err, "Failed to remove tmp dir")
}

func randomHex(n int) string {
	b := make([]byte, (n+1)/2)
	cryptorand.Read(b)
	return hex.EncodeToString(b)[:n]
}

func (s *FractionTestSuite) TestSearchKeyword() {
	docs := []string{
		/*0*/ `{"timestamp":"2000-01-01T13:00:25Z","service":"service_a","message":"first message some text","trace_id":"abcdef","source":"prod01","level":"1"}`,
		/*1*/ `{"timestamp":"2000-01-01T13:00:32Z","service":"service_b","message":"second message other text","trace_id":"abcdef","source":"prod01","level":"1"}`,
		/*2*/ `{"timestamp":"2000-01-01T13:00:43Z","service":"service_c","message":"third message other text","trace_id":"aaaaaa","source":"prod02","level":"2"}`,
		/*3*/ `{"timestamp":"2000-01-01T13:00:53Z","service":"service_a","message":"fourth message some text","trace_id":"bbbbbb","source":"prod01","level":"1"}`,
		/*4*/ `{"timestamp":"2000-01-01T13:00:54Z","service":"service_c","message":"apple","source":"prod03"}`,
	}

	s.insertDocuments(docs)

	s.AssertSearch("service:service_a", docs, []int{3, 0})
	s.AssertSearch("trace_id:abcdef", docs, []int{1, 0})
	s.AssertSearch("level:1", docs, []int{3, 1, 0})
	s.AssertSearch("source:prod01", docs, []int{3, 1, 0})
	s.AssertSearch("source:prod02", docs, []int{2})

	s.AssertSearch("trace_id:abcd*", docs, []int{1, 0})
	s.AssertSearch("trace_id:a*", docs, []int{2, 1, 0})
	s.AssertSearch("trace_id:a*f", docs, []int{1, 0})
	s.AssertSearch("trace_id:a*a", docs, []int{2})
	s.AssertSearch("service:service*a", docs, []int{3, 0})
	s.AssertSearch("_all_:*", docs, []int{4, 3, 2, 1, 0})

	s.AssertSearch("_exists_:message", docs, []int{4, 3, 2, 1, 0})
	s.AssertSearch("_exists_:level", docs, []int{3, 2, 1, 0})
}

func (s *FractionTestSuite) TestSearchExists() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:25Z","exists_field":"value"}`,
		`{"timestamp":"2000-01-01T13:00:32Z","message":"no exists field"}`,
		`{"timestamp":"2000-01-01T13:00:43Z","exists_field":""}`,
	}

	s.insertDocuments(docs)

	s.AssertSearch("exists_field:*", docs, []int{2, 0})
	s.AssertSearch("_exists_:exists_field", docs, []int{2, 0})
	s.AssertSearch("NOT exists_field:*", docs, []int{1})
}

func (s *FractionTestSuite) TestSearchMatchAll() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:25Z","message":"first","level":"1"}`,
		`{"timestamp":"2000-01-01T13:00:32Z","message":"second"}`,
		`{"timestamp":"2000-01-01T13:00:43Z","message":"third","level":"2"}`,
		`{"timestamp":"2000-01-01T13:00:55Z","not_in_mapping":"value"}`,
	}

	s.insertDocuments(docs)

	s.AssertSearch("", docs, []int{3, 2, 1, 0})
	s.AssertSearch("*", docs, []int{3, 2, 1, 0})
	s.AssertSearch("_all_:*", docs, []int{3, 2, 1, 0})
	s.AssertSearch(`_all_:""`, docs, []int{3, 2, 1, 0})
	s.AssertSearch("level:1", docs, []int{0})
	s.AssertSearch("NOT message:second", docs, []int{3, 2, 0})

	searchParams := s.query("*", withAggQuery(processor.AggQuery{
		GroupBy: aggField(seq.TokenAll),
		Func:    seq.AggFuncCount,
	}))
	s.AssertAggregation(searchParams, seq.AggregateArgs{Func: seq.AggFuncCount}, []seq.AggregationBucket{
		{Name: "", Value: float64(len(docs))},
	})

	searchParams = s.query("*", withAggQuery(processor.AggQuery{
		GroupBy: aggField("level"),
		Func:    seq.AggFuncCount,
	}))
	s.AssertAggregation(searchParams, seq.AggregateArgs{Func: seq.AggFuncCount}, []seq.AggregationBucket{
		{Name: "1", Value: 1},
		{Name: "2", Value: 1},
		// Documents 2 and 3 have no level token in their metas at all.
		{Name: "_not_exists", Value: 2},
	})
}

func (s *FractionTestSuite) TestSearchObject() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:25Z","object_field":{"level":"info","service":"api"}}`,
		`{"timestamp":"2000-01-01T13:00:32Z","object_field":{"level":"error","service":"backend"}}`,
		`{"timestamp":"2000-01-01T13:00:43Z","message":"no object field"}`,
	}

	s.insertDocuments(docs)

	s.AssertSearch("object_field.level:info", docs, []int{0})
	s.AssertSearch("object_field.service:api", docs, []int{0})
	s.AssertSearch("object_field.level:error", docs, []int{1})
	s.AssertSearch("_exists_:object_field.level", docs, []int{1, 0})
	s.AssertSearch("NOT object_field.level:*", docs, []int{2})
}

func (s *FractionTestSuite) TestSearchTags() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:25Z","tags_field":[{"key":"level","value":"info"},{"key":"service","value":"api"}]}`,
		`{"timestamp":"2000-01-01T13:00:32Z","tags_field":[{"key":"level","value":"error"},{"key":"service","value":"backend"}]}`,
		`{"timestamp":"2000-01-01T13:00:43Z","tags_field":[{"key":"other","value":"value"}]}`,
	}

	s.insertDocuments(docs)

	s.AssertSearch("tags_field.level:info", docs, []int{0})
	s.AssertSearch("tags_field.service:api", docs, []int{0})
	s.AssertSearch("tags_field.level:error", docs, []int{1})
	s.AssertSearch("_exists_:tags_field.level", docs, []int{1, 0})
	s.AssertSearch("NOT tags_field.level:*", docs, []int{2})
}

func (s *FractionTestSuite) TestSearchMatchAllDegenerateWindows() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:25Z","message":"only one"}`,
	}

	s.insertDocuments(docs)

	s.AssertSearch("*", docs, []int{0})

	s.AssertSearchWithSearchParams(
		s.query("*", withFrom("2000-01-01T12:00:00Z"), withTo("2000-01-01T12:30:00Z")),
		docs, []int{}, nil,
	)
	s.AssertSearchWithSearchParams(
		s.query("*", withFrom("2000-01-01T14:00:00Z"), withTo("2000-01-01T14:30:00Z")),
		docs, []int{}, nil,
	)
}

func (s *FractionTestSuite) TestSearchNot() {
	docs := []string{
		/*0*/ `{"timestamp":"2000-01-01T13:00:25Z","message":"bad","level":"1","service":"srv_1","status":"ok"}`,
		/*1*/ `{"timestamp":"2000-01-01T13:00:26Z","message":"good","level":"2","service":"srv_2","status":"ok"}`,
		/*2*/ `{"timestamp":"2000-01-01T13:00:27Z","message":"bad","level":"3","service":"srv_3","status":"ok"}`,
		/*3*/ `{"timestamp":"2000-01-01T13:00:28Z","message":"good","level":"4","service":"srv_4","status":"ok"}`,
		/*4*/ `{"timestamp":"2000-01-01T13:00:29Z","message":"bad","level":"5","service":"srv_5","status":"ok"}`,
		/*5*/ `{"timestamp":"2000-01-01T13:00:30Z","message":"good","level":"6","service":"srv_6","status":"ok"}`,
	}

	s.insertDocuments(docs)

	s.AssertSearch("NOT level:1", docs, []int{5, 4, 3, 2, 1})
	s.AssertSearch("NOT level:2", docs, []int{5, 4, 3, 2, 0})
	s.AssertSearch("NOT level:5", docs, []int{5, 3, 2, 1, 0})
	s.AssertSearch("NOT level:6", docs, []int{4, 3, 2, 1, 0})

	s.AssertSearch("NOT message:notfound", docs, []int{5, 4, 3, 2, 1, 0})
	s.AssertSearch("NOT service:srv_*", docs, []int{})

	s.AssertSearch("NOT message:bad", docs, []int{5, 3, 1})
	s.AssertSearch("NOT message:good", docs, []int{4, 2, 0})

	s.AssertSearch("NOT message:\"good bad\"", docs, []int{5, 4, 3, 2, 1, 0})
	s.AssertSearch("NOT (message:good AND message:bad)", docs, []int{5, 4, 3, 2, 1, 0})
	s.AssertSearch("NOT (message:good OR message:bad)", docs, []int{})

	s.AssertSearch("NOT message:bad AND message:bad", docs, []int{})
	s.AssertSearch("NOT message:bad AND message:good", docs, []int{5, 3, 1})
	s.AssertSearch("message:good AND NOT message:good", docs, []int{})
	s.AssertSearch("message:bad AND NOT message:good", docs, []int{4, 2, 0})
}

func (s *FractionTestSuite) TestSearchAndOr() {
	docs := []string{
		/*0*/ `{"timestamp":"2000-01-01T13:00:00.000Z","message":"apple","level":"info","service":"svc_a","status":"ok"}`,
		/*1*/ `{"timestamp":"2000-01-01T13:00:00.001Z","message":"apple","level":"error","service":"svc_b","status":"fail"}`,
		/*2*/ `{"timestamp":"2000-01-01T13:00:00.002Z","message":"banana","level":"info","service":"svc_a","status":"ok"}`,
		/*3*/ `{"timestamp":"2000-01-01T13:00:00.003Z","message":"banana","level":"error","service":"svc_b","status":"fail"}`,
		/*4*/ `{"timestamp":"2000-01-01T13:00:00.004Z","message":"cherry","level":"info","service":"svc_c","status":"ok"}`,
		/*5*/ `{"timestamp":"2000-01-01T13:00:00.005Z","message":"cherry","level":"warn","service":"svc_c","status":"ok"}`,
	}

	s.insertDocuments(docs)

	s.AssertSearch("message:apple AND level:info", docs, []int{0})
	s.AssertSearch("message:banana AND service:svc_a", docs, []int{2})
	s.AssertSearch("message:cherry AND level:warn", docs, []int{5})
	s.AssertSearch("level:info AND status:ok", docs, []int{4, 2, 0})
	s.AssertSearch("service:svc_a AND status:ok", docs, []int{2, 0})

	s.AssertSearch("message:apple OR message:banana", docs, []int{3, 2, 1, 0})
	s.AssertSearch("level:error OR level:warn", docs, []int{5, 3, 1})
	s.AssertSearch("service:svc_a OR service:svc_b", docs, []int{3, 2, 1, 0})
	s.AssertSearch("status:fail OR level:warn", docs, []int{5, 3, 1})

	s.AssertSearch("(message:apple OR message:banana) AND level:info", docs, []int{2, 0})
	s.AssertSearch("message:cherry AND (level:info OR level:warn)", docs, []int{5, 4})
	s.AssertSearch("(service:svc_a OR service:svc_b) AND level:info", docs, []int{2, 0})
	s.AssertSearch("(service:svc_a OR service:svc_b) AND (level:info OR level:error)", docs, []int{3, 2, 1, 0})

	s.AssertSearch("(message:apple AND level:info) OR (message:banana AND level:error)", docs, []int{3, 0})
	s.AssertSearch("(message:apple OR message:cherry) AND (level:info OR level:error)", docs, []int{4, 1, 0})
	s.AssertSearch("message:* AND (level:info OR level:error) AND status:ok", docs, []int{4, 2, 0})

	s.AssertSearch("message:apple OR message:notfound", docs, []int{1, 0})
	s.AssertSearch("message:notfound OR message:banana", docs, []int{3, 2})

	s.AssertSearch("message:apple AND message:banana", docs, []int{})
	s.AssertSearch("level:info AND level:error", docs, []int{})
	s.AssertSearch("service:svc_a AND service:svc_b", docs, []int{})
}

func (s *FractionTestSuite) TestWildcardSymbolsSearch() {
	docs := []string{
		/*0*/ `{"timestamp":"2000-01-01T13:00:00.010Z","message":"first value:****"}`,
		/*1*/ `{"timestamp":"2000-01-01T13:00:00.020Z","message":"second value:*******"}`,
		/*2*/ `{"timestamp":"2000-01-01T13:00:00.030Z","message":"third value****"}`,
		/*3*/ `{"timestamp":"2000-01-01T13:00:00.040Z","message":"fourth ****"}`,
	}

	s.insertDocuments(docs)

	s.AssertSearch("((*) OR message:first) AND message:second", docs, []int{1})
	s.AssertSearch(`message:*`, docs, []int{3, 2, 1, 0})
	s.AssertSearch(`message:value`, docs, []int{1, 0})
	s.AssertSearch(`message:value*`, docs, []int{2, 1, 0})
	s.AssertSearch(`message:"value\*"`, docs, []int{})
	s.AssertSearch(`message:"value\**"`, docs, []int{2})
	s.AssertSearch(`message:"*\**"`, docs, []int{3, 2, 1, 0})
	s.AssertSearch(`message:"*e\**"`, docs, []int{2})
	s.AssertSearch(`message:"\**"`, docs, []int{3, 1, 0})
	s.AssertSearch(`message:"\*\*\*\*"`, docs, []int{3, 0})
	s.AssertSearch(`message:"\*\*\*\**"`, docs, []int{3, 1, 0})
	s.AssertSearch(`message:value* AND message:"\*\**"`, docs, []int{1, 0})
	s.AssertSearch(`message:value* OR message:"\*\**"`, docs, []int{3, 2, 1, 0})
}

func (s *FractionTestSuite) TestSearchFullText() {
	docs := []string{
		/*0*/ `{"timestamp":"2000-01-01T13:00:30Z","message":"first test document","level":"info","service":"test-service","status":"ok"}`,
		/*1*/ `{"timestamp":"2000-01-01T13:00:31Z","message":"second test document","level":"error","service":"test-service","status":"fail"}`,
		/*2*/ `{"timestamp":"2000-01-01T13:00:32Z","message":"third test document","level":"debug","service":"another-service","status":"ok"}`,
		/*3*/ `{"timestamp":"2000-01-01T13:00:33Z","message":"fourth test document","level":"info","service":"another-service","status":"ok"}`,
	}

	s.insertDocuments(docs)

	s.AssertSearch("message:document", docs, []int{3, 2, 1, 0})
	s.AssertSearch("message:test", docs, []int{3, 2, 1, 0})
	s.AssertSearch("message:first", docs, []int{0})
	s.AssertSearch("message:second", docs, []int{1})
	s.AssertSearch("message:third", docs, []int{2})
	s.AssertSearch("message:fourth", docs, []int{3})
	s.AssertSearch("message:fifth", docs, []int{})

	s.AssertSearch(`message:"first test"`, docs, []int{0})
	s.AssertSearch(`message:"first document"`, docs, []int{0})
	s.AssertSearch(`message:"test document"`, docs, []int{3, 2, 1, 0})
}

func (s *FractionTestSuite) TestSearchPath() {
	docs := []string{
		/*0*/ `{"timestamp":"2000-01-01T13:00:00.000Z","service":"a","request_uri":"/one"}`,
		/*1*/ `{"timestamp":"2000-01-01T13:00:00.001Z","service":"a","request_uri":"/one/two"}`,
		/*2*/ `{"timestamp":"2000-01-01T13:00:00.002Z","service":"a","request_uri":"/one/two/three"}`,
		/*3*/ `{"timestamp":"2000-01-01T13:00:00.003Z","service":"a","request_uri":"/one/two.three/four"}`,
		/*4*/ `{"timestamp":"2000-01-01T13:00:00.004Z","service":"a","request_uri":"/one/two.three/five"}`,
		/*5*/ `{"timestamp":"2000-01-01T13:00:00.005Z","service":"a","request_uri":"/one/two/three/"}`,
		/*6*/ `{"timestamp":"2000-01-01T13:00:00.006Z","service":"a","request_uri":"/one/two/three/1"}`,
		/*7*/ `{"timestamp":"2000-01-01T13:00:00.007Z","service":"a","request_uri":"/one/two/three/2"}`,
		/*8*/ `{"timestamp":"2000-01-01T13:00:00.008Z","service":"a","request_uri":"/one/two/three/3/four/"}`,
		/*9*/ `{"timestamp":"2000-01-01T13:00:00.009Z","service":"a","request_uri":"/one/four/three/3/"}`,
		/*10*/ `{"timestamp":"2000-01-01T13:00:00.010Z","service":"a","request_uri":"/two/one/three/2"}`,
	}

	s.insertDocuments(docs)

	s.AssertSearch(`request_uri:"/one"`, docs, []int{9, 8, 7, 6, 5, 4, 3, 2, 1, 0})
	s.AssertSearch(`request_uri:"/two"`, docs, []int{10})
	s.AssertSearch(`request_uri:"/one/two"`, docs, []int{8, 7, 6, 5, 2, 1})
	s.AssertSearch(`request_uri:"/one/two/three"`, docs, []int{8, 7, 6, 5, 2})
	s.AssertSearch(`request_uri:"/one/two/three/1"`, docs, []int{6})
	s.AssertSearch(`request_uri:"/one/two.three"`, docs, []int{4, 3})
	s.AssertSearch(`request_uri:"/one/two.three/four"`, docs, []int{3})
	s.AssertSearch(`request_uri:"/one/*/three"`, docs, []int{9, 8, 7, 6, 5, 2})
	s.AssertSearch(`request_uri:"/two/*/three"`, docs, []int{10})
	s.AssertSearch(`request_uri:"*/three/"`, docs, []int{5})
	s.AssertSearch(`request_uri:"*/three"`, docs, []int{10, 9, 8, 7, 6, 5, 2})
}

func (s *FractionTestSuite) TestSearchRange() {
	docs := []string{
		/*0*/ `{"timestamp":"2000-01-01T13:00:00.000Z","service":"test-service","level":"1"}`,
		/*1*/ `{"timestamp":"2000-01-01T13:00:00.001Z","service":"test-service","level":"3"}`,
		/*2*/ `{"timestamp":"2000-01-01T13:00:00.002Z","service":"test-service","level":"7"}`,
		/*3*/ `{"timestamp":"2000-01-01T13:00:00.003Z","service":"test-service","level":"15"}`,
		/*4*/ `{"timestamp":"2000-01-01T13:00:00.004Z","service":"test-service","level":"31"}`,
		/*5*/ `{"timestamp":"2000-01-01T13:00:00.005Z","service":"test-service","level":"63"}`,
		/*6*/ `{"timestamp":"2000-01-01T13:00:00.006Z","service":"test-service","level":"127"}`,
	}

	s.insertDocuments(docs)

	s.AssertSearch("level:[1, 3]", docs, []int{1, 0})
	s.AssertSearch("level:[1 TO 3]", docs, []int{1, 0})
	s.AssertSearch("level:[0, 63]", docs, []int{5, 4, 3, 2, 1, 0})
	s.AssertSearch("level:[-100, 100]", docs, []int{5, 4, 3, 2, 1, 0})
	s.AssertSearch("level:(0, 3]", docs, []int{1, 0})
	s.AssertSearch("level:(0 TO 3]", docs, []int{1, 0})

	s.AssertSearch("level:[0, *]", docs, []int{6, 5, 4, 3, 2, 1, 0})
	s.AssertSearch("level:[31, *]", docs, []int{6, 5, 4})
	s.AssertSearch("level:(31, *]", docs, []int{6, 5})

	s.AssertSearch("level:[200, 300]", docs, []int{})
	s.AssertSearch("level:(127, 200]", docs, []int{})
}

func (s *FractionTestSuite) TestSearchRe() {
	docs := []string{
		/*0*/ `{"timestamp":"2000-01-01T13:00:00.000Z", "k8s_pod": "foo-1", "v": "[ERROR] Oopsie!"}`,
		/*1*/ `{"timestamp":"2000-01-01T13:00:01.000Z", "k8s_pod": "foo-42", "v": "[INFO] Oopsie!"}`,
		/*2*/ `{"timestamp":"2000-01-01T13:00:02.000Z", "k8s_pod": "bar-1", "v": "[WARN] Oopsie!"}`,
		/*3*/ `{"timestamp":"2000-01-01T13:00:03.000Z", "k8s_pod": "bar-42", "v": "[INFO] Oopsie!"}`,
		/*4*/ `{"timestamp":"2000-01-01T13:00:04.000Z", "k8s_pod": "baz-1", "v": "[DEBUG] Oopsie!"}`,
		/*5*/ `{"timestamp":"2000-01-01T13:00:05.000Z", "k8s_pod": "baz-42","v": "[FATAL] Oopsie!"}`,
		/*6*/ `{"timestamp":"2000-01-01T13:00:06.000Z", "k8s_pod": "baz-42","v": "[FATAL]"}`,
	}

	s.insertDocuments(docs)

	s.AssertSearch(`k8s_pod:re("^(foo|bar)-[\d]+$")`, docs, []int{3, 2, 1, 0})
	s.AssertSearch(`k8s_pod:re("^ba[a-z]-[\d]{1}$")`, docs, []int{4, 2})
	s.AssertSearch(`v:re("\[(ERROR|FATAL)\].*")`, docs, []int{6, 5, 0})
	s.AssertSearch(`v:re("^\[(ERROR|FATAL)\]$")`, docs, []int{6})
	// In tests we transform keyword token to lower-case.
	// So case-sensitive expression will always yield nothing.
	s.AssertSearch(`v:re("(?-i)^\[(ERROR|FATAL)\]$")`, docs, []int{6})
}

func (s *FractionTestSuite) TestSearchIPRange() {
	docs := []string{
		/*0*/ `{"timestamp":"2000-01-01T13:00:00.000Z","service":"gateway-0","level":"1","client_ip":"192.168.31.0"}`,
		/*1*/ `{"timestamp":"2000-01-01T13:00:01.000Z","service":"gateway-1","level":"1","client_ip":"192.168.0.1"}`,
		/*2*/ `{"timestamp":"2000-01-01T13:00:02.000Z","service":"gateway-2","level":"1","client_ip":"192.168.0.2"}`,
		/*3*/ `{"timestamp":"2000-01-01T13:00:03.000Z","service":"gateway-3","level":"1","client_ip":"192.168.0.3"}`,
		/*4*/ `{"timestamp":"2000-01-01T13:00:04.000Z","service":"gateway-0","level":"1","client_ip":"192.168.1.0"}`,
		/*5*/ `{"timestamp":"2000-01-01T13:00:05.000Z","service":"gateway-1","level":"1","client_ip":"192.168.1.1"}`,
		/*6*/ `{"timestamp":"2000-01-01T13:00:06.000Z","service":"gateway-0","level":"1","client_ip":"192.168.1.2"}`,
		/*7*/ `{"timestamp":"2000-01-01T13:00:07.000Z","service":"gateway-1","level":"1","client_ip":"192.168.1.255"}`,
		/*8*/ `{"timestamp":"2000-01-01T13:00:08.000Z","service":"gateway-3","level":"1","client_ip":"192.168.31.0"}`,
		/*9*/ `{"timestamp":"2000-01-01T13:00:09.000Z","service":"api-0","level":"2","client_ip":"172.10.0.1"}`,
		/*10*/ `{"timestamp":"2000-01-01T13:00:10.000Z","service":"api-1","level":"2","client_ip":"172.10.0.100"}`,
		/*11*/ `{"timestamp":"2000-01-01T13:00:11.000Z","service":"api-2","level":"2","client_ip":"172.10.1.50"}`,
		/*12*/ `{"timestamp":"2000-01-01T13:00:12.000Z","service":"api-3","level":"2","client_ip":"172.10.1.200"}`,
		/*13*/ `{"timestamp":"2000-01-01T13:00:13.000Z","service":"api-4","level":"2","client_ip":"172.10.2.1"}`,
		/*14*/ `{"timestamp":"2000-01-01T13:00:14.000Z","service":"backend-0","level":"3","client_ip":"10.53.0.10"}`,
		/*15*/ `{"timestamp":"2000-01-01T13:00:15.000Z","service":"backend-1","level":"3","client_ip":"10.53.0.20"}`,
		/*16*/ `{"timestamp":"2000-01-01T13:00:16.000Z","service":"backend-2","level":"3","client_ip":"10.53.1.30"}`,
		/*17*/ `{"timestamp":"2000-01-01T13:00:17.000Z","service":"backend-3","level":"3","client_ip":"10.53.1.40"}`,
		/*18*/ `{"timestamp":"2000-01-01T13:00:18.000Z","service":"backend-4","level":"3","client_ip":"10.53.2.50"}`,
	}

	s.insertDocuments(docs)

	s.AssertSearch("client_ip:ip_range(192.168.0.0,192.168.0.255)", docs, []int{3, 2, 1})
	s.AssertSearch("client_ip:ip_range(192.168.1.0,192.168.1.255)", docs, []int{7, 6, 5, 4})
	s.AssertSearch("client_ip:ip_range(172.10.0.0,172.10.0.255)", docs, []int{10, 9})
	s.AssertSearch("client_ip:ip_range(172.10.0.0,172.10.255.255)", docs, []int{13, 12, 11, 10, 9})
	s.AssertSearch("client_ip:ip_range(10.53.0.0,10.53.0.255)", docs, []int{15, 14})
	s.AssertSearch("client_ip:ip_range(10.53.0.0,10.53.255.255)", docs, []int{18, 17, 16, 15, 14})

	s.AssertSearch("client_ip:ip_range(192.168.0.0/24)", docs, []int{3, 2, 1})
	s.AssertSearch("client_ip:ip_range(192.168.1.0/24)", docs, []int{7, 6, 5, 4})
	s.AssertSearch("client_ip:ip_range(172.10.0.0/24)", docs, []int{10, 9})
	s.AssertSearch("client_ip:ip_range(10.53.0.0/24)", docs, []int{15, 14})

	s.AssertSearch("client_ip:ip_range(172.10.0.0/16)", docs, []int{13, 12, 11, 10, 9})
	s.AssertSearch("client_ip:ip_range(10.53.0.0/16)", docs, []int{18, 17, 16, 15, 14})

	s.AssertSearch("client_ip:ip_range(192.168.31.0/32)", docs, []int{8, 0})
	s.AssertSearch("client_ip:ip_range(172.10.0.1/32)", docs, []int{9})
}

func (s *FractionTestSuite) TestSearchIn() {
	docs := []string{
		/*0*/ `{"timestamp":"2000-01-01T13:00:00.000Z","message":"starting pod","level":"info","k8s_namespace":"prod","k8s_pod":"proxy-node1"}`,
		/*1*/ `{"timestamp":"2000-01-01T13:00:00.001Z","message":"api call failed","level":"error","k8s_namespace":"prod","k8s_pod":"apiserver-master1"}`,
		/*2*/ `{"timestamp":"2000-01-01T13:00:00.002Z","message":"scheduling task","level":"info","k8s_namespace":"test","k8s_pod":"scheduler-master1"}`,
		/*3*/ `{"timestamp":"2000-01-01T13:00:00.003Z","message":"authentication error","level":"error","k8s_namespace":"test","k8s_pod":"apiserver-master2"}`,
		/*4*/ `{"timestamp":"2000-01-01T13:00:00.004Z","message":"network policy applied","level":"info","k8s_namespace":"prod","k8s_pod":"proxy-node2"}`,
		/*5*/ `{"timestamp":"2000-01-01T13:00:00.005Z","message":"scheduling completed","level":"info","k8s_namespace":"staging","k8s_pod":"scheduler-master2"}`,
		/*6*/ `{"timestamp":"2000-01-01T13:00:00.006Z","message":"connection timeout","level":"error","k8s_namespace":"staging","k8s_pod":"app-backend-1"}`,
		/*7*/ `{"timestamp":"2000-01-01T13:00:00.007Z","message":"health check passed","level":"info","k8s_namespace":"prod","k8s_pod":"app-frontend-1"}`,
		/*8*/ `{"timestamp":"2000-01-01T13:00:00.008Z","message":"database query slow","level":"warn","k8s_namespace":"prod","k8s_pod":"app-backend-2"}`,
		/*9*/ `{"timestamp":"2000-01-01T13:00:00.009Z","message":"cache miss","level":"warn","k8s_namespace":"test","k8s_pod":"app-cache-1"}`,
	}

	s.insertDocuments(docs)

	s.AssertSearch("k8s_namespace:in(prod)", docs, []int{8, 7, 4, 1, 0})
	s.AssertSearch("k8s_namespace:in(test)", docs, []int{9, 3, 2})
	s.AssertSearch("k8s_namespace:in(staging)", docs, []int{6, 5})
	s.AssertSearch("k8s_namespace:in(prod,test)", docs, []int{9, 8, 7, 4, 3, 2, 1, 0})
	s.AssertSearch("k8s_namespace:in(prod,test,staging)", docs, []int{9, 8, 7, 6, 5, 4, 3, 2, 1, 0})

	s.AssertSearch("k8s_pod:in(proxy-*)", docs, []int{4, 0})
	s.AssertSearch("k8s_pod:in(apiserver-*)", docs, []int{3, 1})
	s.AssertSearch("k8s_pod:in(scheduler-*)", docs, []int{5, 2})
	s.AssertSearch("k8s_pod:in(proxy-*,apiserver-*)", docs, []int{4, 3, 1, 0})
	s.AssertSearch("k8s_pod:in(proxy-*,apiserver-*,scheduler-*)", docs, []int{5, 4, 3, 2, 1, 0})

	s.AssertSearch("level:error AND k8s_namespace:in(prod,test)", docs, []int{3, 1})
	s.AssertSearch("level:error AND k8s_namespace:in(prod,test) AND k8s_pod:in(apiserver-*)", docs, []int{3, 1})

	s.AssertSearch(
		`level:error AND k8s_namespace:in(prod,test) AND k8s_pod:in(proxy-*,apiserver-*,scheduler-*)`,
		docs,
		[]int{3, 1})
}

func (s *FractionTestSuite) TestSearchNested() {
	docs := []string{
		/*0*/ `{"timestamp":"2000-01-01T13:00:00.000Z","spans":[{"span_id":"1"},{"span_id":"2"}]}`,
		/*1*/ `{"timestamp":"2000-01-01T13:00:00.001Z","spans":[{"span_id":"2"},{"span_id":"3"}]}`,
		/*2*/ `{"timestamp":"2000-01-01T13:00:00.002Z","spans":[{"span_id":"1"},{"span_id":"3"}]}`,
		/*3*/ `{"timestamp":"2000-01-01T13:00:00.003Z","spans":[{"span_id":"4"},{"span_id":"5"}]}`,
	}

	s.insertDocuments(docs)

	s.AssertSearch("spans.span_id:*", docs, []int{3, 2, 1, 0})
	s.AssertSearch("spans.span_id:1", docs, []int{2, 0})
	s.AssertSearch("spans.span_id:2", docs, []int{1, 0})
	s.AssertSearch("spans.span_id:3", docs, []int{2, 1})
	s.AssertSearch("spans.span_id:4", docs, []int{3})
	s.AssertSearch("spans.span_id:5", docs, []int{3})
}

func (s *FractionTestSuite) TestSearchFromTo() {
	docs := []string{
		/*0*/ `{"timestamp":"2000-01-01T13:00:00.000Z","message":"bad","level":"1","trace_id":"0","service":"0"}`,
		/*1*/ `{"timestamp":"2000-01-01T13:00:00.001Z","message":"good","level":"2","trace_id":"0","service":"1"}`,
		/*2*/ `{"timestamp":"2000-01-01T13:00:00.002Z","message":"bad","level":"3","trace_id":"0","service":"2"}`,
		/*3*/ `{"timestamp":"2000-01-01T13:00:00.003Z","message":"good","level":"4","trace_id":"1","service":"0"}`,
		/*4*/ `{"timestamp":"2000-01-01T13:00:00.004Z","message":"bad","level":"5","trace_id":"1","service":"1"}`,
		/*5*/ `{"timestamp":"2000-01-01T13:00:00.005Z","message":"good","level":"6","trace_id":"1","service":"2"}`,
		/*6*/ `{"timestamp":"2000-01-01T13:00:00.006Z","message":"bad","level":"7","trace_id":"2","service":"0"}`,
		/*7*/ `{"timestamp":"2000-01-01T13:00:00.007Z","message":"good","level":"8","trace_id":"2","service":"1"}`,
	}

	s.insertDocuments(docs)

	assertSearch := func(query string, fromOffset, toOffset int, expectedIndexes []int) {
		s.AssertSearch(s.query(
			query,
			withFrom(fmt.Sprintf("2000-01-01T13:00:00.%03dZ", fromOffset)),
			withTo(fmt.Sprintf("2000-01-01T13:00:00.%03dZ", toOffset))),
			docs, expectedIndexes)
	}

	assertSearch(`message:good`, 0, 7, []int{7, 5, 3, 1})
	assertSearch(`message:bad`, 0, 7, []int{6, 4, 2, 0})
	assertSearch(`message:good`, 0, 6, []int{5, 3, 1})
	assertSearch(`message:bad`, 1, 7, []int{6, 4, 2})

	assertSearch(`message:good OR message:bad`, 2, 6, []int{6, 5, 4, 3, 2})
	assertSearch(`message:good OR message:bad`, 3, 3, []int{3})

	assertSearch(`NOT message:notexists`, 0, 7, []int{7, 6, 5, 4, 3, 2, 1, 0})
	assertSearch(`NOT message:notexists`, 0, 6, []int{6, 5, 4, 3, 2, 1, 0})
	assertSearch(`NOT message:notexists`, 1, 7, []int{7, 6, 5, 4, 3, 2, 1})
	assertSearch(`NOT message:notexists`, 1, 6, []int{6, 5, 4, 3, 2, 1})

	assertSearch(`NOT message:notexists AND message:*`, 1, 6, []int{6, 5, 4, 3, 2, 1})
	assertSearch(`NOT message:notexists AND (message:* OR message:*)`, 1, 6, []int{6, 5, 4, 3, 2, 1})
	assertSearch(`NOT message:notexists AND (message:good OR message:bad)`, 1, 6, []int{6, 5, 4, 3, 2, 1})
	assertSearch(`NOT message:notexists AND message:good`, 1, 6, []int{5, 3, 1})

	assertSearch(`NOT (message:good OR message:bad)`, 0, 7, []int{})
	assertSearch(`NOT (message:good OR message:bad)`, 1, 6, []int{})

	assertSearch(`NOT trace_id:0`, 0, 2, []int{})
	assertSearch(`NOT trace_id:0`, 0, 3, []int{3})
	assertSearch(`NOT trace_id:1`, 3, 5, []int{})
	assertSearch(`NOT trace_id:1`, 2, 6, []int{6, 2})

	assertSearch(`NOT trace_id:0 AND NOT trace_id:2`, 0, 10, []int{5, 4, 3})
	assertSearch(`NOT trace_id:0 AND NOT trace_id:2`, 3, 5, []int{5, 4, 3})
}

// TestSearchFromToNanoseconds tests if SearchParams "from" and "to" params can be specified up to nanoseconds since they are of seq.MID type.
// However, seq-db API doesn't support searching with queries with "from" and "to" specified in nanos. Only millis are supported.
func (s *FractionTestSuite) TestSearchFromToNanoseconds() {
	docs := []string{
		/*0*/ `{"timestamp":"2000-01-01T13:00:00.000000000Z","message":"bad","level":"1","trace_id":"0","service":"0"}`,
		/*1*/ `{"timestamp":"2000-01-01T13:00:00.000000001Z","message":"good","level":"2","trace_id":"0","service":"1"}`,
		/*2*/ `{"timestamp":"2000-01-01T13:00:00.000000002Z","message":"bad","level":"3","trace_id":"0","service":"2"}`,
		/*3*/ `{"timestamp":"2000-01-01T13:00:00.000000003Z","message":"good","level":"4","trace_id":"1","service":"0"}`,
		/*4*/ `{"timestamp":"2000-01-01T13:00:00.000000004Z","message":"bad","level":"5","trace_id":"1","service":"1"}`,
		/*5*/ `{"timestamp":"2000-01-01T13:00:00.000000005Z","message":"good","level":"6","trace_id":"1","service":"2"}`,
		/*6*/ `{"timestamp":"2000-01-01T13:00:00.000000006Z","message":"bad","level":"7","trace_id":"2","service":"0"}`,
		/*7*/ `{"timestamp":"2000-01-01T13:00:00.000000007Z","message":"good","level":"8","trace_id":"2","service":"1"}`,
	}

	s.insertDocuments(docs)

	assertSearch := func(query string, fromOffset, toOffset int, expectedIndexes []int) {
		s.AssertSearch(s.query(
			query,
			withFrom(fmt.Sprintf("2000-01-01T13:00:00.000000%03dZ", fromOffset)),
			withTo(fmt.Sprintf("2000-01-01T13:00:00.000000%03dZ", toOffset))),
			docs, expectedIndexes)
	}

	assertSearch(`message:good`, 0, 7, []int{7, 5, 3, 1})
	assertSearch(`message:bad`, 0, 7, []int{6, 4, 2, 0})
	assertSearch(`message:good`, 0, 6, []int{5, 3, 1})
	assertSearch(`message:bad`, 1, 7, []int{6, 4, 2})
}

func (s *FractionTestSuite) TestSearchWithLimit() {
	docs := []string{
		/*0*/ `{"timestamp":"2000-01-01T13:00:00.000Z","message":"bad","level":"1","trace_id":"0","service":"0"}`,
		/*1*/ `{"timestamp":"2000-01-01T13:00:00.001Z","message":"good","level":"2","trace_id":"0","service":"1"}`,
		/*2*/ `{"timestamp":"2000-01-01T13:00:00.002Z","message":"bad","level":"3","trace_id":"0","service":"2"}`,
		/*3*/ `{"timestamp":"2000-01-01T13:00:00.003Z","message":"good","level":"4","trace_id":"1","service":"0"}`,
		/*4*/ `{"timestamp":"2000-01-01T13:00:00.004Z","message":"bad","level":"5","trace_id":"1","service":"1"}`,
		/*5*/ `{"timestamp":"2000-01-01T13:00:00.005Z","message":"good","level":"6","trace_id":"1","service":"2"}`,
		/*6*/ `{"timestamp":"2000-01-01T13:00:00.006Z","message":"bad","level":"7","trace_id":"2","service":"0"}`,
		/*7*/ `{"timestamp":"2000-01-01T13:00:00.007Z","message":"good","level":"8","trace_id":"2","service":"1"}`,
	}

	s.insertDocuments(docs)

	s.AssertSearch(s.query("message:good"), docs, []int{7, 5, 3, 1})
	s.AssertSearch(s.query("message:good", withLimit(3)), docs, []int{7, 5, 3})
	s.AssertSearch(s.query(
		"message:good",
		withLimit(2),
		withFrom("2000-01-01T13:00:00.000Z"),
		withTo("2000-01-01T13:00:00.005Z")),
		docs,
		[]int{5, 3})
}

func (s *FractionTestSuite) TestSearchWithOffsetId() {
	docs := []string{
		`{"timestamp":"2000-01-01T12:59:59.999Z","message":"outsider1"}`,
		`{"timestamp":"2000-01-01T12:59:59.999Z","message":"outsider2"}`,
		`{"timestamp":"2000-01-01T13:00:00.000Z","message":"bad"}`,
		`{"timestamp":"2000-01-01T13:00:00.000Z","message":"good"}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","message":"bad"}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","message":"good"}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","message":"bad"}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","message":"good"}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","message":"bad"}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","message":"good"}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","message":"bad"}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","message":"good"}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","message":"bad"}`,
		`{"timestamp":"2000-01-01T13:00:00.004Z","message":"ugly"}`,
		`{"timestamp":"2000-01-01T13:00:00.004Z","message":"ugly"}`,
	}

	s.insertDocuments(docs)

	// validate that we can page through fraction using offset id in both orders.
	// every message must appear exactly once. some docs have same MID

	for _, order := range []seq.DocsOrder{seq.DocsOrderDesc, seq.DocsOrderAsc} {
		searchParams := s.query("message:*",
			withFrom("2000-01-01T13:00:00.000Z"),
			withTo("2000-01-01T13:00:00.003Z"),
			withLimit(2))
		searchParams.Order = order

		ids := make(map[seq.ID]bool)

		for {
			qpr, err := s.fraction.Search(context.Background(), *searchParams)
			s.Require().NoError(err, "search failed")
			if len(qpr.IDs) == 0 {
				break
			}

			qprIDs := qpr.IDs.IDs()
			for _, id := range qprIDs {
				ids[id] = true
			}
			// switch to the next page
			searchParams.OffsetId = qprIDs[len(qprIDs)-1]
		}

		s.Require().Equal(11, len(ids), "duplicate IDs found")
	}
}

func (s *FractionTestSuite) TestSearchWithTotal() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:01.549Z","message": "apple banana smoothie"}`,
		`{"timestamp":"2000-01-01T13:00:02.690Z","message": "fruit salad"}`,
		`{"timestamp":"2000-01-01T13:00:03.102Z","message": "banana pineapple smoothie"}`,
		`{"timestamp":"2000-01-01T13:00:03.052Z","message": "apple juice"}`,
		`{"timestamp":"2000-01-01T13:00:04.999Z","message": "banana"}`,
		`{"timestamp":"2000-01-01T13:00:05.000Z","message": "apple juice"}`,
		`{"timestamp":"2000-01-01T13:00:10.777Z","message": "apple banana"}`,
		`{"timestamp":"2000-01-01T13:00:15.100Z","message": "cherry pie"}`,
		`{"timestamp":"2000-01-01T13:00:15.200Z","message": "apple tart"}`,
		`{"timestamp":"2000-01-01T13:00:15.300Z","message": "bread crisp"}`,
		`{"timestamp":"2000-01-01T13:00:20.500Z","message": "orange juice"}`,
		`{"timestamp":"2000-01-01T13:00:25.600Z","message": "apple cider"}`,
	}

	s.insertDocuments(docs)

	qpr, err := s.fraction.Search(context.Background(), *s.query("message:apple", withLimit(3), withTotal()))
	s.Require().NoError(err, "search failed")
	s.Require().Equal(uint64(6), qpr.Total)
	s.Require().Equal(3, qpr.IDs.Len())

	qpr, err = s.fraction.Search(context.Background(), *s.query("message:*", withLimit(4), withTotal()))
	s.Require().NoError(err, "search failed")
	s.Require().Equal(uint64(12), qpr.Total)
	s.Require().Equal(4, qpr.IDs.Len())
}

func (s *FractionTestSuite) TestSearchHist() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:01.549Z","message": "apple banana smoothie"}`,
		`{"timestamp":"2000-01-01T13:00:02.690Z","message": "apple banana salad"}`,
		`{"timestamp":"2000-01-01T13:00:03.102Z","message": "apple banana pineapple smoothie"}`,
		`{"timestamp":"2000-01-01T13:00:03.052Z","message": "apple juice"}`,
		`{"timestamp":"2000-01-01T13:00:04.999Z","message": "banana"}`,
		`{"timestamp":"2000-01-01T13:00:05.000Z","message": "apple juice"}`,
		`{"timestamp":"2000-01-01T13:00:10.777Z","message": "apple banana"}`,
		`{"timestamp":"2000-01-01T13:00:15.100Z","message": "apple pie"}`,
		`{"timestamp":"2000-01-01T13:00:15.200Z","message": "apple tart"}`,
		`{"timestamp":"2000-01-01T13:00:15.300Z","message": "apple crisp"}`,
		`{"timestamp":"2000-01-01T13:00:20.500Z","message": "orange juice"}`,
		`{"timestamp":"2000-01-01T13:00:25.600Z","message": "apple cider"}`,
	}

	s.insertDocuments(docs)

	s.AssertHist(s.query("message:apple", withHist(1000)), map[string]uint64{
		"2000-01-01T13:00:01.000Z": 1,
		"2000-01-01T13:00:02.000Z": 1,
		"2000-01-01T13:00:03.000Z": 2,
		"2000-01-01T13:00:05.000Z": 1,
		"2000-01-01T13:00:10.000Z": 1,
		"2000-01-01T13:00:15.000Z": 3,
		"2000-01-01T13:00:25.000Z": 1,
	})
	s.AssertHist(s.query("message:apple", withHist(3000)), map[string]uint64{
		"2000-01-01T13:00:00.000Z": 2,
		"2000-01-01T13:00:03.000Z": 3,
		"2000-01-01T13:00:09.000Z": 1,
		"2000-01-01T13:00:15.000Z": 3,
		"2000-01-01T13:00:24.000Z": 1,
	})
	s.AssertHist(s.query("message:*", withHist(1000)), map[string]uint64{
		"2000-01-01T13:00:01.000Z": 1,
		"2000-01-01T13:00:02.000Z": 1,
		"2000-01-01T13:00:03.000Z": 2,
		"2000-01-01T13:00:04.000Z": 1,
		"2000-01-01T13:00:05.000Z": 1,
		"2000-01-01T13:00:10.000Z": 1,
		"2000-01-01T13:00:15.000Z": 3,
		"2000-01-01T13:00:20.000Z": 1,
		"2000-01-01T13:00:25.000Z": 1,
	})
	s.AssertHist(s.query("message:*", withHist(2000)), map[string]uint64{
		"2000-01-01T13:00:00.000Z": 1,
		"2000-01-01T13:00:02.000Z": 3,
		"2000-01-01T13:00:04.000Z": 2,
		"2000-01-01T13:00:10.000Z": 1,
		"2000-01-01T13:00:14.000Z": 3,
		"2000-01-01T13:00:20.000Z": 1,
		"2000-01-01T13:00:24.000Z": 1,
	})
	s.AssertHist(s.query(
		"message:*",
		withFrom("2000-01-01T13:00:03.000Z"),
		withTo("2000-01-01T13:00:15.000Z"),
		withHist(1000)),
		map[string]uint64{
			"2000-01-01T13:00:03.000Z": 2,
			"2000-01-01T13:00:04.000Z": 1,
			"2000-01-01T13:00:05.000Z": 1,
			"2000-01-01T13:00:10.000Z": 1,
		})
	s.AssertHist(s.query(
		"message:*",
		withFrom("2000-01-01T13:00:03.000Z"),
		withTo("2000-01-01T13:00:15.000Z"),
		withHist(1000)),
		map[string]uint64{
			"2000-01-01T13:00:03.000Z": 2,
			"2000-01-01T13:00:04.000Z": 1,
			"2000-01-01T13:00:05.000Z": 1,
			"2000-01-01T13:00:10.000Z": 1,
		})
	// Limit doesn't `limit` histogram but only query results
	s.AssertHist(s.query(
		"message:*",
		withFrom("2000-01-01T13:00:03.000Z"),
		withTo("2000-01-01T13:00:15.000Z"),
		withLimit(1),
		withHist(1000)),
		map[string]uint64{
			"2000-01-01T13:00:03.000Z": 2,
			"2000-01-01T13:00:04.000Z": 1,
			"2000-01-01T13:00:05.000Z": 1,
			"2000-01-01T13:00:10.000Z": 1,
		})
}

func (s *FractionTestSuite) TestBasicAggregation() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","message":"bad","level":"1","trace_id":"0","service":"proxy"}`,
		`{"timestamp":"2000-01-01T13:00:01.000Z","message":"good","level":"2","trace_id":"0","service":"gateway"}`,
		`{"timestamp":"2000-01-01T13:00:01.000Z","message":"bad","level":"3","trace_id":"0","service":"scheduler"}`,
		`{"timestamp":"2000-01-01T13:00:03.000Z","message":"good","level":"1","trace_id":"1","service":"proxy"}`,
		`{"timestamp":"2000-01-01T13:00:04.000Z","message":"bad","level":"1","trace_id":"1","service":"gateway"}`,
		`{"timestamp":"2000-01-01T13:00:05.000Z","message":"good","level":"1","trace_id":"1","service":"gateway"}`,
	}

	s.insertDocuments(docs)

	assertAggSearch := func(searchParams *processor.SearchParams, expected []map[string]uint64) {
		qpr, err := s.fraction.Search(context.Background(), *searchParams)
		s.Require().NoError(err, "search failed")

		s.Require().Equal(len(expected), len(qpr.Aggs))
		for i := range expected {
			tokens := qpr.Aggs[i].Tokens[0].NewIter()
			samples := qpr.Aggs[i].Values[0].NewSamplesIter()
			for tokens.Next() {
				samples.Next()
				token := string(tokens.Value())
				s.Require().Equalf(int64(expected[i][token]), samples.Samples().Total, "failed for token %s", token)
			}
		}
	}

	assertAggSearch(
		s.query(
			"message:*",
			withAggQuery(processor.AggQuery{GroupBy: aggField("service")})),
		[]map[string]uint64{
			{gateway: 3, proxy: 2, scheduler: 1},
		})
	assertAggSearch(
		s.query(
			"message:good",
			withAggQuery(processor.AggQuery{GroupBy: aggField("service")})),
		[]map[string]uint64{
			{gateway: 2, proxy: 1},
		})
	assertAggSearch(
		s.query(
			"message:*",
			withAggQuery(processor.AggQuery{GroupBy: aggField("level")})),
		[]map[string]uint64{
			{"1": 4, "2": 1, "3": 1},
		})
	assertAggSearch(
		s.query(
			"message:*",
			withAggQuery(processor.AggQuery{GroupBy: aggField("service")}),
			withAggQuery(processor.AggQuery{GroupBy: aggField("level")})),
		[]map[string]uint64{
			{gateway: 3, proxy: 2, scheduler: 1},
			{"1": 4, "2": 1, "3": 1},
		})
}

func (s *FractionTestSuite) TestCornersID() {
	mid := seq.MID(946731600000000000)

	s.insertDocuments([]string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"sum1","v":1}`,
	})

	s.Require().Equal(mid, s.fraction.Info().From)
	s.Require().Equal(mid, s.fraction.Info().To)

	data, err := s.fraction.Fetch(s.T().Context(), []seq.ID{{
		MID: seq.MID(mid),
		RID: 0,
	}}, false)

	s.Require().NoError(err)
	// [Fetch] returns `nil` for every non-found id.
	s.Require().Equal([][]byte{nil}, data)

	data, err = s.fraction.Fetch(s.T().Context(), []seq.ID{{
		MID: seq.MID(mid),
		RID: seq.SystemRID,
	}}, false)

	s.Require().NoError(err)
	// [Fetch] returns `nil` for every non-found id.
	s.Require().Equal([][]byte{nil}, data)
}

func (s *FractionTestSuite) TestAggSum() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"sum1","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","service":"some_log","v":2}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","service":"sum1","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","service":"sum1","v":-1}`,
		`{"timestamp":"2000-01-01T13:00:00.004Z","service":"sum1","v":-0}`,
		`{"timestamp":"2000-01-01T13:00:00.005Z","service":"sum1","v":+0}`,
		`{"timestamp":"2000-01-01T13:00:00.006Z","service":"sum1","v":0}`,
		`{"timestamp":"2000-01-01T13:00:00.007Z","service":"sum1"}`,
		`{"timestamp":"2000-01-01T13:00:00.008Z","service":"sum2","v":-1}`,
		`{"timestamp":"2000-01-01T13:00:00.009Z","service":"sum2","v":-3}`,
		`{"timestamp":"2000-01-01T13:00:00.010Z","service":"sum2","v":-4}`,
		`{"timestamp":"2000-01-01T13:00:00.011Z","service":"sum3","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.012Z","service":"sum4","v":99}`,
		`{"timestamp":"2000-01-01T13:00:00.013Z","service":"sum4","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.014Z","service":"sum4","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.015Z","service":"sum4","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.016Z","service":"sum4","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.017Z","service":"sum4","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.018Z","service":"sum5","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.019Z","service":"sum5"}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:sum*",
		withAggQuery(processor.AggQuery{
			Field:   aggField("v"),
			GroupBy: aggField("service"),
			Func:    seq.AggFuncSum,
		}))
	expectedBuckets := []seq.AggregationBucket{
		{Name: "sum4", Value: 104, NotExists: 0},
		{Name: "sum1", Value: 1, NotExists: 1},
		{Name: "sum3", Value: 1, NotExists: 0},
		{Name: "sum5", Value: 1, NotExists: 1},
		{Name: "sum2", Value: -8, NotExists: 0},
	}
	s.AssertAggregation(searchParams, seq.AggregateArgs{Func: seq.AggFuncSum}, expectedBuckets)
}

func (s *FractionTestSuite) TestAggSumTimeSeries() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"sum1","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"sum1","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"sum1","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"sum2","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"sum2","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"sum3","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"sum4","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"sum4","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"sum4"}`,
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"sum5","v":1}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:sum*",
		withAggQuery(processor.AggQuery{
			Field:    aggField("v"),
			GroupBy:  aggField("service"),
			Func:     seq.AggFuncSum,
			Interval: 1000,
		}))
	expectedBuckets := []seq.AggregationBucket{
		// all NotExists go to a dedicated bucket with MID=0 in time series mode
		{Name: "sum4", MID: seq.MID(0), Value: math.NaN(), NotExists: 1},
		{Name: "sum4", MID: seq.TimeToMID(mustParseTime("2000-01-01T13:00:00.000Z")), Value: 2, NotExists: 0},
		{Name: "sum1", MID: seq.TimeToMID(mustParseTime("2000-01-01T13:00:00.000Z")), Value: 3, NotExists: 0},
		{Name: "sum3", MID: seq.TimeToMID(mustParseTime("2000-01-01T13:00:00.000Z")), Value: 1, NotExists: 0},
		{Name: "sum5", MID: seq.TimeToMID(mustParseTime("2000-01-01T13:00:00.000Z")), Value: 1, NotExists: 0},
		{Name: "sum2", MID: seq.TimeToMID(mustParseTime("2000-01-01T13:00:00.000Z")), Value: 2, NotExists: 0},
	}
	s.AssertAggregation(searchParams, seq.AggregateArgs{Func: seq.AggFuncSum}, expectedBuckets)
}

func (s *FractionTestSuite) TestAggMin() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"min1","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","service":"min1","v":2}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","service":"min2","v":3}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","service":"min2","v":"-10"}`,
		`{"timestamp":"2000-01-01T13:00:00.004Z","service":"min4"}`,
		`{"timestamp":"2000-01-01T13:00:00.005Z","service":"min4"}`,
		`{"timestamp":"2000-01-01T13:00:00.006Z","service":"min4"}`,
		`{"timestamp":"2000-01-01T13:00:00.007Z","service":"min4"}`,
		`{"timestamp":"2000-01-01T13:00:00.008Z","service":"min4"}`,
		`{"timestamp":"2000-01-01T13:00:00.009Z","service":"min4"}`,
		`{"timestamp":"2000-01-01T13:00:00.010Z","service":"min4"}`,
		`{"timestamp":"2000-01-01T13:00:00.011Z","service":null,"v":null}`,
		`{"timestamp":"2000-01-01T13:00:00.012Z","v":null}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:min*",
		withAggQuery(processor.AggQuery{
			Field:   aggField("v"),
			GroupBy: aggField("service"),
			Func:    seq.AggFuncMin,
		}))
	expectedBuckets := []seq.AggregationBucket{
		{Name: "min4", Value: math.NaN(), NotExists: 7},
		{Name: "min2", Value: -10, NotExists: 0},
		{Name: "min1", Value: 1, NotExists: 0},
	}
	s.AssertAggregation(searchParams, seq.AggregateArgs{Func: seq.AggFuncMin}, expectedBuckets)
}

func (s *FractionTestSuite) TestAggMax() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"max1","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","service":"max1","v":2}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","service":"max2","v":3}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","service":"max2","v":"-10"}`,
		`{"timestamp":"2000-01-01T13:00:00.004Z","service":"max4"}`,
		`{"timestamp":"2000-01-01T13:00:00.005Z","service":"max4"}`,
		`{"timestamp":"2000-01-01T13:00:00.006Z","service":null,"v":null}`,
		`{"timestamp":"2000-01-01T13:00:00.007Z","v":null}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:max*",
		withAggQuery(processor.AggQuery{
			Field:   aggField("v"),
			GroupBy: aggField("service"),
			Func:    seq.AggFuncMax,
		}))
	expectedBuckets := []seq.AggregationBucket{
		{Name: "max2", Value: 3, NotExists: 0},
		{Name: "max1", Value: 2, NotExists: 0},
		{Name: "max4", Value: math.NaN(), NotExists: 2},
	}
	s.AssertAggregation(searchParams, seq.AggregateArgs{Func: seq.AggFuncMax}, expectedBuckets)
}

func (s *FractionTestSuite) TestAggLimit() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"srv1","v":10}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","service":"srv2","v":-10}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","service":"srv3","v":5}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","service":"srv1","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","service":"srv4","v":6}`,
		`{"timestamp":"2000-01-01T13:00:00.004Z","service":"srv5","v":7}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:srv*",
		withAggQuery(processor.AggQuery{
			Field:   aggField("v"),
			GroupBy: aggField("service"),
			Func:    seq.AggFuncMin,
		}))

	s.AssertAggregation(searchParams, seq.AggregateArgs{
		Func:  seq.AggFuncMin,
		Limit: seq.AggLimit{Limit: 2, Order: seq.AggOrderAsc},
	}, []seq.AggregationBucket{
		{Name: "srv2", Value: -10, NotExists: 0},
		{Name: "srv1", Value: 1, NotExists: 0},
	})
}

// TestAggLimitWithNaN tests that empty (NaN values) lose in top-k competition
func (s *FractionTestSuite) TestAggLimitWithNaN() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"srv1","v":5}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","service":"srv2","v":-10}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","service":"srv3","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","service":"srv4"}`,
		`{"timestamp":"2000-01-01T13:00:00.004Z","service":"srv5"}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:srv*",
		withAggQuery(processor.AggQuery{
			Field:   aggField("v"),
			GroupBy: aggField("service"),
			Func:    seq.AggFuncMin,
		}))

	s.AssertAggregation(searchParams, seq.AggregateArgs{
		Func:  seq.AggFuncMin,
		Limit: seq.AggLimit{Limit: 2, Order: seq.AggOrderAsc},
	}, []seq.AggregationBucket{
		{Name: "srv2", Value: -10, NotExists: 0},
		{Name: "srv3", Value: 1, NotExists: 0},
	})

	s.AssertAggregation(searchParams, seq.AggregateArgs{
		Func:  seq.AggFuncMin,
		Limit: seq.AggLimit{Limit: 2, Order: seq.AggOrderDesc},
	}, []seq.AggregationBucket{
		{Name: "srv1", Value: 5, NotExists: 0},
		{Name: "srv3", Value: 1, NotExists: 0},
	})

	s.AssertAggregation(searchParams, seq.AggregateArgs{
		Func:  seq.AggFuncMin,
		Limit: seq.AggLimit{Limit: 4, Order: seq.AggOrderAsc},
	}, []seq.AggregationBucket{
		{Name: "srv2", Value: -10, NotExists: 0},
		{Name: "srv3", Value: 1, NotExists: 0},
		{Name: "srv1", Value: 5, NotExists: 0},
		{Name: "srv4", Value: math.NaN(), NotExists: 1},
	})
}

func (s *FractionTestSuite) TestAggLimitAllNan() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"srv1"}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","service":"srv2"}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","service":"srv3"}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","service":"srv4"}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","service":"srv1"}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:srv*",
		withAggQuery(processor.AggQuery{
			Field:   aggField("v"),
			GroupBy: aggField("service"),
			Func:    seq.AggFuncMin,
		}))

	s.AssertAggregation(searchParams, seq.AggregateArgs{
		Func:  seq.AggFuncMin,
		Limit: seq.AggLimit{Limit: 3, Order: seq.AggOrderAsc},
	}, []seq.AggregationBucket{
		{Name: "srv1", Value: math.NaN(), NotExists: 2},
		{Name: "srv2", Value: math.NaN(), NotExists: 1},
		{Name: "srv3", Value: math.NaN(), NotExists: 1},
	})
}

func (s *FractionTestSuite) TestAggQuantile() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"quantile1","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","service":"quantile1","v":2}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","service":"quantile1","v":3}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","service":"quantile1","v":4}`,
		`{"timestamp":"2000-01-01T13:00:00.004Z","service":"quantile1","v":5}`,
		`{"timestamp":"2000-01-01T13:00:00.005Z","service":"quantile1","v":6}`,
		`{"timestamp":"2000-01-01T13:00:00.006Z","service":"quantile1","v":7}`,
		`{"timestamp":"2000-01-01T13:00:00.007Z","service":"quantile1","v":8}`,
		`{"timestamp":"2000-01-01T13:00:00.008Z","service":"quantile1","v":9}`,
		`{"timestamp":"2000-01-01T13:00:00.009Z","service":"quantile1","v":10}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:quantile*",
		withAggQuery(processor.AggQuery{
			Field:     aggField("v"),
			GroupBy:   aggField("service"),
			Func:      seq.AggFuncQuantile,
			Quantiles: []float64{0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.75, 0.8, 0.9, 0.99, 0.999, 0.99999999},
		}))
	expectedBuckets := []seq.AggregationBucket{
		{
			Name:      "quantile1",
			Value:     1,
			Quantiles: []float64{1, 2, 3, 4, 5, 6, 6, 7, 8, 8, 9, 10, 10, 10},
			NotExists: 0,
		},
	}
	s.AssertAggregation(searchParams, seq.AggregateArgs{
		Func:      seq.AggFuncQuantile,
		Quantiles: []float64{0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.75, 0.8, 0.9, 0.99, 0.999, 0.99999999},
	}, expectedBuckets)
}

func (s *FractionTestSuite) TestAggUnique() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"some_log","level":2}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","service":"unique1","level":3}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","service":"unique2","level":3}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","service":"unique2","level":3}`,
		`{"timestamp":"2000-01-01T13:00:00.004Z","service":"unique3","level":3}`,
		`{"timestamp":"2000-01-01T13:00:00.005Z","service":"unique3","level":2}`,
		`{"timestamp":"2000-01-01T13:00:00.006Z","service":"unique4","level":3}`,
		`{"timestamp":"2000-01-01T13:00:00.007Z","service":"unique4","level":2}`,
		`{"timestamp":"2000-01-01T13:00:00.008Z","service":"unique4","level":3}`,
		`{"timestamp":"2000-01-01T13:00:00.009Z","service":"unique5","level":3}`,
		`{"timestamp":"2000-01-01T13:00:00.010Z","level":3}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"level:3",
		withAggQuery(processor.AggQuery{
			GroupBy: aggField("service"),
			Func:    seq.AggFuncUnique,
		}))
	expectedBuckets := []seq.AggregationBucket{
		{Name: "unique1", Value: 0, NotExists: 0},
		{Name: "unique2", Value: 0, NotExists: 0},
		{Name: "unique3", Value: 0, NotExists: 0},
		{Name: "unique4", Value: 0, NotExists: 0},
		{Name: "unique5", Value: 0, NotExists: 0},
	}
	s.AssertAggregation(searchParams, seq.AggregateArgs{Func: seq.AggFuncUnique}, expectedBuckets)
}

func (s *FractionTestSuite) TestAggSumWithoutGroupBy() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","v":1,"service":"sum_without_group_by"}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","v":1,"service":"sum_without_group_by"}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","v":2,"service":"sum_without_group_by"}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","v":1,"service":"sum_without_group_by"}`,
		`{"timestamp":"2000-01-01T13:00:00.004Z","v":1,"service":"sum_without_group_by"}`,
		`{"timestamp":"2000-01-01T13:00:00.005Z","v":1,"service":"sum_without_group_by"}`,
		`{"timestamp":"2000-01-01T13:00:00.006Z","v":1,"service":"sum_without_group_by"}`,
		`{"timestamp":"2000-01-01T13:00:00.007Z","v":2,"service":"sum_without_group_by"}`,
		`{"timestamp":"2000-01-01T13:00:00.008Z","v":-0,"service":"sum_without_group_by"}`,
		`{"timestamp":"2000-01-01T13:00:00.009Z","v":+0,"service":"sum_without_group_by"}`,
		`{"timestamp":"2000-01-01T13:00:00.010Z","v":0,"service":"sum_without_group_by"}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		`service:"sum_without_group_by"`,
		withAggQuery(processor.AggQuery{
			Field: aggField("v"),
			Func:  seq.AggFuncSum,
		}))
	expectedBuckets := []seq.AggregationBucket{
		{Name: "", Value: 10, NotExists: 0},
	}
	s.AssertAggregation(searchParams, seq.AggregateArgs{Func: seq.AggFuncSum}, expectedBuckets)
}

func (s *FractionTestSuite) TestAggMaxWithoutGroupBy() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","v":100,"service":"max_without_group_by"}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","v":-200,"service":"max_without_group_by"}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","v":300,"service":"max_without_group_by"}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","v":-300,"service":"max_without_group_by"}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		`service:"max_without_group_by"`,
		withAggQuery(processor.AggQuery{
			Field: aggField("v"),
			Func:  seq.AggFuncMax,
		}))
	expectedBuckets := []seq.AggregationBucket{
		{Name: "", Value: 300, NotExists: 0},
	}
	s.AssertAggregation(searchParams, seq.AggregateArgs{Func: seq.AggFuncMax}, expectedBuckets)
}

// TestAggNotExists covers not_exists behaviour for different aggregations
func (s *FractionTestSuite) TestAggNotExists() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","id": 1,"service":"srv1","rps":1,"request_took":100}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","id": 2,"service":"srv1","rps":5}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","id": 3,"service":"srv2","rps":7}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","id": 4,"service":"srv2"}`,
		`{"timestamp":"2000-01-01T13:00:00.004Z","id": 5,"rps":9}`,
		`{"timestamp":"2000-01-01T13:00:00.005Z","id": 6}`,
		`{"timestamp":"2000-01-01T13:00:00.006Z","id": 7,"rps":8,"request_took":300}`,
		`{"timestamp":"2000-01-01T13:00:00.007Z","value":"test"}`,
	}

	s.insertDocuments(docs)

	s.Run("two source max(rps) by service", func() {
		searchParams := s.query(
			"_exists_:id",
			withAggQuery(processor.AggQuery{
				Field:   aggField("rps"),
				GroupBy: aggField("service"),
				Func:    seq.AggFuncMax,
			}))

		qpr, err := s.fraction.Search(context.Background(), *searchParams)
		s.Require().NoError(err)
		result := qpr.Aggregate([]seq.AggregateArgs{{Func: seq.AggFuncMax}})[0]

		s.Require().Len(result.Buckets, 2)

		for _, bucket := range result.Buckets {
			switch bucket.Name {
			case "srv1":
				s.Require().Equal(5.0, bucket.Value)
				s.Require().Zero(bucket.NotExists)
			case "srv2":
				s.Require().Equal(7.0, bucket.Value)
				s.Require().Equal(int64(1), bucket.NotExists)
			default:
				s.Require().Failf("unexpected bucket", "bucket %s", bucket.Name)
			}
		}

		// TwoSourceAggregator doesn't account id=6 doc. result.NotExists basically answers "how many rps samples we have lost due
		// to group by field (`service`) not existing", not how many docs doesn't have group by field (`service`)
		s.Require().Equal(int64(2), result.NotExists)
	})

	s.Run("count by service", func() {
		searchParams := s.query(
			"_exists_:id",
			withAggQuery(processor.AggQuery{
				GroupBy: aggField("service"),
				Func:    seq.AggFuncCount,
			}))

		qpr, err := s.fraction.Search(context.Background(), *searchParams)
		s.Require().NoError(err)
		result := qpr.Aggregate([]seq.AggregateArgs{{Func: seq.AggFuncCount}})[0]

		s.Require().Len(result.Buckets, 3)
		for _, bucket := range result.Buckets {
			switch bucket.Name {
			case "srv1":
				s.Require().Equal(2.0, bucket.Value)
			case "srv2":
				s.Require().Equal(2.0, bucket.Value)
			case "_not_exists":
				s.Require().Equal(3.0, bucket.Value)
			default:
				s.Require().Failf("unexpected bucket", "bucket %s", bucket.Name)
			}
		}

		// id=6 is accounted for count agg. Count agg reports how many docs are missing group by field (`service`)
		s.Require().Equal(int64(3), result.NotExists)
	})

	s.Run("fields max(rps), max(request_took) by service", func() {
		searchParams := s.query(
			"_exists_:id",
			withAggQuery(processor.AggQuery{
				GroupBy: aggField("service"),
				Fields: []processor.AggField{
					multiFieldArg("rps", seq.AggFuncMax),
					multiFieldArg("request_took", seq.AggFuncMax),
				},
			}))

		qpr, err := s.fraction.Search(context.Background(), *searchParams)
		s.Require().NoError(err)
		result := qpr.Aggregate([]seq.AggregateArgs{multiFieldAggregateArgs(searchParams.AggQ[0])})[0]

		s.Require().Len(result.Buckets, 2)
		for _, bucket := range result.Buckets {
			switch bucket.Name {
			case "srv1":
				s.Require().Equal(5.0, bucket.Values[0].Value)
				s.Require().Zero(bucket.Values[0].NotExists)
				s.Require().Equal(100.0, bucket.Values[1].Value)
				s.Require().Equal(int64(1), bucket.Values[1].NotExists)
			case "srv2":
				s.Require().Equal(7.0, bucket.Values[0].Value)
				s.Require().Equal(int64(1), bucket.Values[0].NotExists)
				s.Require().True(math.IsNaN(bucket.Values[1].Value))
				s.Require().Equal(int64(2), bucket.Values[1].NotExists)
			default:
				s.Require().Failf("unexpected bucket", "bucket %s", bucket.Name)
			}
		}

		// Counts each doc which is missing group by field (`service`). The semantics are closer to count aggregator.
		// At the same time, each bucket.Values[i] has proper not_exists set
		s.Require().Equal(int64(3), result.NotExists)
	})
}

func (s *FractionTestSuite) TestAggAvgWithoutGroupBy() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","v":200,"service":"avg_without_group_by"}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","v":500,"service":"avg_without_group_by"}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		`service:"avg_without_group_by"`,
		withAggQuery(processor.AggQuery{
			Field: aggField("v"),
			Func:  seq.AggFuncAvg,
		}))
	expectedBuckets := []seq.AggregationBucket{
		{Name: "", Value: 350, NotExists: 0},
	}
	s.AssertAggregation(searchParams, seq.AggregateArgs{Func: seq.AggFuncAvg}, expectedBuckets)
}

func (s *FractionTestSuite) TestAggUniqueCountTimeSeries() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:01.000Z","service":"service1","level":1}`,
		`{"timestamp":"2000-01-01T13:00:01.000Z","service":"service1","level":2}`,
		`{"timestamp":"2000-01-01T13:00:01.000Z","service":"service1","level":3}`,
		`{"timestamp":"2000-01-01T13:00:01.000Z","service":"service2","level":1}`,
		`{"timestamp":"2000-01-01T13:00:01.000Z","service":"service2","level":2}`,
		`{"timestamp":"2000-01-01T13:00:01.000Z","service":"service3","level":1}`,
		`{"timestamp":"2000-01-01T13:00:01.000Z","service":"service4","level":1}`,
		`{"timestamp":"2000-01-01T13:00:01.000Z","service":"service4","level":1}`,
		`{"timestamp":"2000-01-01T13:00:01.000Z","service":"service4","level":2}`,
		`{"timestamp":"2000-01-01T13:00:01.000Z","service":"service4"}`,
	}

	s.insertDocuments(docs)
	searchParams := s.query(
		"service:service*",
		withAggQuery(processor.AggQuery{
			Field:    aggField("level"),
			GroupBy:  aggField("service"),
			Func:     seq.AggFuncUniqueCount,
			Interval: 1000,
		}))
	expectedBuckets := []seq.AggregationBucket{
		{Name: "service1", MID: seq.TimeToMID(mustParseTime("2000-01-01T13:00:01.000Z")), Value: 3, NotExists: 0},
		{Name: "service2", MID: seq.TimeToMID(mustParseTime("2000-01-01T13:00:01.000Z")), Value: 2, NotExists: 0},
		{Name: "service3", MID: seq.TimeToMID(mustParseTime("2000-01-01T13:00:01.000Z")), Value: 1, NotExists: 0},
		{Name: "service4", MID: seq.TimeToMID(mustParseTime("2000-01-01T13:00:01.000Z")), Value: 2, NotExists: 0},
		{Name: "service4", MID: seq.MID(0), Value: math.NaN(), NotExists: 1},
	}
	s.AssertAggregation(searchParams, seq.AggregateArgs{Func: seq.AggFuncUniqueCount}, expectedBuckets)
}

func (s *FractionTestSuite) TestAggUniqueCount() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.002Z","service":"service1","level":1}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","service":"service1","level":2}`,
		`{"timestamp":"2000-01-01T13:00:00.007Z","service":"service1","level":3}`,
		`{"timestamp":"2000-01-01T13:00:00.009Z","service":"service2","level":1}`,
		`{"timestamp":"2000-01-01T13:00:00.010Z","service":"service2","level":2}`,
		`{"timestamp":"2000-01-01T13:00:00.011Z","service":"service3","level":1}`,
		`{"timestamp":"2000-01-01T13:00:00.012Z","service":"service4","level":1}`,
		`{"timestamp":"2000-01-01T13:00:00.013Z","service":"service4","level":1}`,
		`{"timestamp":"2000-01-01T13:00:00.017Z","service":"service4","level":2}`,
		`{"timestamp":"2000-01-01T13:00:00.017Z","service":"service4"}`,
	}

	s.insertDocuments(docs)
	searchParams := s.query(
		"service:service*",
		withAggQuery(processor.AggQuery{
			Field:   aggField("level"),
			GroupBy: aggField("service"),
			Func:    seq.AggFuncUniqueCount,
		}))
	expectedBuckets := []seq.AggregationBucket{
		{Name: "service1", Value: 3, NotExists: 0},
		{Name: "service2", Value: 2, NotExists: 0},
		{Name: "service3", Value: 1, NotExists: 0},
		{Name: "service4", Value: 2, NotExists: 1},
	}
	s.AssertAggregation(searchParams, seq.AggregateArgs{Func: seq.AggFuncUniqueCount}, expectedBuckets)
}

func (s *FractionTestSuite) TestAggMultiField() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"mf1","v":1,"request_took":10}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","service":"mf1","v":5,"request_took":30}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","service":"mf2","v":7}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","service":"mf2","request_took":2}`,
		`{"timestamp":"2000-01-01T13:00:00.004Z","service":"mf3"}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:mf*",
		withAggQuery(processor.AggQuery{
			GroupBy: aggField("service"),
			Fields: []processor.AggField{
				multiFieldArg("v", seq.AggFuncMax),
				multiFieldArg("request_took", seq.AggFuncAvg),
			},
		}))

	expectedBuckets := []seq.AggregationBucket{
		{Name: "mf1", Values: []seq.AggregationBucketValue{{Value: 5}, {Value: 20}}},
		{Name: "mf2", Values: []seq.AggregationBucketValue{{Value: 7, NotExists: 1}, {Value: 2, NotExists: 1}}},
		{Name: "mf3", Values: []seq.AggregationBucketValue{
			{Value: math.NaN(), NotExists: 1},
			{Value: math.NaN(), NotExists: 1},
		}},
	}
	s.AssertMultiFieldAggregation(searchParams, 0, expectedBuckets)

	qpr, err := s.fraction.Search(context.Background(), *searchParams)
	s.Require().NoError(err)
	s.Require().Len(qpr.Aggs[0].Values, 2, "expected one slot per unique field")
}

func (s *FractionTestSuite) TestAggMultiFieldSameField() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"same1","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","service":"same1","v":2}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","service":"same1","v":10}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","service":"same2","v":-4}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:same*",
		withAggQuery(processor.AggQuery{
			GroupBy: aggField("service"),
			Fields: []processor.AggField{
				multiFieldArg("v", seq.AggFuncMin),
				multiFieldArg("v", seq.AggFuncMax),
				multiFieldArg("v", seq.AggFuncAvg),
				multiFieldArg("v", seq.AggFuncQuantile, 0.5, 0, 1),
			},
		}))

	expectedBuckets := []seq.AggregationBucket{
		{Name: "same1", Values: []seq.AggregationBucketValue{
			{Value: 1},
			{Value: 10},
			{Value: 13.0 / 3.0},
			{Value: 2, Quantiles: []float64{2, 1, 10}},
		}},
		{Name: "same2", Values: []seq.AggregationBucketValue{
			{Value: -4},
			{Value: -4},
			{Value: -4},
			{Value: -4, Quantiles: []float64{-4, -4, -4}},
		}},
	}
	s.AssertMultiFieldAggregation(searchParams, 0, expectedBuckets)
}

func (s *FractionTestSuite) TestAggMultiFieldWithCount() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"cnt1","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","service":"cnt1","v":2}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","service":"cnt1"}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","service":"cnt2"}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:cnt*",
		withAggQuery(processor.AggQuery{
			GroupBy: aggField("service"),
			Fields: []processor.AggField{
				multiFieldArg("", seq.AggFuncCount),
				multiFieldArg("v", seq.AggFuncMax),
			},
		}))

	expectedBuckets := []seq.AggregationBucket{
		{Name: "cnt1", Values: []seq.AggregationBucketValue{{Value: 3}, {Value: 2, NotExists: 1}}},
		{Name: "cnt2", Values: []seq.AggregationBucketValue{{Value: 1}, {Value: math.NaN(), NotExists: 1}}},
	}
	s.AssertMultiFieldAggregation(searchParams, 0, expectedBuckets)
}

func (s *FractionTestSuite) TestAggMultiFieldUniqueCount() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"uc1","pod":"p1","v":3}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","service":"uc1","pod":"p2","v":9}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","service":"uc1","pod":"p1","v":5}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","service":"uc2","pod":"p3"}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:uc*",
		withAggQuery(processor.AggQuery{
			GroupBy: aggField("service"),
			Fields: []processor.AggField{
				multiFieldArg("v", seq.AggFuncMax),
				multiFieldArg("pod", seq.AggFuncUniqueCount),
			},
		}))

	expectedBuckets := []seq.AggregationBucket{
		{Name: "uc1", Values: []seq.AggregationBucketValue{{Value: 9}, {Value: 2}}},
		{Name: "uc2", Values: []seq.AggregationBucketValue{{Value: math.NaN(), NotExists: 1}, {Value: 1}}},
	}
	s.AssertMultiFieldAggregation(searchParams, 0, expectedBuckets)

	qpr, err := s.fraction.Search(context.Background(), *searchParams)
	s.Require().NoError(err)
	pool := qpr.Aggs[0].Values[1].ValuesPoolStrings()
	slices.Sort(pool)
	s.Require().Equal([]string{"p1", "p2", "p3"}, pool)
}

func (s *FractionTestSuite) TestAggMultiFieldNotExists() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","source":"multi","service":"ne1","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","source":"multi","service":"ne1"}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","source":"multi","v":9}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","source":"multi"}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"source:multi",
		withAggQuery(processor.AggQuery{
			GroupBy: aggField("service"),
			Fields: []processor.AggField{
				multiFieldArg("v", seq.AggFuncMax),
				multiFieldArg("", seq.AggFuncCount),
			},
		}))

	// The fields API counts every matching document missing group_by once,
	// no matter how many fields are requested.
	expectedBuckets := []seq.AggregationBucket{
		{Name: "ne1", Values: []seq.AggregationBucketValue{{Value: 1, NotExists: 1}, {Value: 2}}},
	}
	s.AssertMultiFieldAggregation(searchParams, 2, expectedBuckets)
}

func (s *FractionTestSuite) TestAggMultiFieldTimeSeries() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"ts1","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"ts1","v":3}`,
		`{"timestamp":"2000-01-01T13:00:00.500Z","service":"ts1"}`,
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"ts2","v":7}`,
		`{"timestamp":"2000-01-01T13:00:01.000Z","service":"ts1","v":9}`,
		`{"timestamp":"2000-01-01T13:00:01.500Z","v":2}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:ts* OR v:2",
		withAggQuery(processor.AggQuery{
			GroupBy:  aggField("service"),
			Interval: 1000,
			Fields: []processor.AggField{
				multiFieldArg("v", seq.AggFuncMax),
				multiFieldArg("", seq.AggFuncCount),
			},
		}))

	firstBin := seq.TimeToMID(mustParseTime("2000-01-01T13:00:00.000Z"))
	secondBin := seq.TimeToMID(mustParseTime("2000-01-01T13:00:01.000Z"))
	expectedBuckets := []seq.AggregationBucket{
		{Name: "ts1", MID: seq.MID(0), Values: []seq.AggregationBucketValue{
			{Value: math.NaN(), NotExists: 1},
			{Value: 0},
		}},
		{Name: "ts1", MID: firstBin, Values: []seq.AggregationBucketValue{{Value: 3}, {Value: 3}}},
		{Name: "ts1", MID: secondBin, Values: []seq.AggregationBucketValue{{Value: 9}, {Value: 1}}},
		{Name: "ts2", MID: firstBin, Values: []seq.AggregationBucketValue{{Value: 7}, {Value: 1}}},
	}
	s.AssertMultiFieldAggregation(searchParams, 1, expectedBuckets)
}

func (s *FractionTestSuite) TestAggMultiFieldLimit() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"lim1","v":1,"request_took":10}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","service":"lim2","v":2,"request_took":30}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","service":"lim3","v":3,"request_took":20}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","service":"lim4","v":4,"request_took":5}`,
		`{"timestamp":"2000-01-01T13:00:00.004Z","service":"lim5","v":5}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:lim*",
		withAggQuery(processor.AggQuery{
			GroupBy: aggField("service"),
			Limit:   3,
			Order:   seq.AggOrderDesc,
			OrderBy: 1,
			Fields: []processor.AggField{
				multiFieldArg("v", seq.AggFuncMax),
				multiFieldArg("request_took", seq.AggFuncAvg),
			},
		}))

	expectedBuckets := []seq.AggregationBucket{
		{Name: "lim2", Values: []seq.AggregationBucketValue{{Value: 2}, {Value: 30}}},
		{Name: "lim3", Values: []seq.AggregationBucketValue{{Value: 3}, {Value: 20}}},
		{Name: "lim1", Values: []seq.AggregationBucketValue{{Value: 1}, {Value: 10}}},
	}
	s.AssertMultiFieldAggregationOrder(searchParams, 0, expectedBuckets)
}

func (s *FractionTestSuite) TestAggMultiFieldLimitWithNaN() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"lim1","v":1,"request_took":10}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","service":"lim2","v":2,"request_took":30}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","service":"lim3","v":3,"request_took":20}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","service":"lim4","v":4,"request_took":5}`,
		`{"timestamp":"2000-01-01T13:00:00.004Z","service":"lim5","v":5}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:lim*",
		withAggQuery(processor.AggQuery{
			GroupBy: aggField("service"),
			Limit:   4,
			Order:   seq.AggOrderAsc,
			OrderBy: 1,
			Fields: []processor.AggField{
				multiFieldArg("v", seq.AggFuncMax),
				multiFieldArg("request_took", seq.AggFuncAvg),
			},
		}))

	// lim5 has NaN avg(rps) and loses to every real value even in asc order.
	expectedBuckets := []seq.AggregationBucket{
		{Name: "lim4", Values: []seq.AggregationBucketValue{{Value: 4}, {Value: 5}}},
		{Name: "lim1", Values: []seq.AggregationBucketValue{{Value: 1}, {Value: 10}}},
		{Name: "lim3", Values: []seq.AggregationBucketValue{{Value: 3}, {Value: 20}}},
		{Name: "lim2", Values: []seq.AggregationBucketValue{{Value: 2}, {Value: 30}}},
	}
	s.AssertMultiFieldAggregationOrder(searchParams, 0, expectedBuckets)
}

func (s *FractionTestSuite) TestAggMultiFieldLimitQuantile() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"q1","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","service":"q1","v":9}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","service":"q2","v":2}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","service":"q3","v":7}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:q*",
		withAggQuery(processor.AggQuery{
			GroupBy: aggField("service"),
			Limit:   2,
			Order:   seq.AggOrderDesc,
			Fields: []processor.AggField{
				multiFieldArg("v", seq.AggFuncQuantile, 0.5),
				multiFieldArg("", seq.AggFuncCount),
			},
		}))

	expectedBuckets := []seq.AggregationBucket{
		{Name: "q1", Values: []seq.AggregationBucketValue{{Value: 9, Quantiles: []float64{9}}, {Value: 2}}},
		{Name: "q3", Values: []seq.AggregationBucketValue{{Value: 7, Quantiles: []float64{7}}, {Value: 1}}},
	}
	s.AssertMultiFieldAggregationOrder(searchParams, 0, expectedBuckets)
}

func (s *FractionTestSuite) TestAggMultiFieldNoLimitUnsorted() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"lim1","v":1,"request_took":10}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","service":"lim2","v":2,"request_took":30}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","service":"lim3","v":3,"request_took":20}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","service":"lim4","v":4,"request_took":5}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:lim*",
		withAggQuery(processor.AggQuery{
			GroupBy: aggField("service"),
			Order:   seq.AggOrderDesc,
			OrderBy: 1,
			Fields: []processor.AggField{
				multiFieldArg("v", seq.AggFuncMax),
				multiFieldArg("request_took", seq.AggFuncAvg),
			},
		}))

	// Without a limit neither sorting nor top-k is applied:
	// the raw columnar order (MID desc, token asc) is returned.
	expectedBuckets := []seq.AggregationBucket{
		{Name: "lim1", Values: []seq.AggregationBucketValue{{Value: 1}, {Value: 10}}},
		{Name: "lim2", Values: []seq.AggregationBucketValue{{Value: 2}, {Value: 30}}},
		{Name: "lim3", Values: []seq.AggregationBucketValue{{Value: 3}, {Value: 20}}},
		{Name: "lim4", Values: []seq.AggregationBucketValue{{Value: 4}, {Value: 5}}},
	}
	s.AssertMultiFieldAggregationOrder(searchParams, 0, expectedBuckets)
}

func (s *FractionTestSuite) TestAggMultiFieldEmptyResult() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"er1","v":1}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:nonexistent*",
		withAggQuery(processor.AggQuery{
			GroupBy: aggField("service"),
			Fields: []processor.AggField{
				multiFieldArg("v", seq.AggFuncMax),
				multiFieldArg("v", seq.AggFuncMin),
				multiFieldArg("", seq.AggFuncCount),
			},
		}))

	s.AssertMultiFieldAggregation(searchParams, 0, nil)

	qpr, err := s.fraction.Search(context.Background(), *searchParams)
	s.Require().NoError(err)
	s.Require().Zero(qpr.Aggs[0].Count())
	s.Require().Len(qpr.Aggs[0].Values, 2, "zero-row aggregation must retain the deduplicated slot shape")
}

func (s *FractionTestSuite) TestAggMultiFieldMixedAggQueries() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"mx1","v":1,"request_took":10}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","service":"mx1","request_took":30}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","service":"mx2","v":4}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:mx*",
		withAggQuery(processor.AggQuery{
			Field:   aggField("request_took"),
			GroupBy: aggField("service"),
			Func:    seq.AggFuncAvg,
		}),
		withAggQuery(processor.AggQuery{
			GroupBy: aggField("service"),
			Fields: []processor.AggField{
				multiFieldArg("", seq.AggFuncCount),
				multiFieldArg("v", seq.AggFuncMax),
			},
		}))

	qpr, err := s.fraction.Search(context.Background(), *searchParams)
	s.Require().NoError(err)

	aggResults := qpr.Aggregate([]seq.AggregateArgs{
		{Func: seq.AggFuncAvg},
		multiFieldAggregateArgs(searchParams.AggQ[1]),
	})
	s.Require().Len(aggResults, 2)

	legacy := aggResults[0]
	s.Require().Len(legacy.Buckets, 2)
	for _, bucket := range legacy.Buckets {
		switch bucket.Name {
		case "mx1":
			s.Require().Equal(20.0, bucket.Value)
			s.Require().Equal(int64(0), bucket.NotExists)
		case "mx2":
			s.Require().True(math.IsNaN(bucket.Value))
			s.Require().Equal(int64(1), bucket.NotExists)
		default:
			s.Require().Failf("unexpected bucket", "bucket %s", bucket.Name)
		}
	}

	multi := aggResults[1]
	s.Require().Len(multi.Buckets, 2)
	for _, bucket := range multi.Buckets {
		switch bucket.Name {
		case "mx1":
			s.Require().Equal([]seq.AggregationBucketValue{{Value: 2}, {Value: 1, NotExists: 1}}, bucket.Values)
		case "mx2":
			s.Require().Len(bucket.Values, 2)
			s.Require().Equal(1.0, bucket.Values[0].Value)
			s.Require().Equal(4.0, bucket.Values[1].Value)
		default:
			s.Require().Failf("unexpected bucket", "bucket %s", bucket.Name)
		}
	}
}

func (s *FractionTestSuite) TestAggMultiFieldParseError() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","service":"pe1","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","service":"pe1","v":"oops"}`,
	}

	s.insertDocuments(docs)

	searchParams := s.query(
		"service:pe*",
		withAggQuery(processor.AggQuery{
			GroupBy: aggField("service"),
			Fields: []processor.AggField{
				multiFieldArg("v", seq.AggFuncMax),
				multiFieldArg("", seq.AggFuncCount),
			},
		}))

	_, err := s.fraction.Search(context.Background(), *searchParams)
	s.Require().ErrorContains(err, "parse errors reached")
}

func (s *FractionTestSuite) TestAggMultiFieldLegacyEquivalence() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000Z","source":"multi","service":"ne1","v":1}`,
		`{"timestamp":"2000-01-01T13:00:00.001Z","source":"multi","service":"ne1"}`,
		`{"timestamp":"2000-01-01T13:00:00.002Z","source":"multi","v":9}`,
		`{"timestamp":"2000-01-01T13:00:00.003Z","source":"multi"}`,
	}

	s.insertDocuments(docs)

	multiParams := s.query(
		"source:multi",
		withAggQuery(processor.AggQuery{
			GroupBy: aggField("service"),
			Fields:  []processor.AggField{multiFieldArg("v", seq.AggFuncMax)},
		}))
	legacyParams := s.query(
		"source:multi",
		withAggQuery(processor.AggQuery{
			Field:   aggField("v"),
			GroupBy: aggField("service"),
			Func:    seq.AggFuncMax,
		}))

	multiQPR, err := s.fraction.Search(context.Background(), *multiParams)
	s.Require().NoError(err)
	legacyQPR, err := s.fraction.Search(context.Background(), *legacyParams)
	s.Require().NoError(err)

	multiRes := multiQPR.Aggregate([]seq.AggregateArgs{multiFieldAggregateArgs(multiParams.AggQ[0])})
	legacyRes := legacyQPR.Aggregate([]seq.AggregateArgs{{Func: seq.AggFuncMax}})

	s.Require().Len(multiRes[0].Buckets, 1)
	s.Require().Len(legacyRes[0].Buckets, 1)
	s.Require().Equal(legacyRes[0].Buckets[0].Value, multiRes[0].Buckets[0].Values[0].Value)
	s.Require().Equal(legacyRes[0].Buckets[0].NotExists, multiRes[0].Buckets[0].Values[0].NotExists)

	// The legacy rule counts only group-less documents with the field present.
	s.Require().Equal(int64(1), legacyRes[0].NotExists)
	// The fields rule counts every matching document missing the group.
	s.Require().Equal(int64(2), multiRes[0].NotExists)
}

func (s *FractionTestSuite) TestSearchMultipleBulks() {
	docs := []string{
		/*0*/ `{"timestamp":"2000-01-01T13:00:01Z","service":"service_a","message":"request started","source":"prod01","level":"1"}`,
		/*1*/ `{"timestamp":"2000-01-01T13:00:02Z","service":"service_b","message":"processing data","source":"prod03","level":"1"}`,
		/*2*/ `{"timestamp":"2000-01-01T13:00:03Z","service":"service_c","message":"database query","source":"prod02","level":"2"}`,
		/*3*/ `{"timestamp":"2000-01-01T13:00:04Z","service":"service_a","message":"request completed","source":"prod01","level":"1"}`,
		/*4*/ `{"timestamp":"2000-01-01T13:00:05Z","service":"service_c","message":"cache hit","source":"prod03","level":"3"}`,
		/*5*/ `{"timestamp":"2000-01-01T13:00:06Z","service":"service_c","message":"processing request","source":"prod01","level":"2"}`,
		/*6*/ `{"timestamp":"2000-01-01T13:00:07Z","service":"service_a","message":"request failed","source":"prod02","level":"1"}`,
		/*7*/ `{"timestamp":"2000-01-01T13:00:08Z","service":"service_b","message":"processing failed","source":"prod03","level":"4"}`,
		/*8*/ `{"timestamp":"2000-01-01T13:00:09Z","service":"service_b","message":"processing retry","source":"prod03","level":"3"}`,
	}
	var bulk1 []string
	var bulk2 []string
	var bulk3 []string
	docs = append(docs, bulk1...)
	docs = append(docs, bulk2...)
	docs = append(docs, bulk3...)
	for i, doc := range docs {
		switch i % 3 {
		case 0:
			bulk1 = append(bulk1, doc)
		case 1:
			bulk2 = append(bulk2, doc)
		case 2:
			bulk3 = append(bulk3, doc)
		}
	}

	s.insertDocuments(bulk1, bulk2, bulk3)

	s.AssertSearch(s.query("service:service_b"), docs, []int{8, 7, 1})
	s.AssertSearch(s.query("source:prod01"), docs, []int{5, 3, 0})
	s.AssertSearch(s.query("level:4"), docs, []int{7})
	s.AssertSearch(s.query("message:request"), docs, []int{6, 5, 3, 0})
}

// This test checks search on a large frac
func (s *FractionTestSuite) TestSearchLargeFrac() {
	s.runLargeFracTestCases(false)
}

// This test checks search on a large frac with nested indexes
func (s *FractionTestSuite) TestSearchLargeFracNestedIndexes() {
	s.runLargeFracTestCases(true)
}

func (s *FractionTestSuite) runLargeFracTestCases(nestedIndexes bool) {
	testDocs, bulks, fromTime, toTime := generatesMessages(25000, 1000, nestedIndexes)
	midTime := fromTime.Add(time.Duration(len(testDocs)/2) * time.Millisecond)

	s.insertDocuments(bulks...)

	fuzzyNestedCounts := nestedIndexes && !s.fraction.Info().HasNested

	docJsons := make([]string, len(testDocs))
	for i, td := range testDocs {
		docJsons[i] = td.json
	}

	type docFilter func(doc *testDoc) bool

	searchTestCases := []struct {
		name      string
		query     string
		filter    docFilter
		fromTime  time.Time
		toTime    time.Time
		limit     int
		withTotal bool
	}{
		{
			name:     "message:request",
			query:    "message:request",
			filter:   func(doc *testDoc) bool { return strings.Contains(doc.message, "request") },
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:     "message:request (time range)",
			query:    "message:request",
			filter:   func(doc *testDoc) bool { return strings.Contains(doc.message, "request") },
			fromTime: fromTime,
			toTime:   midTime,
		},
		{
			name:      "message:request (time range + total)",
			query:     "message:request",
			filter:    func(doc *testDoc) bool { return strings.Contains(doc.message, "request") },
			fromTime:  fromTime,
			toTime:    midTime,
			withTotal: true,
		},
		{
			name:     "message:request (time range + limit)",
			query:    "message:request",
			filter:   func(doc *testDoc) bool { return strings.Contains(doc.message, "request") },
			fromTime: fromTime,
			toTime:   midTime,
			limit:    100,
		},
		{
			name:      "message:request (time range + limit + total)",
			query:     "message:request",
			filter:    func(doc *testDoc) bool { return strings.Contains(doc.message, "request") },
			fromTime:  fromTime,
			toTime:    midTime,
			limit:     100,
			withTotal: true,
		},
		{
			name:     "service:bus",
			query:    "service:bus",
			filter:   func(doc *testDoc) bool { return doc.service == "bus" },
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:     "NOT service:bus",
			query:    "NOT service:bus",
			filter:   func(doc *testDoc) bool { return doc.service != bus },
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:     "NOT service:bus (time range)",
			query:    "NOT service:bus",
			filter:   func(doc *testDoc) bool { return doc.service != bus },
			fromTime: fromTime,
			toTime:   midTime,
		},
		{
			name:     "service:proxy (time range)",
			query:    "service:proxy",
			filter:   func(doc *testDoc) bool { return doc.service == proxy },
			fromTime: fromTime,
			toTime:   midTime,
		},
		{
			name:     "service:scheduler (time range + limit)",
			query:    "service:scheduler",
			filter:   func(doc *testDoc) bool { return doc.service == scheduler },
			fromTime: fromTime,
			toTime:   midTime,
			limit:    100,
		},
		{
			name:     "level:5",
			query:    "level:5",
			filter:   func(doc *testDoc) bool { return doc.level == 5 },
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:     "level:228",
			query:    "level:228",
			filter:   func(doc *testDoc) bool { return false }, // no such data, just validate than frac returns empty IDs
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:     "level:5 (time range)",
			query:    "level:5",
			filter:   func(doc *testDoc) bool { return doc.level == 5 },
			fromTime: fromTime,
			toTime:   midTime,
		},
		{
			name:     "trace_id:trace-777",
			query:    "trace_id:trace-777",
			filter:   func(doc *testDoc) bool { return doc.traceId == "trace-777" },
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:     "trace_id:trace-100 (time range)",
			query:    "trace_id:trace-100",
			filter:   func(doc *testDoc) bool { return doc.traceId == "trace-100" },
			fromTime: fromTime,
			toTime:   midTime,
		},
		{
			name:     "NOT trace_id:trace-4999",
			query:    "NOT trace_id:trace-4999",
			filter:   func(doc *testDoc) bool { return doc.traceId != "trace-4999" },
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:     "trace_id:trace-4999",
			query:    "trace_id:trace-4999",
			filter:   func(doc *testDoc) bool { return doc.traceId == "trace-4999" },
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:      "trace_id:trace-4999 (limit + total)",
			query:     "trace_id:trace-4999",
			filter:    func(doc *testDoc) bool { return doc.traceId == "trace-4999" },
			fromTime:  fromTime,
			toTime:    toTime,
			limit:     1,
			withTotal: true,
		},
		{
			name:     "trace_id:trace-2025 (time range)",
			query:    "trace_id:trace-2025",
			filter:   func(doc *testDoc) bool { return doc.traceId == "trace-2025" },
			fromTime: fromTime,
			toTime:   midTime,
		},
		// AND operator queries (intersection)
		{
			name:  "message:request AND message:failed",
			query: "message:request AND message:failed",
			filter: func(doc *testDoc) bool {
				return strings.Contains(doc.message, "request") && strings.Contains(doc.message, "failed")
			},
			fromTime: fromTime,
			toTime:   toTime,
		},
		// block skipping scenarios
		{
			name:  "service:gateway AND trace_id:trace-2026",
			query: "service:gateway AND trace_id:trace-2026",
			filter: func(doc *testDoc) bool {
				return doc.service == gateway && doc.traceId == "trace-2026"
			},
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:  "service:gateway AND (trace_id:trace-0 OR trace_id:trace-2500 OR trace_id:trace-4999)",
			query: "service:gateway AND (trace_id:trace-0 OR trace_id:trace-2500 OR trace_id:trace-4999)",
			filter: func(doc *testDoc) bool {
				return doc.service == gateway && (doc.traceId == "trace-0" || doc.traceId == "trace-2500" || doc.traceId == "trace-4999")
			},
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:  "service:gateway AND pod:pod-5",
			query: "service:gateway AND pod:pod-5",
			filter: func(doc *testDoc) bool {
				return doc.service == gateway && doc.pod == "pod-5"
			},
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:  "service:gateway AND pod:pod-5 AND message:failed",
			query: "service:gateway AND pod:pod-5 AND message:failed",
			filter: func(doc *testDoc) bool {
				return doc.service == gateway && doc.pod == "pod-5" && strings.Contains(doc.message, "failed")
			},
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:  "service:gateway AND level:5",
			query: "service:gateway AND level:5",
			filter: func(doc *testDoc) bool {
				return doc.service == gateway && doc.level == 5
			},
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:  "service:gateway AND level:5 AND message:processing (time range)",
			query: "service:gateway AND level:5 AND message:processing",
			filter: func(doc *testDoc) bool {
				return doc.service == gateway && doc.level == 5 && strings.Contains(doc.message, "processing")
			},
			fromTime: fromTime,
			toTime:   midTime,
		},
		{
			name:  "service:gateway AND level:5 AND message:processing (time range + limit + total)",
			query: "service:gateway AND level:5 AND message:processing",
			filter: func(doc *testDoc) bool {
				return doc.service == gateway && doc.level == 5 && strings.Contains(doc.message, "processing")
			},
			fromTime:  fromTime,
			toTime:    midTime,
			limit:     100,
			withTotal: true,
		},
		{
			name:  "service:gateway AND message:processing AND message:retry AND level:5",
			query: "service:gateway AND message:processing AND message:retry AND level:5",
			filter: func(doc *testDoc) bool {
				return doc.service == gateway && strings.Contains(doc.message, "processing") &&
					strings.Contains(doc.message, "retry") && doc.level == 5
			},
			fromTime: fromTime,
			toTime:   toTime,
		},
		// OR operator queries
		{
			name:  "(service OR) AND (trace_id OR)",
			query: "(service:bus OR service:kafka) AND (trace_id:trace-1000 OR trace_id:trace-1500 OR trace_id:trace-2000)",
			filter: func(doc *testDoc) bool {
				return (doc.service == bus || doc.service == kafka) && (doc.traceId == "trace-1000" ||
					doc.traceId == "trace-1500" ||
					doc.traceId == "trace-2000")
			},
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:  "trace_id OR",
			query: "trace_id:trace-1000 OR trace_id:trace-1500 OR trace_id:trace-2000 OR trace_id:trace-2500 OR trace_id:trace-3000",
			filter: func(doc *testDoc) bool {
				return doc.traceId == "trace-1000" ||
					doc.traceId == "trace-1500" ||
					doc.traceId == "trace-2000" ||
					doc.traceId == "trace-2500" ||
					doc.traceId == "trace-3000"
			},
			fromTime: fromTime,
			toTime:   toTime,
		},

		// mixed AND/OR/NOT
		{
			name:  "message:request AND (level:1 OR level:3 OR level:5) AND trace_id:trace-2*",
			query: "message:request AND (level:1 OR level:3 OR level:5) AND trace_id:trace-2*",
			filter: func(doc *testDoc) bool {
				return strings.Contains(doc.message, "request") && (doc.level == 1 || doc.level == 3 || doc.level == 5) &&
					strings.Contains(doc.traceId, "trace-2")
			},
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name: "complex AND+OR",
			query: "(service:gateway OR service:proxy OR service:scheduler) AND " +
				"(message:request OR message:failed) AND level:[1 to 3]",
			filter: func(doc *testDoc) bool {
				return (doc.service == gateway || doc.service == proxy || doc.service == "scheduler") &&
					(strings.Contains(doc.message, "request") || strings.Contains(doc.message, "failed")) &&
					(doc.level >= 1 && doc.level <= 3)
			},
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name: "complex AND+OR 2",
			query: "(service:gateway OR service:proxy OR service:scheduler) AND " +
				"(message:request OR message:failed) AND (level:1 OR level:2 OR level:3)",
			filter: func(doc *testDoc) bool {
				return (doc.service == gateway || doc.service == proxy || doc.service == "scheduler") &&
					(strings.Contains(doc.message, "request") || strings.Contains(doc.message, "failed")) &&
					(doc.level >= 1 && doc.level <= 3)
			},
			fromTime: fromTime,
			toTime:   toTime,
		},
		// AND NOT
		{
			name:  "service:gateway AND NOT message:request",
			query: "service:gateway AND NOT message:request",
			filter: func(doc *testDoc) bool {
				return doc.service == gateway && !strings.Contains(doc.message, "request")
			},
			fromTime: fromTime,
			toTime:   midTime,
		},
		{
			name:  "service:gateway AND NOT message:request AND NOT level:3",
			query: "service:gateway AND NOT message:request AND NOT level:3",
			filter: func(doc *testDoc) bool {
				return doc.service == gateway && !strings.Contains(doc.message, "request") && doc.level != 3
			},
			fromTime: fromTime,
			toTime:   midTime,
		},
		{
			name:  "service:gateway AND NOT (message:request OR message:timed OR level:[0 to 3])",
			query: "service:gateway AND NOT (message:request OR message:timed OR level:[0 to 3])",
			filter: func(doc *testDoc) bool {
				return doc.service == gateway &&
					!(strings.Contains(doc.message, "request") ||
						strings.Contains(doc.message, "timed") ||
						(doc.level >= 0 && doc.level <= 3))
			},
			fromTime: fromTime,
			toTime:   midTime,
		},
		{
			name:  "service:proxy AND NOT level:5 AND NOT pod:pod-2* AND NOT client_ip:ip_range(192.168.19.0,192.168.19.255)",
			query: "service:proxy AND NOT level:5 AND NOT pod:pod-2* AND NOT client_ip:ip_range(192.168.19.0,192.168.19.255)",
			filter: func(doc *testDoc) bool {
				return doc.service == proxy &&
					doc.level != 5 &&
					!strings.Contains(doc.pod, "pod-2") &&
					!strings.Contains(doc.clientIp, "192.168.19")
			},
			fromTime: fromTime,
			toTime:   midTime,
		},

		// wildcards
		{
			name:     "trace_id:trace-4*",
			query:    "trace_id:trace-4*",
			filter:   func(doc *testDoc) bool { return strings.Contains(doc.traceId, "trace-4") },
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:  "id:*1* OR id:*2*",
			query: "id:*1* OR id:*2*",
			filter: func(doc *testDoc) bool {
				return strings.Contains(doc.id, "1") || strings.Contains(doc.id, "2")
			},
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:  "id:*1* AND id:*2*",
			query: "id:*1* AND id:*2*",
			filter: func(doc *testDoc) bool {
				return strings.Contains(doc.id, "1") && strings.Contains(doc.id, "2")
			},
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:  "id:*1 OR id:*2 OR id:*3",
			query: "id:*1 OR id:*2 OR id:*3",
			filter: func(doc *testDoc) bool {
				return strings.HasSuffix(doc.id, "1") || strings.HasSuffix(doc.id, "2") || strings.HasSuffix(doc.id, "3")
			},
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:  "message:*re*",
			query: "message:*re*",
			filter: func(doc *testDoc) bool {
				return strings.Contains(doc.message, "re")
			},
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:  "message:req*t OR message:f*ed",
			query: "message:req*t OR message:f*ed",
			filter: func(doc *testDoc) bool {
				return strings.Contains(doc.message, "request") || strings.Contains(doc.message, "failed")
			},
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:  "message:*uest OR id:*1",
			query: "message:*uest OR id:*1",
			filter: func(doc *testDoc) bool {
				// the only message token which suffices is 'request'
				return strings.Contains(doc.message, "request") || strings.HasSuffix(doc.id, "1")
			},
			fromTime: fromTime,
			toTime:   toTime,
		},
		{
			name:  "service:*a*",
			query: "service:*a*",
			filter: func(doc *testDoc) bool {
				return strings.Contains(doc.service, "a")
			},
			fromTime: fromTime,
			toTime:   toTime,
		},
	}

	for _, tc := range searchTestCases {
		s.Run(tc.name, func() {
			var expectedIndexes []int
			var expectedTotal uint64
			for i := len(testDocs) - 1; i >= 0; i-- {
				doc := testDocs[i]

				if doc.timestamp.Before(tc.fromTime) {
					continue
				}
				if doc.timestamp.After(tc.toTime) {
					continue
				}

				if tc.filter(doc) {
					if tc.limit == 0 || len(expectedIndexes) < tc.limit {
						expectedIndexes = append(expectedIndexes, i)
					}
					if tc.limit > 0 && len(expectedIndexes) == tc.limit && !tc.withTotal {
						break
					}
					expectedTotal++
				}
			}

			var options []searchOption
			options = append(options, withFrom(tc.fromTime.Format(time.RFC3339Nano)), withTo(tc.toTime.Format(time.RFC3339Nano)))
			if tc.limit > 0 {
				options = append(options, withLimit(tc.limit))
			}
			if tc.withTotal {
				options = append(options, withTotal())
			}

			if tc.withTotal && !fuzzyNestedCounts {
				s.AssertSearchWithTotal(s.query(tc.query, options...), docJsons, expectedIndexes, expectedTotal)
			} else {
				s.AssertSearch(s.query(tc.query, options...), docJsons, expectedIndexes)
			}
		})
	}

	s.Run("service:kafka | group by pod unique_count(client_ip)", func() {
		// TODO(cheb0) aggregation returns fuzzy results with nested indexes enabled
		if nestedIndexes {
			return
		}
		// Check both sort orders simply for aggTree to be iterated in a different order
		orders := []seq.DocsOrder{seq.DocsOrderDesc, seq.DocsOrderAsc}

		for _, ord := range orders {
			ips := make(map[string]map[string]struct{})
			for _, doc := range testDocs {
				if doc.service != kafka {
					continue
				}
				if ips[doc.pod] == nil {
					ips[doc.pod] = make(map[string]struct{})
				}

				ips[doc.pod][doc.clientIp] = struct{}{}
			}

			var expectedBuckets []seq.AggregationBucket
			for pod, podIps := range ips {
				expectedBuckets = append(expectedBuckets, seq.AggregationBucket{
					Name:      pod,
					Value:     float64(len(podIps)),
					NotExists: 0,
				})
			}

			searchParams := s.query(
				"service:kafka",
				withTo(toTime.Format(time.RFC3339Nano)),
				withAggQuery(processor.AggQuery{
					Field:   aggField("client_ip"),
					GroupBy: aggField("pod"),
					Func:    seq.AggFuncUniqueCount,
				}))
			searchParams.Order = ord

			s.AssertAggregation(searchParams, seq.AggregateArgs{Func: seq.AggFuncUniqueCount}, expectedBuckets)
		}
	})

	s.Run("service:kafka | group by pod unique_count(client_ip) | limit 10", func() {
		if nestedIndexes {
			return
		}

		ipsByPod := make(map[string]map[string]struct{})
		for _, doc := range testDocs {
			if doc.service != kafka {
				continue
			}
			if ipsByPod[doc.pod] == nil {
				ipsByPod[doc.pod] = make(map[string]struct{})
			}
			ipsByPod[doc.pod][doc.clientIp] = struct{}{}
		}

		pods := make([]string, 0, len(ipsByPod))
		for pod := range ipsByPod {
			pods = append(pods, pod)
		}
		slices.SortFunc(pods, func(left, right string) int {
			return cmp.Or(
				cmp.Compare(len(ipsByPod[right]), len(ipsByPod[left])),
				cmp.Compare(left, right),
			)
		})

		topCount := min(10, len(pods))
		expectedBuckets := make([]seq.AggregationBucket, 0, topCount)
		for _, pod := range pods[:topCount] {
			expectedBuckets = append(expectedBuckets, seq.AggregationBucket{
				Name:  pod,
				Value: float64(len(ipsByPod[pod])),
			})
		}

		searchParams := s.query(
			"service:kafka",
			withTo(toTime.Format(time.RFC3339Nano)),
			withAggQuery(processor.AggQuery{
				Field:   aggField("client_ip"),
				GroupBy: aggField("pod"),
				Func:    seq.AggFuncUniqueCount,
			}))

		aggregateArgs := seq.AggregateArgs{
			Func: seq.AggFuncUniqueCount,
			Limit: seq.AggLimit{
				Limit: 10,
				Order: seq.AggOrderDesc,
			},
		}

		s.AssertAggregation(searchParams, aggregateArgs, expectedBuckets)
	})

	s.Run("service:scheduler | group by pod avg(level)", func() {
		// TODO(cheb0) aggregation returns fuzzy results with nested indexes enabled
		if nestedIndexes {
			return
		}

		// Check both sort orders simply for aggTree to be iterated in a different order
		orders := []seq.DocsOrder{seq.DocsOrderDesc, seq.DocsOrderAsc}

		for _, ord := range orders {
			levelsByPod := make(map[string][]int)
			for _, doc := range testDocs {
				if doc.service != "scheduler" {
					continue
				}

				levelsByPod[doc.pod] = append(levelsByPod[doc.pod], doc.level)
			}

			var expectedBuckets []seq.AggregationBucket
			for pod, levels := range levelsByPod {
				sum := 0
				for _, level := range levels {
					sum += level
				}
				avg := float64(sum) / float64(len(levels))
				expectedBuckets = append(expectedBuckets, seq.AggregationBucket{
					Name:      pod,
					Value:     avg,
					NotExists: 0,
				})
			}

			searchParams := s.query(
				"service:scheduler",
				withTo(toTime.Format(time.RFC3339Nano)),
				withAggQuery(processor.AggQuery{
					Field:   aggField("level"),
					GroupBy: aggField("pod"),
					Func:    seq.AggFuncAvg,
				}))
			searchParams.Order = ord

			s.AssertAggregation(searchParams, seq.AggregateArgs{Func: seq.AggFuncAvg}, expectedBuckets)
		}
	})

	// Test large QPR with 25000 groups (all ids are unique)
	s.Run("_exists_:service | group by id count()", func() {
		// TODO(cheb0) aggregation returns fuzzy results with nested indexes enabled
		if nestedIndexes {
			return
		}

		countById := make(map[string]int)
		for _, doc := range testDocs {
			countById[doc.id]++
		}

		var expectedBuckets []seq.AggregationBucket
		for id, cnt := range countById {
			expectedBuckets = append(expectedBuckets, seq.AggregationBucket{
				Name:      id,
				Value:     float64(cnt),
				NotExists: 0,
			})
		}

		searchParams := s.query(
			"_exists_:service",
			withTo(toTime.Format(time.RFC3339Nano)),
			withAggQuery(processor.AggQuery{
				GroupBy: aggField("id"),
				Func:    seq.AggFuncCount,
			}))

		s.AssertAggregation(searchParams, seq.AggregateArgs{Func: seq.AggFuncCount}, expectedBuckets)
	})

	s.Run("NOT message:retry | group by service avg(level)", func() {
		// TODO(cheb0) aggregation returns fuzzy results with nested indexes enabled
		if nestedIndexes {
			return
		}

		levelsByService := make(map[string][]int)
		for _, doc := range testDocs {
			// our query for agg will be `NOT message:retry`
			if strings.Contains(doc.message, "retry") {
				continue
			}

			levelsByService[doc.service] = append(levelsByService[doc.service], doc.level)
		}

		var expectedBuckets []seq.AggregationBucket
		for service, levels := range levelsByService {
			sum := 0
			for _, level := range levels {
				sum += level
			}
			avg := float64(sum) / float64(len(levels))
			expectedBuckets = append(expectedBuckets, seq.AggregationBucket{
				Name:      service,
				Value:     avg,
				NotExists: 0,
			})
		}

		searchParams := s.query(
			"NOT message:retry",
			withTo(toTime.Format(time.RFC3339Nano)),
			withAggQuery(processor.AggQuery{
				Field:   aggField("level"),
				GroupBy: aggField("service"),
				Func:    seq.AggFuncAvg,
			}))

		s.AssertAggregation(searchParams, seq.AggregateArgs{Func: seq.AggFuncAvg}, expectedBuckets)
	})

	s.Run("(service:kafka OR service:gateway) | group by pod avg(request_took)", func() {
		// TODO(cheb0) aggregation returns fuzzy results with nested indexes enabled
		if nestedIndexes {
			return
		}

		requestTimesByPod := make(map[string][]int)
		totalCountByPod := make(map[string]int)
		for _, doc := range testDocs {
			if doc.service != "kafka" && doc.service != "gateway" {
				continue
			}
			totalCountByPod[doc.pod]++
			if doc.requestTook == 0 {
				continue
			}

			requestTimesByPod[doc.pod] = append(requestTimesByPod[doc.pod], doc.requestTook)
		}

		var expectedBuckets []seq.AggregationBucket
		for pod, requestTimes := range requestTimesByPod {
			sum := 0
			for _, r := range requestTimes {
				sum += r
			}
			avg := float64(sum) / float64(len(requestTimes))
			expectedBuckets = append(expectedBuckets, seq.AggregationBucket{
				Name:      pod,
				Value:     avg,
				NotExists: int64(totalCountByPod[pod] - len(requestTimes)),
			})
		}

		searchParams := s.query(
			"service:kafka OR service:gateway",
			withTo(toTime.Format(time.RFC3339Nano)),
			withAggQuery(processor.AggQuery{
				Field:   aggField("request_took"),
				GroupBy: aggField("pod"),
				Func:    seq.AggFuncAvg,
			}))

		s.AssertAggregation(searchParams, seq.AggregateArgs{Func: seq.AggFuncAvg}, expectedBuckets)
	})

	s.Run("service:database AND level:3 | hist 1s", func() {
		if fuzzyNestedCounts {
			return
		}

		// Check both sort orders simply for lid tree to be iterated in a different order
		orders := []seq.DocsOrder{seq.DocsOrderDesc, seq.DocsOrderAsc}

		for _, ord := range orders {
			histBuckets := make(map[string]uint64)
			for _, doc := range testDocs {
				if doc.timestamp.Before(fromTime) {
					continue
				}
				if doc.timestamp.After(midTime) {
					continue
				}
				if doc.service == "database" && doc.level == 3 {
					bucketTime := doc.timestamp.Truncate(time.Second)
					bucketKey := bucketTime.Format(time.RFC3339Nano)
					histBuckets[bucketKey]++
				}
			}

			searchParams := s.query(
				"service:database AND level:3",
				withFrom(fromTime.Format(time.RFC3339Nano)),
				withTo(midTime.Format(time.RFC3339Nano)),
				withHist(1000))
			searchParams.Order = ord

			s.AssertHist(searchParams, histBuckets)
		}
	})

	s.Run("scroll with offset id", func() {
		query := "message:request AND level:4"
		scrollFrom := fromTime
		scrollTo := midTime
		pageSize := 98

		var expectedIndexesAsc []int
		for i := range testDocs {
			doc := testDocs[i]
			if !doc.timestamp.Before(scrollFrom) &&
				!doc.timestamp.After(scrollTo) &&
				strings.Contains(doc.message, "request") &&
				doc.level == 4 {
				expectedIndexesAsc = append(expectedIndexesAsc, i)
			}
		}

		var expectedIndexes []int
		for _, order := range []seq.DocsOrder{seq.DocsOrderDesc, seq.DocsOrderAsc} {
			if order == seq.DocsOrderAsc {
				expectedIndexes = expectedIndexesAsc
			} else {
				expectedIndexes = append([]int{}, expectedIndexesAsc...)
				slices.Reverse(expectedIndexes)
			}

			searchParams := s.query(query,
				withFrom(scrollFrom.Format(time.RFC3339Nano)),
				withTo(scrollTo.Format(time.RFC3339Nano)),
				withLimit(pageSize))
			searchParams.Order = order

			expectedOffset := 0
			totalIDsScrolled := 0

			for {
				qpr, err := s.fraction.Search(context.Background(), *searchParams)

				s.Require().NoError(err, "search failed")

				if len(qpr.IDs) == 0 {
					break
				}

				qprIDs := qpr.IDs.IDs()
				totalIDsScrolled += len(qprIDs)

				docs, err := s.fraction.Fetch(context.Background(), qprIDs, false)
				s.Require().NoError(err, "fetch failed for order=%v", order)

				for j, doc := range docs {
					idx := expectedOffset + j
					s.Require().Equalf(docJsons[expectedIndexes[idx]], string(doc),
						"doc at scroll position %d (order=%v) doesn't match", idx, order)
				}
				expectedOffset += len(docs)

				searchParams.OffsetId = qprIDs[len(qprIDs)-1]
			}

			s.Require().Equal(totalIDsScrolled, len(expectedIndexesAsc), "total number of docs scrolled mismatch")
		}
	})
}

func (s *FractionTestSuite) TestIntersectingNanoseconds() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000000000Z","message":"bad","level":"1"}`,
		`{"timestamp":"2000-01-01T13:00:00.000000001Z","message":"good","level":"2"}`,
		`{"timestamp":"2000-01-01T13:00:00.000000002Z","message":"ok","level":"1"}`,
		`{"timestamp":"2000-01-01T13:00:00.000000003Z","message":"err","level":"2"}`,
		`{"timestamp":"2000-01-01T13:00:00.000000004Z","message":"success","level":"3"}`,
		`{"timestamp":"2000-01-01T13:00:00.001000000Z","message":"err","level":"2"}`,
		`{"timestamp":"2000-01-01T13:00:00.001000001Z","message":"bad","level":"1"}`,
		`{"timestamp":"2000-01-01T13:00:00.001000002Z","message":"good","level":"2"}`,
		`{"timestamp":"2000-01-01T13:00:00.002000000Z","message":"bad","level":"1"}`,
		`{"timestamp":"2000-01-01T13:00:00.002000000Z","message":"err","level":"1"}`,
	}

	s.insertDocuments(docs)

	s.Require().Equal(uint64(946731600000000000), uint64(s.fraction.Info().From))
	s.Require().Equal(uint64(946731600002000000), uint64(s.fraction.Info().To))

	s.Require().True(s.fraction.IsIntersecting(
		seq.TimeToMID(mustParseTime("2000-01-01T12:59:59.000000000Z")),
		seq.TimeToMID(mustParseTime("2000-01-01T13:00:00.000000000Z"))),
		"must intersect at info.From")
	// 1 ns before the fraction range. Should not overlap, since MID distribution is not built for fractions with short lifetime,
	// and it only covers the last 24h from now
	s.Require().False(s.fraction.IsIntersecting(
		seq.TimeToMID(mustParseTime("2000-01-01T12:59:59.000000000Z")),
		seq.TimeToMID(mustParseTime("2000-01-01T12:59:59.999999999Z"))),
		"must not overlap (outside of range)")
	// overlaps at the only point at info.To
	s.Require().True(s.fraction.IsIntersecting(
		seq.TimeToMID(mustParseTime("2000-01-01T13:00:00.002000000Z")),
		seq.TimeToMID(mustParseTime("2000-01-01T13:00:00.999999999Z"))),
		"must intersect at info.To")
	s.Require().False(s.fraction.IsIntersecting(
		seq.TimeToMID(mustParseTime("2000-01-01T13:00:00.002000001Z")),
		seq.TimeToMID(mustParseTime("2000-01-01T13:00:00.999999999Z"))),
		"must not intersect (1 ns outside of range)")
	s.Require().True(s.fraction.IsIntersecting(
		seq.TimeToMID(mustParseTime("2000-01-01T12:59:59.999999999Z")),
		seq.TimeToMID(mustParseTime("2000-01-01T13:00:00.000000001Z"))),
		"must intersect due to overlapping")
	s.Require().True(s.fraction.IsIntersecting(
		seq.TimeToMID(mustParseTime("2000-01-01T13:00:00.001000000Z")),
		seq.TimeToMID(mustParseTime("2000-01-01T13:00:00.999999999Z"))),
		"must intersect due to overlapping")

	// double check for seq.MID built from raw nanoseconds
	s.Require().True(s.fraction.IsIntersecting(seq.MID(946731500000000000), seq.MID(946731600000000000)))
	s.Require().True(s.fraction.IsIntersecting(seq.MID(946731600002000000), seq.MID(946731699999999999)))
}

func (s *FractionTestSuite) TestContainsWithMIDDistribution() {
	now := time.Now().Truncate(time.Minute)
	docs := []string{
		fmt.Sprintf(`{"timestamp":%q,"message":"apple juice"}`, now.Add(-60*time.Minute).Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"timestamp":%q,"message":"orange juice"}`, now.Add(-61*time.Minute).Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"timestamp":%q,"message":"cider"}`, now.Add(-65*time.Minute).Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"timestamp":%q,"message":"wine"}`, now.Add(-123*time.Minute).Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"timestamp":%q,"message":"cola"}`, now.Add(-365*time.Minute).Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"timestamp":%q,"message":"cola"}`, now.Add(-30*time.Hour).Format(time.RFC3339Nano)),
	}

	s.insertDocuments(docs)

	s.Require().True(s.fraction.Contains(seq.TimeToMID(now.Add(-60 * time.Minute))))
	s.Require().True(s.fraction.Contains(seq.TimeToMID(now.Add(-61 * time.Minute))))
	s.Require().True(s.fraction.Contains(seq.TimeToMID(now.Add(-123 * time.Minute))))
	// also true, MID distribution bucket is 1 minute
	s.Require().True(s.fraction.Contains(seq.TimeToMID(now.Add(-60 * time.Minute).Add(-30 * time.Second))))
	// contains=true: outside MID distribution but within from-to range
	s.Require().True(s.fraction.Contains(seq.TimeToMID(now.Add(-27 * time.Hour))))
	s.Require().True(s.fraction.Contains(seq.TimeToMID(now.Add(-30 * time.Hour))))
	// contains=false: outside MID distribution AND outside from-to range
	s.Require().False(s.fraction.Contains(seq.TimeToMID(now.Add(-30 * time.Hour).Add(-1 * time.Minute))))
}

func (s *FractionTestSuite) TestContainsNanoseconds() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:00.000000000Z","message":"bad","level":"1"}`,
		`{"timestamp":"2000-01-01T13:00:00.000000001Z","message":"good","level":"2"}`,
		`{"timestamp":"2000-01-01T13:00:00.000000004Z","message":"success","level":"3"}`,
		`{"timestamp":"2000-01-01T13:10:00.000000000Z","message":"err","level":"2"}`,
		`{"timestamp":"2000-01-01T13:20:00.000000001Z","message":"bad","level":"1"}`,
		`{"timestamp":"2000-01-01T13:30:00.000000002Z","message":"good","level":"2"}`,
		`{"timestamp":"2000-01-01T13:40:00.000000001Z","message":"bad","level":"1"}`,
		`{"timestamp":"2000-01-01T13:50:00.000000002Z","message":"err","level":"1"}`,
	}

	s.insertDocuments(docs)

	s.Require().True(s.fraction.Contains(seq.TimeToMID(mustParseTime("2000-01-01T13:00:00.000000000Z"))), "frac must contain first doc")
	s.Require().True(s.fraction.Contains(seq.TimeToMID(mustParseTime("2000-01-01T13:00:00.000000001Z"))), "frac must contain second doc")
	s.Require().True(s.fraction.Contains(seq.TimeToMID(mustParseTime("2000-01-01T13:10:00.000000000Z"))), "frac must contain third doc")
	s.Require().True(s.fraction.Contains(seq.TimeToMID(mustParseTime("2000-01-01T13:50:00.000000002Z"))), "frac must contain last doc")

	s.Require().True(s.fraction.Contains(seq.TimeToMID(mustParseTime("2000-01-01T13:30:00.000000002Z"))), "frac must contain sixth doc")
	// round doc nano to milli, still Contains returns true
	s.Require().True(s.fraction.Contains(seq.TimeToMID(mustParseTime("2000-01-01T13:30:00.000000000Z"))), "frac must contain sixth doc (rounded to milli)")

	// still Contains returns true even though the timestamp is 5 minute far from nearest doc
	// MID distribution only covers the last 24h, so Contains return true here
	s.Require().True(s.fraction.Contains(seq.TimeToMID(mustParseTime("2000-01-01T13:15:00.000000000Z"))))
	s.Require().True(s.fraction.Contains(seq.TimeToMID(mustParseTime("2000-01-01T13:25:00.000000000Z"))))
}

func (s *FractionTestSuite) TestMIDDistribution() {
	now := time.Now().Truncate(time.Minute)
	docs := []string{
		fmt.Sprintf(`{"timestamp":%q,"message":"apple juice"}`, now.Add(-60*time.Minute).Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"timestamp":%q,"message":"orange juice"}`, now.Add(-61*time.Minute).Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"timestamp":%q,"message":"cider"}`, now.Add(-65*time.Minute).Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"timestamp":%q,"message":"red wine"}`, now.Add(-120*time.Minute).Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"timestamp":%q,"message":"coca cola"}`, now.Add(-360*time.Minute).Format(time.RFC3339Nano)),
	}

	s.insertDocuments(docs)

	_, ok := s.fraction.(*active.Active)
	if ok {
		s.Require().Nil(s.fraction.Info().Distribution, "active fraction has MID distribution")
		return
	}

	dist := s.fraction.Info().Distribution.GetDist()
	s.Require().Equal(5, len(dist))
	s.Require().Equal(now.Add(-360*time.Minute).UTC(), dist[0])
	s.Require().Equal(now.Add(-120*time.Minute).UTC(), dist[1])
	s.Require().Equal(now.Add(-65*time.Minute).UTC(), dist[2])
	s.Require().Equal(now.Add(-61*time.Minute).UTC(), dist[3])
	s.Require().Equal(now.Add(-60*time.Minute).UTC(), dist[4])
}

func (s *FractionTestSuite) TestFractionInfo() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:25Z","service":"service_a","message":"first message some text", "container":"gateway"}`,
		`{"timestamp":"2000-01-01T13:00:32Z","service":"service_b","message":"second message other text", "container":"kube-proxy"}`,
		`{"timestamp":"2000-01-01T13:00:43Z","service":"service_c","message":"third message other text", "container":"gateway"}`,
		`{"timestamp":"2000-01-01T13:00:53Z","service":"service_a","message":"fourth message some text", "container":"kube-proxy"}`,
		`{"timestamp":"2000-01-01T13:00:54Z","service":"service_c","message":"apple","container":"kube-scheduler"}`,
	}

	s.insertDocuments(docs)

	info := s.fraction.Info()

	// these checks should not break without a reason
	// but if compression/marshalling has changed, expected values can be updated accordingly
	s.Require().Equal(uint32(5), info.DocsTotal, "doc total doesn't match")
	// it varies depending on params and docs shuffled
	s.Require().True(info.DocsOnDisk > uint64(200) && info.DocsOnDisk < uint64(350),
		"doc on disk doesn't match. actual value: %d", info.DocsOnDisk)
	s.Require().Equal(uint64(583), info.DocsRaw, "doc raw doesn't match")
	s.Require().Equal(seq.MID(946731625000000000), info.From, "from doesn't match")
	s.Require().Equal(seq.MID(946731654000000000), info.To, "to doesn't match")

	switch s.fraction.(type) {
	case *active.Active:
		s.Require().True(info.MetaOnDisk >= uint64(250) && info.MetaOnDisk <= uint64(400),
			"meta on disk doesn't match. actual value: %d", info.MetaOnDisk)
		s.Require().Equal(uint64(0), info.IndexOnDisk, "index on disk doesn't match")
	case *sealed.Sealed:
		s.Require().Equal(uint64(0), info.MetaOnDisk, "meta on disk doesn't match. actual value")
	case *sealed.Remote:
		s.Require().Equal(uint64(0), info.MetaOnDisk, "meta on disk doesn't match. actual value")
	default:
		s.Require().Fail("unsupported fraction type")
	}
}

func (s *FractionTestSuite) TestSearchDownsample() {
	const (
		totalDocs     = 5000
		bulkSize      = 200
		queryAll      = "message:*"
		queryFiltered = "message:started"
		eps           = 0.1
	)

	_, bulks, fromTime, toTime := generatesMessages(totalDocs, bulkSize, false)
	s.insertDocuments(bulks...)

	baseOpts := []searchOption{
		withFrom(fromTime.Format(time.RFC3339Nano)),
		withTo(toTime.Format(time.RFC3339Nano)),
	}

	// Step 1: verify that all documents are indexed and searchable
	allResult, err := s.fraction.Search(context.Background(), *s.query(queryAll, baseOpts...))
	s.Require().NoError(err, "search for all documents should succeed")
	s.Require().Equal(totalDocs, allResult.IDs.Len(), "all %d documents should be found without downsample", totalDocs)

	// Step 2: find how many documents match the filtered query (message:started)
	// This count serves as the baseline for downsample expectations.
	filteredResult, err := s.fraction.Search(context.Background(), *s.query(queryFiltered, baseOpts...))
	s.Require().NoError(err, "search for filtered documents should succeed")
	filteredDocCount := filteredResult.IDs.Len()
	s.Require().Greater(filteredDocCount, 0, "at least one document should match %q", queryFiltered)

	// Step 3: verify downsample produces approximately expected document counts
	// With downsample=k, each document has a 1/k probability of being included,
	// so we expect approximately total/k documents with ±eps.
	downsampleValues := []int{10, 20, 50, 100}

	assertSampled := func(q string, ds int, total int) {
		actSum := 0
		actCnt := 0
		query := s.query(q, append(baseOpts, withDownsample(uint32(ds)))...)
		for range 100 {
			result, err := s.fraction.Search(s.T().Context(), *query)
			s.Require().NoError(err, "search with downsample=%d should succeed", ds)
			actSum += result.IDs.Len()
			actCnt++
		}
		act := float64(actSum) / float64(actCnt)
		exp := float64(total) / float64(ds)
		s.Require().InEpsilon(exp, act, eps, "sampled count (%.2f) should be ~ %d/%d (±%f%%)", act, total, ds, eps)
	}

	for _, ds := range downsampleValues {
		s.T().Run(fmt.Sprintf("downsample=%d", ds), func(t *testing.T) {
			assertSampled(queryAll, ds, totalDocs)
			assertSampled(queryFiltered, ds, filteredDocCount)
		})
	}
}

func (s *FractionTestSuite) TestSearchDownsampleWithTotal() {
	const (
		totalDocs = 1000
		bulkSize  = 200
		eps       = 0.1
	)

	_, bulks, fromTime, toTime := generatesMessages(totalDocs, bulkSize, false)
	s.insertDocuments(bulks...)

	// downsample values to test: each should return ~1/ds of total documents
	downsampleValues := []int{10, 20, 50, 100}

	for _, ds := range downsampleValues {
		s.T().Run(fmt.Sprintf("downsample=%d", ds), func(t *testing.T) {
			params := s.query(
				"message:*",
				withFrom(fromTime.Format(time.RFC3339Nano)),
				withTo(toTime.Format(time.RFC3339Nano)),
				withDownsample(uint32(ds)),
				withTotal(),
			)

			actSum := 0
			actCnt := 0
			for range 100 {
				result, err := s.fraction.Search(s.T().Context(), *params)
				s.Require().NoError(err, "search with downsample=%d failed", ds)
				s.Require().Equal(totalDocs, int(result.Total), "total should not be affected by downsample")
				actSum += result.IDs.Len()
				actCnt++
			}
			act := float64(actSum) / float64(actCnt)
			exp := float64(totalDocs) / float64(ds) // with downsample=k, expect approximately totalDocs/k documents
			s.Require().InEpsilon(exp, act, eps, "sampled docs (%.2f) should be ~ %d/%d (±%0.2f)", act, totalDocs, ds, eps)

		})
	}
}

func (s *FractionTestSuite) TestSearchDownsampleZeroAndOne() {
	const (
		totalDocs = 5000
		bulkSize  = 200
		queryAll  = "message:*"
	)

	_, bulks, fromTime, toTime := generatesMessages(totalDocs, bulkSize, false)
	s.insertDocuments(bulks...)

	baseOpts := []searchOption{
		withFrom(fromTime.Format(time.RFC3339Nano)),
		withTo(toTime.Format(time.RFC3339Nano)),
	}

	// searchAndAssertIDs is a local helper that runs a search with the given options
	// and asserts that the result contains exactly totalDocs documents.
	searchAndAssertIDs := func(name string, opts ...searchOption) {
		s.T().Run(name, func(t *testing.T) {
			params := s.query(queryAll, append(baseOpts, opts...)...)
			qpr, err := s.fraction.Search(context.Background(), *params)
			s.Require().NoError(err, "%s: search failed", name)
			s.Require().NotNil(qpr, "%s: search result must not be nil", name)
			s.Require().Equal(totalDocs, qpr.IDs.Len(),
				"%s: expected %d documents, got %d", name, totalDocs, qpr.IDs.Len())
		})
	}

	// downsample=0 (default) — should return all documents
	searchAndAssertIDs("downsample=0 (default)")

	// downsample=0 explicitly — should return all documents
	searchAndAssertIDs("downsample=0 (explicit)", withDownsample(0))

	// downsample=1 — should return all documents
	searchAndAssertIDs("downsample=1", withDownsample(1))
}

func (s *FractionTestSuite) TestSearchDownsampleWithAggAndHist() {
	const (
		totalDocs  = 10000
		bulkSize   = 200
		hist       = 1000
		downsample = 3
	)

	_, bulks, fromTime, toTime := generatesMessages(totalDocs, bulkSize, false)
	s.insertDocuments(bulks...)

	commonOpts := []searchOption{
		withFrom(fromTime.Format(time.RFC3339Nano)),
		withTo(toTime.Format(time.RFC3339Nano)),
		withHist(uint64(hist)),
		withAggQuery(processor.AggQuery{
			GroupBy: aggField("service"),
			Func:    seq.AggFuncCount,
		}),
	}

	s.T().Run("without downsample", func(t *testing.T) {
		paramsNoDS := s.query("message:started", commonOpts...)
		qprNoDS, err := s.fraction.Search(context.Background(), *paramsNoDS)
		s.Require().NoError(err, "search without downsample failed")
		s.Require().NotNil(qprNoDS, "search result must not be nil")
		s.Require().Greater(len(qprNoDS.Aggs), 0, "should have aggregation results")

		// Verify the histogram has a reasonable number of buckets.
		actualHist := len(qprNoDS.Histogram)
		s.Require().Greater(actualHist, 0, "histogram should have at least one bucket")
		s.Require().InEpsilon(totalDocs/hist, actualHist, 0.1,
			"histogram buckets (%d) should be ~ cntDocs/hist=%d",
			actualHist, totalDocs/hist)

		s.T().Run("with downsample", func(t *testing.T) {
			paramsDS := s.query("message:started", append(commonOpts, withDownsample(downsample))...)
			qprDS, err := s.fraction.Search(context.Background(), *paramsDS)
			s.Require().NoError(err, "search with downsample=%d failed", downsample)
			s.Require().NotNil(qprDS, "search result must not be nil")
			assertSampledAggs(s, qprNoDS.Aggs, qprDS.Aggs, downsample)
			assertSampledHist(s, qprNoDS.Histogram, qprDS.Histogram, downsample)
		})
	})

}

func assertSampledAggs(s *FractionTestSuite, expected, actual []seq.AggregatableSamples, ds uint32) {
	const (
		distEps  = 0.45
		totalEps = 0.1
	)

	s.Require().Equal(len(expected), len(actual),
		"number of aggregation groups: expected %d, got %d",
		len(expected), len(actual))

	for i := range expected {
		// convert aggregations to token → Total maps
		expMap := samplesToMap(expected[i])
		actMap := samplesToMap(actual[i])

		// calculate totals and distributions
		expTotal := sumMap(expMap)
		actTotal := sumMap(actMap)
		expDist := buildDistMap(expMap, expTotal)
		actDist := buildDistMap(actMap, actTotal)

		assertDistEqual(s, expDist, actDist, distEps, "aggs")
		assertTotalScaled(s, expTotal, actTotal, ds, totalEps, "aggs")
	}
}

func assertSampledHist(s *FractionTestSuite, expected, actual map[seq.MID]uint64, ds uint32) {
	const (
		distEps  = 0.45
		totalEps = 0.1
	)

	expTotal := sumMap(expected)
	actTotal := sumMap(actual)
	expDist := buildDistMap(expected, expTotal)
	actDist := buildDistMap(actual, actTotal)

	assertDistEqual(s, expDist, actDist, distEps, "histogram")
	assertTotalScaled(s, expTotal, actTotal, ds, totalEps, "histogram")
}

func sumMap[K comparable](m map[K]uint64) uint64 {
	var sum uint64
	for _, v := range m {
		sum += v
	}
	return sum
}

func buildDistMap[K comparable](m map[K]uint64, total uint64) map[K]float64 {
	dist := make(map[K]float64, len(m))
	if total == 0 {
		return dist
	}
	for k, v := range m {
		dist[k] = float64(v) / float64(total)
	}
	return dist
}

func assertDistEqual[K comparable](s *FractionTestSuite, expDist, actDist map[K]float64, eps float64, label string) {
	allKeys := make(map[K]struct{})
	for k := range expDist {
		allKeys[k] = struct{}{}
	}
	for k := range actDist {
		allKeys[k] = struct{}{}
	}

	for k := range allKeys {
		expVal := expDist[k]
		actVal := actDist[k]
		s.Assert().InEpsilon(expVal, actVal, eps,
			"%s: distribution mismatch for key \"%v\": expected %.2f, got %.2f",
			label, k, expVal, actVal)
	}
}

func assertTotalScaled(s *FractionTestSuite, expTotal, actTotal uint64, ds uint32, eps float64, label string) {
	expScaled := float64(expTotal) / float64(ds)
	s.Assert().InEpsilon(expScaled, float64(actTotal), eps,
		"%s: total count mismatch: expected %.2f (scaled by ds=%d), got %d",
		label, expScaled, ds, actTotal)
}

func samplesToMap(agg seq.AggregatableSamples) map[string]uint64 {
	res := make(map[string]uint64, agg.Count())
	tokens := agg.Tokens[0].NewIter()
	samples := agg.Values[0].NewSamplesIter()
	for tokens.Next() {
		samples.Next()
		res[string(tokens.Value())] = uint64(samples.Samples().Total)
	}
	return res
}

type searchOption func(*processor.SearchParams) error

func (s *FractionTestSuite) query(queryString string, options ...searchOption) *processor.SearchParams {
	queryAst, err := parser.ParseSeqQL(queryString, s.mapping)
	s.Require().NoError(err, "failed to parse query: %s", queryString)

	params := &processor.SearchParams{
		AST:   queryAst.Root,
		From:  seq.MID(0),
		To:    seq.MID(math.MaxUint64),
		Limit: math.MaxInt32,
	}

	for _, option := range options {
		err := option(params)
		s.Require().NoError(err, "option can not be applied")
	}

	return params
}

func withFrom(from string) searchOption {
	return func(p *processor.SearchParams) error {
		t, err := time.Parse(time.RFC3339Nano, from)
		if err != nil {
			return err
		}
		p.From = seq.TimeToMID(t)
		return nil
	}
}

func withTo(to string) searchOption {
	return func(p *processor.SearchParams) error {
		t, err := time.Parse(time.RFC3339Nano, to)
		if err != nil {
			return err
		}
		p.To = seq.TimeToMID(t)
		return nil
	}
}

func withLimit(limit int) searchOption {
	return func(p *processor.SearchParams) error {
		p.Limit = limit
		return nil
	}
}

func withTotal() searchOption {
	return func(p *processor.SearchParams) error {
		p.WithTotal = true
		return nil
	}
}

func withHist(histInterval uint64) searchOption {
	return func(p *processor.SearchParams) error {
		p.HistInterval = histInterval
		return nil
	}
}

func withDownsample(k uint32) searchOption {
	return func(sp *processor.SearchParams) error {
		sp.Downsample = k
		return nil
	}
}

func aggField(field string) *parser.Literal {
	searchAll := []parser.Term{{
		Kind: parser.TermSymbol, Data: "*",
	}}
	return &parser.Literal{
		Field: field,
		Terms: searchAll,
	}
}

func multiFieldArg(field string, fn seq.AggFunc, quantiles ...float64) processor.AggField {
	var literal *parser.Literal
	if field != "" {
		literal = aggField(field)
	}
	return processor.AggField{Field: literal, Func: fn, Quantiles: quantiles}
}

func multiFieldAggregateArgs(aggQuery processor.AggQuery) seq.AggregateArgs {
	return seq.AggregateArgs{
		Fields: seq.FieldsArgs(aggQuery.FieldArgs()),
		Limit: seq.AggLimit{
			Limit:   aggQuery.Limit,
			Order:   aggQuery.Order,
			OrderBy: aggQuery.OrderBy,
		},
	}
}

func withAggQuery(aggQuery processor.AggQuery) searchOption {
	return func(sp *processor.SearchParams) error {
		sp.AggQ = append(sp.AggQ, aggQuery)
		return nil
	}
}

func mustParseTime(timeStr string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, timeStr)
	if err != nil {
		panic(fmt.Sprintf("could not parse timestamp %s", timeStr))
	}
	return t
}

func (s *FractionTestSuite) AssertSearch(queryObject any, originalDocs []string, expectedIndexes []int) {
	switch q := queryObject.(type) {
	case string:
		s.AssertSearchWithSearchParams(s.query(q), originalDocs, expectedIndexes, nil)
	case *processor.SearchParams:
		s.AssertSearchWithSearchParams(q, originalDocs, expectedIndexes, nil)
	default:
		s.Require().Fail("type for query object not supported")
	}
}

func (s *FractionTestSuite) AssertSearchWithTotal(queryObject any, originalDocs []string, expectedIndexes []int, expectedTotal uint64) {
	switch q := queryObject.(type) {
	case string:
		s.AssertSearchWithSearchParams(s.query(q), originalDocs, expectedIndexes, &expectedTotal)
	case *processor.SearchParams:
		s.AssertSearchWithSearchParams(q, originalDocs, expectedIndexes, &expectedTotal)
	default:
		s.Require().Fail("type for query object not supported")
	}
}

func (s *FractionTestSuite) AssertSearchWithSearchParams(
	params *processor.SearchParams,
	originalDocs []string,
	expectedIndexes []int,
	expectedTotal *uint64,
) {
	sortOrders := []seq.DocsOrder{params.Order}
	if params.Order == seq.DocsOrderDesc && params.Limit == math.MaxInt32 {
		sortOrders = append(sortOrders, seq.DocsOrderAsc)
	}

	for _, order := range sortOrders {
		params.Order = order

		qpr, err := s.fraction.Search(context.Background(), *params)
		s.Require().NoError(err, "search failed for query with order=%v", order)
		s.Require().Equal(len(expectedIndexes), qpr.IDs.Len(), "doc count doesn't match")
		if expectedTotal != nil {
			s.Require().Equal(*expectedTotal, qpr.Total, "total doesn't match")
		}

		docs, err := s.fraction.Fetch(context.Background(), qpr.IDs.IDs(), false)
		s.Require().NoError(err, "failed to fetch docs")

		if order.IsReverse() {
			slices.Reverse(docs)
		}

		fetchedDocs := make([]string, 0, len(docs))
		for _, doc := range docs {
			fetchedDocs = append(fetchedDocs, string(doc))
		}

		for i, fetchedDoc := range fetchedDocs {
			expectedDoc := originalDocs[expectedIndexes[i]]
			s.Require().Equal(expectedDoc, fetchedDoc, "doc at index %d doesn't match", i)
		}
	}
}

func (s *FractionTestSuite) AssertAggregation(
	searchParams *processor.SearchParams,
	aggregate seq.AggregateArgs,
	expectedBuckets []seq.AggregationBucket,
) {
	qpr := s.searchAndLimit(searchParams, aggregate)

	aggResults := qpr.Aggregate([]seq.AggregateArgs{aggregate})
	s.Require().Equal(1, len(aggResults))
	s.Require().Equal(len(expectedBuckets), len(aggResults[0].Buckets), "bucket count doesn't match")

	for _, expectedBucket := range expectedBuckets {
		found := false
		for _, gotBucket := range aggResults[0].Buckets {
			if gotBucket.Name == expectedBucket.Name && gotBucket.MID == expectedBucket.MID {
				s.assertAggregationBucket(expectedBucket, gotBucket)
				found = true
				break
			}
		}
		s.Require().True(found, "bucket %s-%s not found in results", expectedBucket.Name, expectedBucket.MID)
	}
}

func (s *FractionTestSuite) AssertMultiFieldAggregation(
	searchParams *processor.SearchParams,
	expectedNotExists int64,
	expectedBuckets []seq.AggregationBucket,
) {
	aggResults := s.aggregateMultiField(searchParams)

	s.Require().Equal(expectedNotExists, aggResults[0].NotExists, "wrong result NotExists")
	s.Require().Equal(len(expectedBuckets), len(aggResults[0].Buckets), "bucket count doesn't match")

	for _, expectedBucket := range expectedBuckets {
		found := false
		for _, gotBucket := range aggResults[0].Buckets {
			if gotBucket.Name == expectedBucket.Name && gotBucket.MID == expectedBucket.MID {
				s.assertAggregationBucket(expectedBucket, gotBucket)
				found = true
				break
			}
		}
		s.Require().True(found, "bucket %s-%s not found in results", expectedBucket.Name, expectedBucket.MID)
	}
}

func (s *FractionTestSuite) AssertMultiFieldAggregationOrder(
	searchParams *processor.SearchParams,
	expectedNotExists int64,
	expectedBuckets []seq.AggregationBucket,
) {
	aggResults := s.aggregateMultiField(searchParams)

	s.Require().Equal(expectedNotExists, aggResults[0].NotExists, "wrong result NotExists")
	s.Require().Equal(len(expectedBuckets), len(aggResults[0].Buckets), "bucket count doesn't match")

	for i, expectedBucket := range expectedBuckets {
		gotBucket := aggResults[0].Buckets[i]
		s.Require().Equalf(expectedBucket.Name, gotBucket.Name, "wrong bucket at position %d", i)
		s.Require().Equalf(expectedBucket.MID, gotBucket.MID, "wrong bucket MID at position %d", i)
		s.assertAggregationBucket(expectedBucket, gotBucket)
	}
}

func (s *FractionTestSuite) aggregateMultiField(searchParams *processor.SearchParams) []seq.AggregationResult {
	args := multiFieldAggregateArgs(searchParams.AggQ[0])
	qpr := s.searchAndLimit(searchParams, args)
	return qpr.Aggregate([]seq.AggregateArgs{args})
}

func (s *FractionTestSuite) searchAndLimit(searchParams *processor.SearchParams, aggregate seq.AggregateArgs) *seq.QPR {
	qpr, err := s.fraction.Search(context.Background(), *searchParams)
	s.Require().NoError(err, "search failed")

	if aggregate.Limit.Limit > 0 {
		dst := &seq.QPR{}
		seq.MergeQPRsTerminal(dst, []*seq.QPR{qpr}, 0, 0, seq.DocsOrderDesc, []seq.AggregateArgs{aggregate})
		return dst
	}
	return qpr
}

func (s *FractionTestSuite) assertAggregationBucket(expected, got seq.AggregationBucket) {
	assertFloat := func(expectedValue, gotValue float64, msg string) {
		if math.IsNaN(expectedValue) || math.IsNaN(gotValue) {
			s.Require().Truef(math.IsNaN(expectedValue) && math.IsNaN(gotValue),
				"wrong %s for bucket %s-%s: expected NaN=%v, got NaN=%v",
				msg, expected.Name, expected.MID, math.IsNaN(expectedValue), math.IsNaN(gotValue))
		} else {
			s.Require().Equal(expectedValue, gotValue, "wrong %s for bucket %s-%s", msg, expected.Name, expected.MID)
		}
	}

	assertFloat(expected.Value, got.Value, "value")
	s.Require().Equal(expected.NotExists, got.NotExists, "wrong NotExists for bucket %s-%s", expected.Name, expected.MID)

	s.Require().Equal(len(expected.Values), len(got.Values), "wrong per-field values count for bucket %s-%s", expected.Name, expected.MID)
	for i := range expected.Values {
		expectedValue, gotValue := expected.Values[i], got.Values[i]
		assertFloat(expectedValue.Value, gotValue.Value, fmt.Sprintf("field %d value", i))
		s.Require().Equal(expectedValue.NotExists, gotValue.NotExists, "wrong field %d NotExists for bucket %s-%s", i, expected.Name, expected.MID)
		s.Require().Equal(expectedValue.Quantiles, gotValue.Quantiles, "wrong field %d quantiles for bucket %s-%s", i, expected.Name, expected.MID)
	}
}

func (s *FractionTestSuite) AssertHist(
	searchParams *processor.SearchParams,
	expectedHist map[string]uint64,
) {
	qpr, err := s.fraction.Search(context.Background(), *searchParams)
	s.Require().NoError(err, "search failed")
	s.Require().Equal(len(expectedHist), len(qpr.Histogram), "histogram count doesn't match")

	for ts, expectedCount := range expectedHist {
		timestamp, err := time.Parse(time.RFC3339, ts)
		s.Require().NoError(err, "timestamp parsing failed")
		expectedMID := seq.TimeToMID(timestamp)

		actualCount, ok := qpr.Histogram[expectedMID]
		if ok {
			s.Require().Equal(expectedCount, actualCount, "count at bucket %s doesn't match", ts)
		} else {
			s.Require().Fail("bucket not found", "bucket %s was not found in qpr.hist", ts)
		}
	}
}

func (s *FractionTestSuite) newActive(bulks ...[]string) *active.Active {
	baseName := filepath.Join(s.tmpDir, randomHex(12))

	a := active.NewActive(
		baseName,
		s.activeIndexer,
		storage.NewReadLimiter(1, nil),
		cache.NewConcurrentCache[[]byte](nil, nil),
		s.config,
		testSkipMaskProvider{},
	)

	var wg sync.WaitGroup

	for _, docs := range bulks {
		docsCopy := slices.Clone(docs)
		rand.Shuffle(len(docsCopy), func(i, j int) {
			docsCopy[i], docsCopy[j] = docsCopy[j], docsCopy[i]
		})

		idx := 0
		readNext := func() ([]byte, error) {
			if idx >= len(docsCopy) {
				return nil, nil
			}
			d := []byte(docsCopy[idx])
			idx++
			return d, nil
		}

		proc := indexer.NewProcessor(s.mapping, s.tokenizers, 0, 0, config.DocIDModeTsAndRand)
		compressor := indexer.GetDocsMetasCompressor(3, 3)
		_, binaryDocs, binaryMeta, err := proc.ProcessBulk(time.Now(), nil, nil, readNext)
		s.Require().NoError(err, "processing bulk failed")

		compressor.CompressDocsAndMetas(binaryDocs, binaryMeta)
		docsBlock, metasBlock := compressor.DocsMetas()

		wg.Add(1)
		err = a.Append(docsBlock, metasBlock, &wg)
		s.Require().NoError(err, "append to active failed")
	}
	wg.Wait()
	return a
}

func (s *FractionTestSuite) newSealed(bulks ...[]string) *sealed.Sealed {
	a := s.newActive(bulks...)

	activeSealingSource, err := active.NewActiveSealingSource(a, s.sealParams, nil)
	s.Require().NoError(err, "Sealing source creation failed")

	preloaded, err := sealing.Seal(activeSealingSource, s.sealParams)
	s.Require().NoError(err, "Sealing failed")

	sf := sealed.NewSealedPreloaded(
		a.BaseFileName,
		preloaded,
		storage.NewReadLimiter(1, nil),
		sealed.NewIndexCache(),
		cache.NewConcurrentCache[[]byte](nil, nil),
		s.config,
		testSkipMaskProvider{},
	)

	a.Release()
	return sf
}

/*
ActiveFractionTestSuite run tests for active fraction
*/
type ActiveFractionTestSuite struct {
	FractionTestSuite
}

func (s *ActiveFractionTestSuite) SetupSuite() {
	s.SetupSuiteCommon()
}

func (s *ActiveFractionTestSuite) SetupTest() {
	s.SetupTestCommon()

	s.insertDocuments = func(bulks ...[]string) {
		if s.fraction != nil {
			s.Require().Fail("can insert docs only once")
		}
		s.fraction = s.newActive(bulks...)
	}
}

func (s *ActiveFractionTestSuite) TearDownTest() {
	if a, ok := s.fraction.(*active.Active); ok {
		a.Release()
	} else {
		s.Require().Nil(s.fraction, "fraction is not of Active type")
	}

	s.TearDownTestCommon()
}

func (s *ActiveFractionTestSuite) TearDownSuite() {
	s.TearDownSuiteCommon()
}

/*
ActiveReplayedFractionTestSuite run tests for active fraction which was replayed from meta and docs file on disk
*/
type ActiveReplayedFractionTestSuite struct {
	FractionTestSuite
	originalFrac *active.Active
}

func (s *ActiveReplayedFractionTestSuite) SetupSuite() {
	s.SetupSuiteCommon()
}

func (s *ActiveReplayedFractionTestSuite) SetupTest() {
	s.SetupTestCommon()
	// Setting this flags allows to keep meta and docs files on disk after Active.Release() is called
	s.config.KeepWalFile = true

	s.insertDocuments = func(bulks ...[]string) {
		if s.fraction != nil {
			s.Require().Fail("can insert docs only once")
		}
		s.fraction = s.Replay(s.newActive(bulks...))
	}
}

func (s *ActiveReplayedFractionTestSuite) Replay(f *active.Active) frac.Fraction {
	s.originalFrac = f
	fracFileName := f.BaseFileName

	replayedFrac := active.NewActive(
		fracFileName,
		s.activeIndexer,
		storage.NewReadLimiter(1, nil),
		cache.NewConcurrentCache[[]byte](nil, nil),
		&frac.Config{},
		testSkipMaskProvider{},
	)

	err := replayedFrac.Replay(context.Background())
	s.Require().NoError(err, "replay failed")

	return replayedFrac
}

func (s *ActiveReplayedFractionTestSuite) TearDownTest() {
	s.originalFrac.Release()
	if a, ok := s.fraction.(*active.Active); ok {
		a.Release()
	} else {
		s.Require().Nil(s.fraction, "fraction is not of Active type")
	}
	s.TearDownTestCommon()
}

func (s *ActiveReplayedFractionTestSuite) TearDownSuite() {
	s.TearDownSuiteCommon()
}

/*
SealedFractionTestSuite run tests for sealed fraction. Active fraction is created first and then sealed.
*/
type SealedFractionTestSuite struct {
	FractionTestSuite
}

func (s *SealedFractionTestSuite) SetupSuite() {
	s.SetupSuiteCommon()
}

func (s *SealedFractionTestSuite) SetupTest() {
	s.SetupTestCommon()

	s.insertDocuments = func(docs ...[]string) {
		if s.fraction != nil {
			s.Require().Fail("can insert docs only once")
		}
		s.fraction = s.newSealed(docs...)
	}
}

func (s *SealedFractionTestSuite) TearDownTest() {
	if sf, ok := s.fraction.(*sealed.Sealed); ok {
		sf.Release()
	} else {
		s.Require().Nil(s.fraction, "fraction is not of Sealed type")
	}
	s.TearDownTestCommon()
}

func (s *SealedFractionTestSuite) TearDownSuite() {
	s.TearDownSuiteCommon()
}

/*
SealedLoadedFractionTestSuite run tests for sealed fraction. Active fraction is created first and then sealed.
Sealed fraction is then loaded with sealed.NewSealed call
*/
type SealedLoadedFractionTestSuite struct {
	FractionTestSuite
}

func (s *SealedLoadedFractionTestSuite) SetupSuite() {
	s.SetupSuiteCommon()
}

func (s *SealedLoadedFractionTestSuite) SetupTest() {
	s.SetupTestCommon()

	s.insertDocuments = func(bulks ...[]string) {
		if s.fraction != nil {
			s.Require().Fail("can insert docs only once")
		}
		s.fraction = s.newSealedLoaded(bulks...)
	}
}

func (s *SealedLoadedFractionTestSuite) TearDownTest() {
	if sf, ok := s.fraction.(*sealed.Sealed); ok {
		sf.Release()
	} else {
		s.Require().Nil(s.fraction, "fraction is not of Sealed type")
	}
	s.TearDownTestCommon()
}

func (s *SealedLoadedFractionTestSuite) TearDownSuite() {
	s.TearDownSuiteCommon()
}

func (s *SealedLoadedFractionTestSuite) newSealedLoaded(bulks ...[]string) *sealed.Sealed {
	fr := s.newSealed(bulks...)
	fr.Release()

	fr = sealed.NewSealed(
		fr.BaseFileName,
		storage.NewReadLimiter(1, nil),
		sealed.NewIndexCache(),
		cache.NewConcurrentCache[[]byte](nil, nil),
		nil,
		s.config,
		testSkipMaskProvider{},
	)

	s.fraction = fr
	return fr
}

type failAfterUploader struct {
	delegate  storage.Uploader
	mu        sync.Mutex
	remaining int
}

func (u *failAfterUploader) Upload(ctx context.Context, key string, file storage.ImmutableFile) error {
	u.mu.Lock()
	if u.remaining == 0 {
		u.mu.Unlock()
		return fmt.Errorf("injected upload failure")
	}
	u.remaining--
	u.mu.Unlock()
	return u.delegate.Upload(ctx, key, file)
}

/*
RemoteFractionTestSuite runs tests for remote fraction. Fraction is first sealed, then uploaded
to fakes3 backend.
*/
type RemoteFractionTestSuite struct {
	FractionTestSuite

	s3Backend *s3mem.Backend
	s3server  *httptest.Server
	s3cli     *s3.Client
}

func (s *RemoteFractionTestSuite) SetupSuite() {
	s.SetupSuiteCommon()

	s.s3Backend = s3mem.New()
	s.s3server = httptest.NewServer(gofakes3.New(s.s3Backend).Server())
}

func (s *RemoteFractionTestSuite) SetupTest() {
	s.SetupTestCommon()

	bucketName := fmt.Sprintf("bucket_%d_%d", time.Now().UnixMilli(), rand.Int())
	err := s.s3Backend.CreateBucket(bucketName)
	s.Require().NoError(err, "create bucket failed")

	s.s3cli, err = s3.NewClient(
		s.s3server.URL,
		"ACCESS_KEY",
		"SECRET_KEY",
		"eu-west-3",
		bucketName,
	)
	s.Require().NoError(err, "s3 client setup failed")

	s.insertDocuments = func(bulks ...[]string) {
		if s.fraction != nil {
			s.Require().Fail("can insert docs only once")
		}
		fr := s.newSealed(bulks...)
		defer fr.Suicide()

		err = fr.Offload(context.Background(), s3.NewUploader(s.s3cli))
		s.Require().NoError(err, "offload failed")

		remoteFrac := sealed.NewRemote(
			context.Background(),
			fr.BaseFileName,
			storage.NewReadLimiter(1, nil),
			sealed.NewIndexCache(),
			cache.NewConcurrentCache[[]byte](nil, nil),
			fr.Info(),
			s.config,
			s.s3cli,
			testSkipMaskProvider{},
		)

		s.fraction = remoteFrac
	}
}

func (s *RemoteFractionTestSuite) TestOffloadFailureRetry() {
	docs := []string{`{"timestamp":"2000-01-01T13:00:25Z","service":"service_a","message":"first message"}`}
	sealedFrac := s.newSealed(docs)
	defer sealedFrac.Suicide()

	infoPath := sealedFrac.BaseFileName + consts.InfoFileSuffix
	pendingPath := sealedFrac.BaseFileName + consts.RemoteFractionTmpSuffix
	committedPath := sealedFrac.BaseFileName + consts.RemoteFractionSuffix
	originalInfo, err := os.ReadFile(infoPath)
	s.Require().NoError(err)
	s.Require().NoError(os.Link(infoPath, pendingPath))

	failing := &failAfterUploader{delegate: s3.NewUploader(s.s3cli), remaining: 2}
	err = sealedFrac.Offload(context.Background(), failing)
	s.Require().Error(err)
	s.Require().FileExists(pendingPath)
	s.Require().NoFileExists(committedPath)

	infoAfterFailure, err := os.ReadFile(infoPath)
	s.Require().NoError(err)
	s.Require().Equal(originalInfo, infoAfterFailure)

	s.Require().NoError(sealedFrac.Offload(context.Background(), s3.NewUploader(s.s3cli)))
	s.Require().NoFileExists(pendingPath)
	s.Require().FileExists(committedPath)

	s.fraction = sealed.NewRemote(
		context.Background(),
		sealedFrac.BaseFileName,
		storage.NewReadLimiter(1, nil),
		sealed.NewIndexCache(),
		cache.NewConcurrentCache[[]byte](nil, nil),
		nil,
		s.config,
		s.s3cli,
		testSkipMaskProvider{},
	)
	s.AssertSearch("message:first", docs, []int{0})
}

func (s *RemoteFractionTestSuite) TestManifestOverridesCachedInfo() {
	docs := []string{`{"timestamp":"2000-01-01T13:00:25Z","service":"service_a","message":"first message"}`}
	sealedFrac := s.newSealed(docs)
	defer sealedFrac.Suicide()
	s.Require().NoError(sealedFrac.Offload(context.Background(), s3.NewUploader(s.s3cli)))

	cachedInfo := *sealedFrac.Info()
	cachedInfo.DocsTotal = 999
	s.fraction = sealed.NewRemote(
		context.Background(),
		sealedFrac.BaseFileName,
		storage.NewReadLimiter(1, nil),
		sealed.NewIndexCache(),
		cache.NewConcurrentCache[[]byte](nil, nil),
		&cachedInfo,
		s.config,
		s.s3cli,
		testSkipMaskProvider{},
	)

	s.Require().Equal(uint32(1), s.fraction.Info().DocsTotal)
	s.AssertSearch("message:first", docs, []int{0})
}

func (s *RemoteFractionTestSuite) TearDownTest() {
	if remote, ok := s.fraction.(*sealed.Remote); ok {
		s.Require().NoError(remote.Suicide(s.T().Context()))
	} else {
		s.Require().Nil(s.fraction, "fraction is not of Remote type")
	}
	s.TearDownTestCommon()
}

func (s *RemoteFractionTestSuite) TearDownSuite() {
	s.TearDownSuiteCommon()

	s.s3server.Close()
}

type CompactedFractionTestSuite struct {
	FractionTestSuite
}

func (s *CompactedFractionTestSuite) SetupSuite() {
	s.SetupSuiteCommon()
}

func (s *CompactedFractionTestSuite) SetupTest() {
	s.SetupTestCommon()

	s.insertDocuments = func(bulks ...[]string) {
		if s.fraction != nil {
			s.Require().Fail("can insert docs only once")
		}
		s.fraction = s.newCompacted(bulks...)
	}
}

func (s *CompactedFractionTestSuite) TearDownTest() {
	if sf, ok := s.fraction.(*sealed.Sealed); ok {
		sf.Release()
	} else {
		s.Require().Nil(s.fraction, "fraction is not of Sealed type")
	}
	s.TearDownTestCommon()
}

func (s *CompactedFractionTestSuite) TearDownSuite() {
	s.TearDownSuiteCommon()
}

// newCompacted flattens all bulks into one doc list, splits it in half,
// seals each half as a separate fraction, and merges them with compaction.Merge.
func (s *CompactedFractionTestSuite) newCompacted(bulks ...[]string) *sealed.Sealed {
	// Flatten all documents because we are going to reorganize it.
	var docs []string
	for _, b := range bulks {
		docs = append(docs, b...)
	}

	var (
		reorganized [][]string
		bulkSize    = max(len(docs)/32, 1)
	)

	for i := 0; i < len(docs); i += bulkSize {
		reorganized = append(
			reorganized,
			docs[i:min(i+bulkSize, len(docs))],
		)
	}

	merged := s.newSealed(reorganized[0])
	for i, bulk := range reorganized[1:] {
		current := s.newSealed(bulk)

		mergedBase := filepath.Join(
			s.tmpDir,
			fmt.Sprintf("merged-%d", i),
		)

		preloaded, err := compaction.Merge(
			mergedBase, s.sealParams,
			sealed.NewSealedSource(merged),
			sealed.NewSealedSource(current),
		)

		s.Require().NoError(err)
		merged = sealed.NewSealedPreloaded(
			mergedBase,
			preloaded,
			storage.NewReadLimiter(1, nil),
			sealed.NewIndexCache(),
			cache.NewConcurrentCache[[]byte](nil, nil),
			s.config,
			testSkipMaskProvider{},
		)
	}

	return merged
}

// TestFractionInfo overrides the base test because DocsOnDisk is larger in a
// merged fraction (sum of two source docs files) and MIDsDistribution is not
// populated by compaction.Merge.
func (s *CompactedFractionTestSuite) TestFractionInfo() {
	docs := []string{
		`{"timestamp":"2000-01-01T13:00:25Z","service":"service_a","message":"first message some text", "container":"gateway"}`,
		`{"timestamp":"2000-01-01T13:00:32Z","service":"service_b","message":"second message other text", "container":"kube-proxy"}`,
		`{"timestamp":"2000-01-01T13:00:43Z","service":"service_c","message":"third message other text", "container":"gateway"}`,
		`{"timestamp":"2000-01-01T13:00:53Z","service":"service_a","message":"fourth message some text", "container":"kube-proxy"}`,
		`{"timestamp":"2000-01-01T13:00:54Z","service":"service_c","message":"apple","container":"kube-scheduler"}`,
	}

	s.insertDocuments(docs)

	info := s.fraction.Info()

	s.Require().Equal(uint32(5), info.DocsTotal, "doc total doesn't match")
	s.Require().Equal(uint64(583), info.DocsRaw, "doc raw doesn't match")
	s.Require().Equal(seq.MID(946731625000000000), info.From, "from doesn't match")
	s.Require().Equal(seq.MID(946731654000000000), info.To, "to doesn't match")
	s.Require().Equal(uint64(0), info.MetaOnDisk, "meta on disk doesn't match")
	s.Require().True(info.IndexOnDisk > 0, "index on disk should be non-zero")
}

/*
LegacySealedLoadedFractionTestSuite run tests for legacy sealed fraction
*/
type LegacySealedLoadedFractionTestSuite struct {
	FractionTestSuite

	Version config.BinaryDataVersion
}

func (s *LegacySealedLoadedFractionTestSuite) SetupSuite() {
	s.SetupSuiteCommon()
}

func (s *LegacySealedLoadedFractionTestSuite) SetupTest() {
	s.SetupTestCommon()

	s.insertDocuments = func(bulks ...[]string) {
		if s.fraction != nil {
			s.Require().Fail("can insert docs only once")
		}
		s.fraction = s.newLegacySealedLoaded(bulks...)
	}
}

func (s *LegacySealedLoadedFractionTestSuite) TearDownTest() {
	if sf, ok := s.fraction.(*sealed.Sealed); ok {
		sf.Release()
	} else {
		s.Require().Nil(s.fraction, "fraction is not of Sealed type")
	}

	s.TearDownTestCommon()
}

func (s *LegacySealedLoadedFractionTestSuite) TearDownSuite() {
	s.TearDownSuiteCommon()
}

func (s *LegacySealedLoadedFractionTestSuite) sealDocs(bulks ...[]string) string {
	fracName := filepath.Join(s.T().TempDir(), fmt.Sprintf("frac_v%d", s.Version))

	mappingPath := filepath.Join(s.T().TempDir(), "mapping.yaml")
	err := os.WriteFile(mappingPath, s.mappingYAML, 0o600)
	s.Require().NoError(err)

	cmd := exec.Command(
		"bash",
		"../cmd/fraction/testdata/legacy/seal-fraction.sh",
		"--mapping="+mappingPath,
		fmt.Sprintf("v%d", s.Version),
		fracName,
	)
	cmd.Stdin = readerFromBulks(bulks...)
	out, err := cmd.CombinedOutput()
	s.Require().NoError(err, "seal-fraction.sh failed:\n%s", out)

	return fracName
}

func (s *LegacySealedLoadedFractionTestSuite) newLegacySealedLoaded(bulks ...[]string) *sealed.Sealed {
	filename := s.sealDocs(bulks...)

	fr := sealed.NewSealed(
		filename,
		storage.NewReadLimiter(1, nil),
		sealed.NewIndexCache(),
		cache.NewConcurrentCache[[]byte](nil, nil),
		nil,
		s.config,
		testSkipMaskProvider{},
	)

	s.fraction = fr
	return fr
}

func readerFromBulks(bulks ...[]string) io.Reader {
	var readers []io.Reader
	for _, batch := range bulks {
		readers = append(readers, strings.NewReader(strings.Join(batch, "\n")+"\n"))
	}
	return io.MultiReader(readers...)
}

func TestActiveFractionTestSuite(t *testing.T) {
	suite.Run(t, new(ActiveFractionTestSuite))
}

func TestActiveReplayedFractionTestSuite(t *testing.T) {
	suite.Run(t, new(ActiveReplayedFractionTestSuite))
}

func TestSealedFractionTestSuite(t *testing.T) {
	suite.Run(t, new(SealedFractionTestSuite))
}

func TestFieldSortedFractionTestSuite(t *testing.T) {
	suite.Run(t, &SealedFractionTestSuite{
		sortDocsField: "service",
	})
}

func TestSealedLoadedFractionTestSuite(t *testing.T) {
	suite.Run(t, new(SealedLoadedFractionTestSuite))
}

func TestRemoteFractionTestSuite(t *testing.T) {
	suite.Run(t, new(RemoteFractionTestSuite))
}

func TestCompactedFractionTestSuite(t *testing.T) {
	suite.Run(t, new(CompactedFractionTestSuite))
}

func TestLegacySealedFractionTestSuite(t *testing.T) {
	for ver := config.BinaryDataV2; ver < config.CurrentFracVersion; ver++ {
		t.Run(fmt.Sprintf("v%d", ver), func(t *testing.T) {
			suite.Run(t, &LegacySealedLoadedFractionTestSuite{Version: config.BinaryDataVersion(ver)})
		})
	}
}

// This test verifies the [frac.Remote.Suicide] deletion order: remote files
// are deleted first, then the local .remote marker. If remote deletion fails,
// the marker must stay on disk so the fraction remains known to the registry
// and the deletion is retried by the next cleanup cycle.
func (s *RemoteFractionTestSuite) TestSuicideDeletionOrder() {
	s.insertDocuments([]string{`{"timestamp":"2000-01-01T13:00:00Z","service":"service_a","message":"m","level":"1"}`})
	remote := s.fraction.(*sealed.Remote)
	s.fraction = nil // prevent TearDownTest from calling Suicide again

	// Unsuccessful suicide: remote storage is unreachable, so the marker
	// must be renamed to .remote.del (deletion intent) and stay on
	// disk; the fraction is no longer searchable but recoverable.
	failingS3 := s.newBrokenS3Client()
	brokenRemote := sealed.NewRemote(
		context.Background(),
		remote.BaseFileName,
		storage.NewReadLimiter(1, nil),
		sealed.NewIndexCache(),
		cache.NewConcurrentCache[[]byte](nil, nil),
		remote.Info(),
		s.config,
		failingS3,
		testSkipMaskProvider{},
	)

	s.Require().Error(brokenRemote.Suicide(s.T().Context()), "suicide must fail when remote storage is unreachable")

	_, err := os.Stat(remote.BaseFileName + consts.RemoteFractionSuffix)
	s.Require().True(os.IsNotExist(err), ".remote must be renamed after failed suicide")
	_, err = os.Stat(remote.BaseFileName + consts.RemoteFractionDeletingSuffix)
	s.Require().NoError(err, ".remote.del marker must stay after failed suicide")

	// Successful suicide: remote files are deleted first, then the marker.
	// The .remote marker was already renamed, recreate it to emulate
	// the deletion being retried by a maintenance tick on a fresh instance.
	err = os.Rename(
		remote.BaseFileName+consts.RemoteFractionDeletingSuffix,
		remote.BaseFileName+consts.RemoteFractionSuffix,
	)
	s.Require().NoError(err)

	s.Require().NoError(remote.Suicide(s.T().Context()), "retry of suicide must succeed")

	_, err = os.Stat(remote.BaseFileName + consts.RemoteFractionSuffix)
	s.Require().True(os.IsNotExist(err), ".remote must be removed after successful suicide")
	_, err = os.Stat(remote.BaseFileName + consts.RemoteFractionDeletingSuffix)
	s.Require().True(os.IsNotExist(err), ".remote.del must be removed after successful suicide")
}

// newBrokenS3Client returns an S3 client pointing to a closed address:
// every request fails, simulating remote storage unavailability.
func (s *RemoteFractionTestSuite) newBrokenS3Client() *s3.Client {
	s3cli, err := s3.NewClient(
		"http://127.0.0.1:1", // nothing listens here
		"ACCESS_KEY",
		"SECRET_KEY",
		"eu-west-3",
		"bucket",
	)
	s.Require().NoError(err, "broken s3 client setup failed")
	return s3cli
}
