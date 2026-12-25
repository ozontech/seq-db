package integration_tests

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	_ "embed"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	_ "net/http/pprof"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ozontech/seq-db/asyncsearcher"
	"github.com/ozontech/seq-db/consts"
	"github.com/ozontech/seq-db/pkg/seqproxyapi/v1"
	"github.com/ozontech/seq-db/pkg/storeapi"
	"github.com/ozontech/seq-db/proxy/search"
	"github.com/ozontech/seq-db/query/encoding"
	"github.com/ozontech/seq-db/seq"
	"github.com/ozontech/seq-db/skipmaskmanager"
	"github.com/ozontech/seq-db/tests/common"
	"github.com/ozontech/seq-db/tests/setup"
	"github.com/ozontech/seq-db/tests/suites"
)

func getTotal(regular int, withTotal bool) uint64 {
	if withTotal {
		return uint64(regular)
	}
	return 0
}

func getAutoTsGenerator(start time.Time, step time.Duration) func() string {
	return func() string {
		r := start.Format(time.RFC3339Nano)
		start = start.Add(step)
		return r
	}
}

func getAutoTimeGenerator(start time.Time, step time.Duration) func() time.Time {
	return func() time.Time {
		cur := start
		start = start.Add(step)
		return cur
	}
}

func (s *IntegrationTestSuite) TestSearchOne() {
	origDocs := []string{
		`{"service":"a", "xxxx":"yyyy"}`,
		`{"k8s_pod":"sq-toloka-loader-1788964-dryrun-58hmw", "yyyy":"xxxx"}`,
	}

	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	setup.Bulk(s.T(), env.IngestorBulkAddr(), origDocs)
	env.WaitIdle()

	for _, withTotal := range []bool{true, false} {

		assertSearch := func(qpr *seq.QPR, err error) {
			assert.NoError(s.T(), err, "should be no errors")
			assert.Len(s.T(), qpr.IDs, 1, "wrong doc count")
			assert.Equal(s.T(), getTotal(1, withTotal), qpr.Total, "wrong doc count")
		}

		// search first
		qpr, docs, err := env.Search(`service:a`, 1000, setup.WithTotal(withTotal))
		assertSearch(qpr, err)
		if assert.Greater(s.T(), len(docs), 0, "no docs found") {
			assert.Equal(s.T(), origDocs[0], string(docs[0]), "wrong doc content")
		}

		// search first with _exists_
		qpr, docs, err = env.Search(`_exists_:service`, 1000, setup.WithTotal(withTotal))
		assertSearch(qpr, err)
		if assert.Greater(s.T(), len(docs), 0, "no docs found") {
			assert.Equal(s.T(), origDocs[0], string(docs[0]), "wrong doc content")
		}

		// search first with NOT _exists_
		qpr, docs, err = env.Search(`NOT _exists_:k8s_pod`, 1000, setup.WithTotal(withTotal))
		assertSearch(qpr, err)
		if assert.Greater(s.T(), len(docs), 0, "no docs found") {
			assert.Equal(s.T(), origDocs[0], string(docs[0]), "wrong doc content")
		}

		// search second
		qpr, docs, err = env.Search(`k8s_pod:sq-toloka-loader-1788964-dryrun-58hmw`, 1000, setup.WithTotal(withTotal))
		assertSearch(qpr, err)
		if assert.Greater(s.T(), len(docs), 0, "no docs found") {
			assert.Equal(s.T(), origDocs[1], string(docs[0]), "wrong doc content")
		}

		if withTotal {
			if assert.Greater(s.T(), int(qpr.Total), 0, "no docs found") {
				tmpDoc := env.Ingestor().SearchIngestor.Document(context.Background(), qpr.IDs[0].ID, search.FetchFieldsFilter{})
				assert.Equal(s.T(), origDocs[1], string(tmpDoc), "wrong doc content")
			}
		}
	}
}

func (s *IntegrationTestSuite) TestPipeFields() {
	config := *s.Config
	config.Mapping = map[string]seq.MappingTypes{
		"event":   seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"message": seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
	}

	env := setup.NewTestingEnv(&config)
	defer env.StopAll()

	docs := []string{
		`{"level": "info","ts": "2000-01-13T17:36:10.593303253Z","logger": "fd.kubelet","message": "pipeline stats","stat": "interval=5s, active procs=0/4, events in use=0/256, out=0|0.0Mb, rate=0/s|0.0Mb/s, read ops=0/s, total=0|0.0Mb, avg size=0"}`,
		`{"level": "info","ts": "2000-01-13T17:36:12.790469375Z","logger": "fd.k8s.input.k8s","message": "file plugin stats for last 5 seconds: offsets saves=104111, jobs done=28, jobs total=28"}`,
		`{"level": "info","ts": "2000-01-13T17:36:14.715199225Z","logger": "fd.k8s.action.debug","message": "input event sample","offset": 40059539,"event": {"log": "{\"level\":\"info\",\"ts\":\"2025-01-13T17:36:08.729825704Z\",\"logger\":\"fd.dmesg\",\"message\":\"pipeline stats\",\"stat\":\"interval=5s, active procs=0/2, events in use=0/128, out=0|0.0Mb, rate=0/s|0.0Mb/s, read ops=0/s, total=100857|15.0Mb, avg size=1\"}\n","time": "2025-01-13T17:36:08.729920774Z","stream": "stderr","k8s_container_id": "52f2ab19fe0ba66f4f4e7910780da1e477be98015db58dc624a26c4a585e096b","app_label": "dmesg-reader-z504","pod_app": "dmesg-reader-z504-wjfh5@dmesg-reader-z504","k8s_pod": "dmesg-reader-z504-wjfh5","k8s_namespace": "logging","k8s_container": "dmesg-reader","k8s_node": "infrakuben87742z504","k8s_pod_label_app": "dmesg-reader-z504","k8s_node_label_topology.kubernetes.io/zone": "z504"}}`,
	}

	setup.Bulk(s.T(), env.IngestorBulkAddr(), docs)
	env.WaitIdle()

	r := require.New(s.T())
	test := func(query string, expectedDocsRaw []byte) {
		s.T().Helper()

		resp := setup.SearchHTTP(s.T(), env.IngestorSearchAddr(), &seqproxyapi.SearchRequest{
			Query: &seqproxyapi.SearchQuery{
				Query:   query,
				From:    timestamppb.New(time.Now().Add(-time.Hour * 720)),
				To:      timestamppb.New(time.Now().Add(time.Hour * 720)),
				Explain: false,
			},
			Size:      10,
			Offset:    0,
			WithTotal: false,
		})

		var actualDocs []map[string]any
		for _, doc := range resp.Docs {
			obj := make(map[string]any)
			r.NoError(json.Unmarshal(doc.Data, &obj))
			actualDocs = append(actualDocs, obj)
		}

		var expectedDocs []map[string]any
		r.NoError(json.Unmarshal(expectedDocsRaw, &expectedDocs))

		r.Equal(len(actualDocs), len(expectedDocs))
		for _, doc := range expectedDocs {
			r.Contains(actualDocs, doc)
		}
	}

	test(`* | fields message`, []byte(`[
		{"message":"pipeline stats"},
		{"message":"file plugin stats for last 5 seconds: offsets saves=104111, jobs done=28, jobs total=28"},
		{"message":"input event sample"}
	]`))
	test(`* | fields event`, []byte(`[
	  {"event": {"log": "{\"level\":\"info\",\"ts\":\"2025-01-13T17:36:08.729825704Z\",\"logger\":\"fd.dmesg\",\"message\":\"pipeline stats\",\"stat\":\"interval=5s, active procs=0/2, events in use=0/128, out=0|0.0Mb, rate=0/s|0.0Mb/s, read ops=0/s, total=100857|15.0Mb, avg size=1\"}\n","time": "2025-01-13T17:36:08.729920774Z","stream": "stderr","k8s_container_id": "52f2ab19fe0ba66f4f4e7910780da1e477be98015db58dc624a26c4a585e096b","app_label": "dmesg-reader-z504","pod_app": "dmesg-reader-z504-wjfh5@dmesg-reader-z504","k8s_pod": "dmesg-reader-z504-wjfh5","k8s_namespace": "logging","k8s_container": "dmesg-reader","k8s_node": "infrakuben87742z504","k8s_pod_label_app": "dmesg-reader-z504","k8s_node_label_topology.kubernetes.io/zone": "z504"}},
	  {},
	  {}
	]`))
	test(`* | fields except original_timestamp,ts, event`, []byte(`[
		{"level":"info","logger":"fd.k8s.action.debug","message":"input event sample","offset":40059539},
		{"level":"info","logger":"fd.kubelet","message":"pipeline stats","stat":"interval=5s, active procs=0/4, events in use=0/256, out=0|0.0Mb, rate=0/s|0.0Mb/s, read ops=0/s, total=0|0.0Mb, avg size=0"},
		{"level":"info","message":"file plugin stats for last 5 seconds: offsets saves=104111, jobs done=28, jobs total=28","logger":"fd.k8s.input.k8s"}
	]`))
	test(`* | fields _exists_`, []byte(`[
		{},
		{},
		{}
	]`))
	test(`_exists_:message | fields _exists_`, []byte(`[
		{},
		{},
		{}
	]`))
	test(`not _exists_: event | fields event`, []byte(`[
		{},
		{}
	]`))
}

func (s *IntegrationTestSuite) TestSearchOneHTTP() {
	origDocs := []string{
		`{"service":"a", "xxxx":"yyyy"}`,
		`{"service":"b", "k8s_pod":"sq-toloka-loader-1788964-dryrun-58hmw", "yyyy":"xxxx"}`,
	}

	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	setup.Bulk(s.T(), env.IngestorBulkAddr(), origDocs)
	env.WaitIdle()

	searchDoc := func(query string, expectedService string) {
		resp := setup.SearchHTTP(s.T(), env.IngestorSearchAddr(), &seqproxyapi.SearchRequest{
			Query: &seqproxyapi.SearchQuery{
				Query:   query,
				From:    timestamppb.New(time.Now().Add(-time.Hour * 720)),
				To:      timestamppb.New(time.Now().Add(time.Hour * 720)),
				Explain: false,
			},
			Size:      10,
			Offset:    0,
			WithTotal: true,
		})

		r := require.New(s.T())
		r.Equal(int64(1), resp.Total)
		r.Equal(1, len(resp.Docs))

		type Doc struct {
			Service string `json:"service"`
		}
		doc := Doc{}
		r.NoError(json.Unmarshal(resp.Docs[0].Data, &doc))
		r.Equal(expectedService, doc.Service)
	}

	searchDoc("service:a", "a")
	searchDoc("k8s_pod:sq*", "b")
}

func (s *IntegrationTestSuite) TestSearchNothing() {
	origDocs := []string{
		`{"service":"a", "xxxx":"yyyy"}`,
		`{"k8s_pod":"sq-toloka-loader-1788964-dryrun-58hmw", "yyyy":"xxxx"}`,
	}
	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	setup.Bulk(s.T(), env.IngestorBulkAddr(), origDocs)

	qpr, _, err := env.Search(`k8s_pod:NO`, 1000, setup.NoFetch())
	assert.NoError(s.T(), err, "should be no errors")
	assert.Len(s.T(), qpr.IDs, 0, "wrong doc count")
	assert.Equal(s.T(), uint64(0), qpr.Total, "wrong doc count")
}

func (s *IntegrationTestSuite) TestSearchSequence() {
	docTemplate := `{"service":"a","time":"%s"}`
	bulks := 16
	bulkSize := 1024

	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	// append some info
	for i := 0; i < bulks; i++ {
		origDocs := []string{}
		now := time.Now()
		for j := 0; j < bulkSize; j++ {
			ts := now.Add(time.Duration(rand.Uint64()%5) * time.Millisecond)
			origDocs = append(origDocs, fmt.Sprintf(docTemplate, ts.Format(consts.ESTimeFormat)))
		}

		setup.Bulk(s.T(), env.IngestorBulkAddr(), origDocs)
	}
	env.WaitIdle()

	for _, o := range []seq.DocsOrder{seq.DocsOrderAsc, seq.DocsOrderDesc} {
		for _, withTotal := range []bool{true, false} {
			qpr, _, err := env.Search(`service:a`, math.MaxInt32, setup.NoFetch(), setup.WithTotal(withTotal), setup.WithOrder(o))
			assert.NoError(s.T(), err, "should be no errors")
			assert.Len(s.T(), qpr.IDs, bulks*bulkSize, "wrong doc count")
			assert.Equal(s.T(), getTotal(bulks*bulkSize, withTotal), qpr.Total, "wrong doc count")

			if o.IsReverse() {
				x := seq.ID{MID: 0, RID: 0}
				for _, idSource := range qpr.IDs {
					if idSource.ID.MID < x.MID {
						assert.FailNow(s.T(), "wrong sequence")
					}
					x = idSource.ID
				}
			} else {
				x := seq.ID{MID: math.MaxUint64, RID: math.MaxUint64}
				for _, idSource := range qpr.IDs {
					if idSource.ID.MID > x.MID {
						assert.FailNow(s.T(), "wrong sequence")
					}
					x = idSource.ID
				}
			}
		}
	}
}

func (s *IntegrationTestSuite) TestSearchMany() {
	const NetN = 256 * 1024
	n := int(math.Floor(NetN * 1.2))

	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	// append some info
	origDocs := []string{}
	for i := 0; i < n; i++ {
		origDocs = append(origDocs, fmt.Sprintf(`{"service":"a", "xxxx":"%d"}`, i))
	}

	setup.Bulk(s.T(), env.IngestorBulkAddr(), origDocs)
	env.WaitIdle()

	for _, withTotal := range []bool{true, false} {
		qpr, _, err := env.Search(`service:a`, 10, setup.NoFetch(), setup.WithTotal(withTotal))
		assert.NoError(s.T(), err, "should be no errors")
		assert.Equal(s.T(), getTotal(n, withTotal), qpr.Total, "wrong doc count")
	}
}

func largeString(ln int) string {
	str := []byte{'a'}
	for x := 0; x < ln; x++ {
		str = append(str, str...)
	}
	str = str[:len(str)-64]
	return string(str)
}

// getBulkIterationsNum gets min number of bulk iterations to cover (by round robin balancing) all store and ingector instances
func getBulkIterationsNum(e *setup.TestingEnv) int {
	r := len(e.ColdStores)
	if r < len(e.HotStores) {
		r = len(e.HotStores)
	}
	return r * len(e.Ingestors)
}

func (s *IntegrationTestSuite) envWithDummyDocs(n int) (*setup.TestingEnv, []string) {
	env := setup.NewTestingEnv(s.Config)

	str := largeString(20)
	bulksNum := getBulkIterationsNum(env)
	allDocsNum := 2 * n * bulksNum
	origDocs := make([]string, 0, allDocsNum)
	docsBulk := make([]string, 2*n)

	getNextTs := getAutoTsGenerator(time.Now(), -time.Nanosecond)

	for i := 0; i < bulksNum; i++ {

		for i := 0; i < n; i++ {
			docsBulk[2*i] = fmt.Sprintf(`{"service":"a", "xxxx":"%d", "ts":%q}`, i, getNextTs())
			docsBulk[2*i+1] = fmt.Sprintf(`{"service":"a", "xxxx":%q, "time":%q}`, str, getNextTs())
		}
		setup.Bulk(s.T(), env.IngestorBulkAddr(), docsBulk)
		origDocs = append(origDocs, docsBulk...)
	}
	return env, origDocs
}

func (s *IntegrationTestSuite) TestFetch() {
	env, origDocs := s.envWithDummyDocs(16)
	env.WaitIdle()
	for _, withTotal := range []bool{true, false} {
		qpr, _, err := env.Search(`service:a`, 10, setup.WithTotal(withTotal))
		assert.NoError(s.T(), err, "should be no errors")
		assert.Equal(s.T(), getTotal(len(origDocs), withTotal), qpr.Total, "wrong doc count")
	}

	env.SealAll()
	env.StopAll()

	time.Sleep(time.Millisecond * 100)

	env = setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	size := 10

	for _, o := range []seq.DocsOrder{seq.DocsOrderAsc, seq.DocsOrderDesc} {
		copyDocs := copySlice(origDocs)
		if o.IsReverse() {
			slices.Reverse(copyDocs)
		}

		for _, withTotal := range []bool{true, false} {
			qpr, docs, err := env.Search(`service:a`, size, setup.WithTotal(withTotal), setup.WithOrder(o))

			assert.NoError(s.T(), err, "should be no errors")
			assert.Equal(s.T(), size, len(docs))
			assert.Equal(s.T(), getTotal(len(origDocs), withTotal), qpr.Total, "wrong doc count")

			for i, doc := range docs {
				assert.Equal(s.T(), copyDocs[i], string(doc), "wrong doc content")
			}
		}
	}
}

func (s *IntegrationTestSuite) TestFetchNotFound() {
	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	now := time.Now()
	nowNext := now.Add(time.Millisecond * 10)

	for i := 0; i < getBulkIterationsNum(env); i++ {
		// append some info
		origDocs := []string{
			fmt.Sprintf(`{"service":"a", "time":%q}`, now.Format(time.RFC3339Nano)),
			fmt.Sprintf(`{"service":"b", "time":%q}`, nowNext.Format(time.RFC3339Nano)),
		}
		setup.Bulk(s.T(), env.IngestorBulkAddr(), origDocs)
	}

	env.WaitIdle()
	env.SealAll()
	doc := env.Ingestor().SearchIngestor.Document(context.Background(), seq.NewID(now, 0), search.FetchFieldsFilter{})
	assert.Empty(s.T(), doc)
}

func (s *IntegrationTestSuite) TestMulti() {
	// ingest
	getNextTs := getAutoTsGenerator(time.Now(), -time.Nanosecond)
	origDocs := []string{
		fmt.Sprintf(`{"service":"b1", "k8s_pod":"pod1", "yyyy":"xxxx1", "ts":%q}`, getNextTs()),
		fmt.Sprintf(`{"service":"b2", "k8s_pod":"pod2", "yyyy":"xxxx2", "ts":%q}`, getNextTs()),
		fmt.Sprintf(`{"service":"b3", "k8s_pod":"pod3", "yyyy":"xxxx3", "ts":%q}`, getNextTs()),
		fmt.Sprintf(`{"service":"b4", "k8s_pod":"pod4", "yyyy":"xxxx4", "ts":%q}`, getNextTs()),
	}

	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()
	setup.Bulk(s.T(), env.IngestorBulkAddr(), origDocs)
	env.WaitIdle()

	// search
	qpr, _, err := env.Search(`service:*`, 10)
	assert.NoError(s.T(), err, "should be no errors")
	assert.Equal(s.T(), uint64(len(origDocs)), qpr.Total, "wrong doc count")
	assert.Equal(s.T(), len(origDocs), len(qpr.IDs), "wrong doc count")

	idsToFetch := collectIDs(qpr)
	fetchedDocs := setup.FetchHTTP(s.T(), env.IngestorFetchAddr(), idsToFetch)

	for i, item := range fetchedDocs {
		assert.Equal(s.T(), item, fetchedDocs[i])
	}
}

func collectIDs(qpr *seq.QPR) []string {
	ids := make([]string, 0, len(qpr.IDs))
	for _, id := range qpr.IDs {
		ids = append(ids, id.ID.String())
	}
	return ids
}

func (s *IntegrationTestSuite) TestSearchNot() {
	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	n := 777
	bulksNum := getBulkIterationsNum(env)
	allDocsNum := 2 * n * bulksNum

	for j := 0; j < bulksNum; j++ {
		origDocs := []string{}
		for i := 0; i < n; i++ {
			origDocs = append(
				origDocs,
				fmt.Sprintf(`{"service":"a", "xxxx":"%d"}`, i),
				fmt.Sprintf(`{"service":"x", "xxxx":"%d"}`, i),
			)
		}
		setup.Bulk(s.T(), env.IngestorBulkAddr(), origDocs)
	}

	env.WaitIdle()

	for _, withTotal := range []bool{true, false} {
		qpr, _, err := env.Search(`NOT service:b`, 10, setup.NoFetch(), setup.WithTotal(withTotal))
		assert.NoError(s.T(), err, "should be no errors")
		assert.Equal(s.T(), getTotal(2*n*bulksNum, withTotal), qpr.Total, "wrong doc count")

		qpr, _, err = env.Search(`NOT service:x`, 10, setup.NoFetch(), setup.WithTotal(withTotal))
		assert.NoError(s.T(), err, "should be no errors")
		assert.Equal(s.T(), getTotal(n*bulksNum, withTotal), qpr.Total, "wrong doc count")

		qpr, _, err = env.Search(`NOT service:a AND NOT service:x`, 10, setup.NoFetch(), setup.WithTotal(withTotal))
		assert.NoError(s.T(), err, "should be no errors")
		assert.Equal(s.T(), 0, int(qpr.Total), "wrong doc count")

		qpr, _, err = env.Search(`NOT _exists_:service`, 10, setup.NoFetch(), setup.WithTotal(withTotal))
		assert.NoError(s.T(), err, "should be no errors")
		assert.Equal(s.T(), 0, int(qpr.Total), "wrong doc count")

		qpr, _, err = env.Search(`NOT _exists_:k8s_pod`, 10, setup.NoFetch(), setup.WithTotal(withTotal))
		assert.NoError(s.T(), err, "should be no errors")
		assert.Equal(s.T(), getTotal(allDocsNum, withTotal), qpr.Total, "wrong doc count")

		qpr, _, err = env.Search(`NOT _exists_:k8s_pod`, -1, setup.NoFetch(), setup.WithTotal(withTotal))
		assert.ErrorIs(s.T(), err, consts.ErrInvalidArgument)
		assert.Nil(s.T(), qpr)

		qpr, _, err = env.Search(`NOT _exists_:k8s_pod`, 1, setup.WithOffset(-1),
			setup.NoFetch(), setup.WithTotal(withTotal))
		assert.ErrorIs(s.T(), err, consts.ErrInvalidArgument)
		assert.Nil(s.T(), qpr)
	}

	env.SealAll()

	for _, withTotal := range []bool{true, false} {

		qpr, _, err := env.Search(`NOT service:x`, 10, setup.NoFetch(), setup.WithTotal(withTotal))
		assert.NoError(s.T(), err, "should be no errors")
		assert.Equal(s.T(), getTotal(n*bulksNum, withTotal), qpr.Total, "wrong doc count")

		qpr, _, err = env.Search(`NOT service:a AND NOT service:x`, 10, setup.NoFetch(), setup.WithTotal(withTotal))
		assert.NoError(s.T(), err, "should be no errors")
		assert.Equal(s.T(), 0, int(qpr.Total), "wrong doc count")

		qpr, _, err = env.Search(`NOT _exists_:service`, 10, setup.NoFetch(), setup.WithTotal(withTotal))
		assert.NoError(s.T(), err, "should be no errors")
		assert.Equal(s.T(), 0, int(qpr.Total), "wrong doc count")

		qpr, _, err = env.Search(`NOT _exists_:k8s_pod`, 10, setup.NoFetch(), setup.WithTotal(withTotal))
		assert.NoError(s.T(), err, "should be no errors")
		assert.Equal(s.T(), getTotal(allDocsNum, withTotal), qpr.Total, "wrong doc count")
	}
}

func (s *IntegrationTestSuite) TestSearchPattern() {
	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	n := 10000

	bulksNum := getBulkIterationsNum(env)
	allDocsNum := n * bulksNum

	for j := 0; j < bulksNum; j++ {
		// append some info
		origDocs := []string{}
		for i := 0; i < n; i++ {
			origDocs = append(origDocs, fmt.Sprintf(`{"service":"x%d"}`, i))
		}
		setup.Bulk(s.T(), env.IngestorBulkAddr(), origDocs)
	}
	env.WaitIdle()

	for _, withTotal := range []bool{true, false} {
		qpr, _, err := env.Search(`service:x*`, 10, setup.NoFetch(), setup.WithTotal(withTotal))
		assert.NoError(s.T(), err, "should be no errors")
		assert.Equal(s.T(), getTotal(allDocsNum, withTotal), qpr.Total, "wrong doc count")
	}

	env.SealAll()

	for _, withTotal := range []bool{true, false} {
		qpr, _, err := env.Search(`service:x*`, 10, setup.WithTotal(withTotal))
		assert.NoError(s.T(), err, "should be no errors")
		assert.Equal(s.T(), getTotal(allDocsNum, withTotal), qpr.Total, "wrong doc count")
	}
}

func (s *IntegrationTestSuite) TestSearchSimple() {
	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	n := 100
	bulksNum := getBulkIterationsNum(env)

	tokens := make([]string, n)
	tokens[0] = "1"
	for i := 1; i < n; i++ {
		tokens[i] = "1" + strconv.Itoa(i) // prefixed with "1"
	}

	for j := 0; j < bulksNum; j++ {
		// append some info
		origDocs := []string{}
		for i, token := range tokens {
			origDocs = append(origDocs, fmt.Sprintf(`{"service":"x%d", "message":%q}`, i, token))
		}
		setup.Bulk(s.T(), env.IngestorBulkAddr(), origDocs)
	}
	env.WaitIdle()

	for _, token := range tokens {
		qpr, _, err := env.Search("message:"+token, 10, setup.NoFetch(), setup.WithTotal(true))
		assert.NoError(s.T(), err, "should be no errors")
		assert.Equal(s.T(), bulksNum, int(qpr.Total), "wrong doc count for token "+token)
	}

	env.SealAll()

	for _, token := range tokens {
		qpr, _, err := env.Search("message:"+token, 10, setup.NoFetch(), setup.WithTotal(true))
		assert.NoError(s.T(), err, "should be no errors")
		assert.Equal(s.T(), bulksNum, int(qpr.Total), "wrong doc count for token "+token)
	}
}

func (s *IntegrationTestSuite) TestManySearchRequests() {
	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	n := 66

	origDocs := []string{}
	for i := 0; i < n; i++ {
		origDocs = append(origDocs, fmt.Sprintf(`{"service":"x", "xxxx":"%d"}`, i))
	}
	setup.Bulk(s.T(), env.IngestorBulkAddr(), origDocs)
	env.WaitIdle()

	for x := 0; x < 5000; x++ {
		qpr, _, err := env.Search(`service:x`, 10, setup.NoFetch())
		assert.NoError(s.T(), err, "should be no errors")
		assert.Equal(s.T(), uint64(n), qpr.Total, "wrong doc count")
	}
}

func (s *IntegrationTestSuite) TestAgg() {
	t := s.T()

	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	n := 777
	bulksNum := getBulkIterationsNum(env)
	allDocsNum := n * bulksNum

	for j := 0; j < bulksNum; j++ {
		origDocs := make([]string, 0, n)
		for i := 0; i < n; i++ {
			origDocs = append(origDocs, fmt.Sprintf(`{"service":"x%d","k8s_pod":"y%d"}`, i%3, i%3))
		}
		setup.Bulk(t, env.IngestorBulkAddr(), origDocs)
	}

	env.WaitIdle()

	r := require.New(t)
	for _, withTotal := range []bool{true, false} {
		qpr, _, err := env.Search(`service:x1`, 10, setup.WithAggQuery("service"), setup.NoFetch(), setup.WithTotal(withTotal))
		r.NoError(err, "should be no errors")
		r.Equal(getTotal(allDocsNum/3, withTotal), qpr.Total, "wrong doc count")
		r.Equal(int64(allDocsNum/3), aggTotal(qpr.Aggs[0], "x1"), "wrong doc count")

		qpr, _, err = env.Search(`service:x*`, 10, setup.WithAggQuery("service"), setup.NoFetch(), setup.WithTotal(withTotal))
		r.NoError(err, "should be no errors")
		r.Equal(getTotal(allDocsNum, withTotal), qpr.Total, "wrong doc count")
		r.Equal(int64(allDocsNum/3), aggTotal(qpr.Aggs[0], "x1"), "wrong doc count")

		aggQ := setup.WithAggQuery(
			"service",
			"k8s_pod",
		)
		qpr, _, err = env.Search(`service:x1`, 10, aggQ, setup.NoFetch(), setup.WithTotal(withTotal))
		r.NoError(err, "should be no errors")
		r.Equal(getTotal(allDocsNum/3, withTotal), qpr.Total, "wrong doc count")
		r.Equal(2, len(qpr.Aggs), "wrong agg count")
		r.Equal(int64(allDocsNum/3), aggTotal(qpr.Aggs[0], "x1"), "wrong doc count")
		r.Equal(int64(allDocsNum/3), aggTotal(qpr.Aggs[1], "y1"), "wrong doc count")

		qpr, _, err = env.Search(`service:x*`, 10, aggQ, setup.NoFetch(), setup.WithTotal(withTotal))
		r.NoError(err, "should be no errors")
		r.Equal(2, len(qpr.Aggs), "wrong agg count")
		r.Equal(getTotal(allDocsNum, withTotal), qpr.Total, "wrong doc count")
		r.Equal(int64(allDocsNum/3), aggTotal(qpr.Aggs[0], "x1"), "wrong doc count")
		r.Equal(int64(allDocsNum/3), aggTotal(qpr.Aggs[1], "y1"), "wrong doc count")
	}

	const (
		bucketNum     = 5
		docsPerBucket = 10
	)
	bulkDataset := func(prefix string, level func(bucket, i int) int) {
		docs := make([]string, 0, bucketNum*docsPerBucket)
		for bucket := range bucketNum {
			service := fmt.Sprintf("%s-%d", prefix, bucket)
			for i := range docsPerBucket {
				docs = append(docs, fmt.Sprintf(`{"service":%q,"level":%d}`, service, level(bucket, i)))
			}
		}

		bulksNum := getBulkIterationsNum(env)
		if bulksNum >= 2 && rand.IntN(2) == 0 {
			bulksNum = 2
		}
		chunks := make([][]string, bulksNum)
		for i, doc := range docs {
			chunks[i%bulksNum] = append(chunks[i%bulksNum], doc)
		}
		for _, chunk := range chunks {
			setup.Bulk(t, env.IngestorBulkAddr(), chunk)
		}
		env.WaitIdle()
	}

	searchAgg := func(prefix string, aggQuery search.AggQuery) seq.AggregatableSamples {
		query := fmt.Sprintf(`service:%s-*`, prefix)
		qpr, _, err := env.Search(query, 1, setup.WithAggQuery(aggQuery), setup.NoFetch())
		require.NoError(t, err)
		require.Len(t, qpr.Aggs, 1)
		require.Nil(t, qpr.Aggs[0].MIDs)
		return qpr.Aggs[0]
	}

	aggregateBuckets := func(agg seq.AggregatableSamples, args seq.AggregateArgs) map[string]seq.AggregationBucket {
		t.Helper()
		result := agg.Aggregate(args)
		require.Len(t, result.Buckets, bucketNum)
		require.Zero(t, result.NotExists)

		buckets := make(map[string]seq.AggregationBucket, bucketNum)
		for _, bucket := range result.Buckets {
			buckets[bucket.Name] = bucket
		}
		return buckets
	}

	requireValues := func(agg seq.AggregatableSamples, fn seq.AggFunc, prefix string, want func(bucket int) float64) {
		t.Helper()
		buckets := aggregateBuckets(agg, seq.AggregateArgs{Func: fn})
		for bucket := range bucketNum {
			name := fmt.Sprintf("%s-%d", prefix, bucket)
			require.Equal(t, want(bucket), buckets[name].Value)
		}
	}

	t.Run("count", func(t *testing.T) {
		prefix := "aggregation-count"
		bulkDataset(prefix, func(bucket, i int) int { return i })

		agg := searchAgg(prefix, search.AggQuery{GroupBy: "service", Func: seq.AggFuncCount})
		requireValues(agg, seq.AggFuncCount, prefix, func(int) float64 { return docsPerBucket })
	})

	t.Run("sum", func(t *testing.T) {
		prefix := "aggregation-sum"
		bulkDataset(prefix, func(bucket, i int) int { return bucket*docsPerBucket + i })

		agg := searchAgg(prefix, search.AggQuery{
			Field:   "level",
			GroupBy: "service",
			Func:    seq.AggFuncSum,
		})
		requireValues(agg, seq.AggFuncSum, prefix, func(bucket int) float64 {
			return float64(bucket*docsPerBucket*docsPerBucket) + 45
		})
	})

	t.Run("min", func(t *testing.T) {
		prefix := "aggregation-min"
		bulkDataset(prefix, func(bucket, i int) int { return bucket*docsPerBucket + i })

		agg := searchAgg(prefix, search.AggQuery{
			Field:   "level",
			GroupBy: "service",
			Func:    seq.AggFuncMin,
		})
		requireValues(agg, seq.AggFuncMin, prefix, func(bucket int) float64 {
			return float64(bucket * docsPerBucket)
		})
	})

	t.Run("max", func(t *testing.T) {
		prefix := "aggregation-max"
		bulkDataset(prefix, func(bucket, i int) int { return bucket*docsPerBucket + i })

		agg := searchAgg(prefix, search.AggQuery{
			Field:   "level",
			GroupBy: "service",
			Func:    seq.AggFuncMax,
		})
		requireValues(agg, seq.AggFuncMax, prefix, func(bucket int) float64 {
			return float64((bucket+1)*docsPerBucket - 1)
		})
	})

	t.Run("avg", func(t *testing.T) {
		prefix := "aggregation-avg"
		bulkDataset(prefix, func(bucket, i int) int { return bucket*docsPerBucket + i })

		agg := searchAgg(prefix, search.AggQuery{
			Field:   "level",
			GroupBy: "service",
			Func:    seq.AggFuncAvg,
		})
		requireValues(agg, seq.AggFuncAvg, prefix, func(bucket int) float64 {
			return float64(bucket*docsPerBucket) + 4.5
		})
	})

	t.Run("quantile", func(t *testing.T) {
		prefix := "aggregation-quantile"
		bulkDataset(prefix, func(bucket, i int) int { return bucket*docsPerBucket + i })

		agg := searchAgg(prefix, search.AggQuery{
			Field:     "level",
			GroupBy:   "service",
			Func:      seq.AggFuncQuantile,
			Quantiles: []float64{0.5},
		})
		buckets := aggregateBuckets(agg, seq.AggregateArgs{
			Func:      seq.AggFuncQuantile,
			Quantiles: []float64{0.5},
		})
		for bucket := range bucketNum {
			name := fmt.Sprintf("%s-%d", prefix, bucket)
			require.Equal(t, float64(bucket*docsPerBucket+5), buckets[name].Value)
			require.Equal(t, []float64{float64(bucket*docsPerBucket + 5)}, buckets[name].Quantiles)
		}
	})

	t.Run("unique", func(t *testing.T) {
		prefix := "aggregation-unique"
		bulkDataset(prefix, func(bucket, i int) int { return i % bucketNum })

		agg := searchAgg(prefix, search.AggQuery{GroupBy: "level", Func: seq.AggFuncUnique})
		buckets := aggregateBuckets(agg, seq.AggregateArgs{Func: seq.AggFuncUnique})
		for bucket := range bucketNum {
			name := strconv.Itoa(bucket)
			require.Contains(t, buckets, name)
			require.Zero(t, buckets[name].Value)
		}
	})

	t.Run("unique_count", func(t *testing.T) {
		prefix := "aggregation-unique-count"
		bulkDataset(prefix, func(bucket, i int) int { return i % bucketNum })

		agg := searchAgg(prefix, search.AggQuery{
			Field:   "level",
			GroupBy: "service",
			Func:    seq.AggFuncUniqueCount,
		})
		requireValues(agg, seq.AggFuncUniqueCount, prefix, func(int) float64 { return bucketNum })
		require.NotEmpty(t, agg.Values[0].ValuesPoolSlice())
	})

	env.SealAll()

	for _, withTotal := range []bool{true, false} {
		qpr, _, err := env.Search(`service:x1`, 10, setup.WithAggQuery("service"), setup.NoFetch(), setup.WithTotal(withTotal))
		r.NoError(err, "should be no errors")
		r.Equal(getTotal(allDocsNum/3, withTotal), qpr.Total, "wrong doc count")
		r.Equal(int64(allDocsNum/3), aggTotal(qpr.Aggs[0], "x1"), "wrong doc count")

		qpr, _, err = env.Search(`service:x*`, 10, setup.WithAggQuery("service"), setup.NoFetch(), setup.WithTotal(withTotal))
		r.NoError(err, "should be no errors")
		r.Equal(getTotal(allDocsNum, withTotal), qpr.Total, "wrong doc count")
		r.Equal(int64(allDocsNum/3), aggTotal(qpr.Aggs[0], "x1"), "wrong doc count")

		aggQ := setup.WithAggQuery(
			"service",
			"k8s_pod",
		)
		qpr, _, err = env.Search(`service:x1`, 10, aggQ, setup.NoFetch(), setup.WithTotal(withTotal))
		r.NoError(err, "should be no errors")
		r.Equal(getTotal(allDocsNum/3, withTotal), qpr.Total, "wrong doc count")
		r.Equal(2, len(qpr.Aggs), "wrong agg count")
		r.Equal(int64(allDocsNum/3), aggTotal(qpr.Aggs[0], "x1"), "wrong doc count")
		r.Equal(int64(allDocsNum/3), aggTotal(qpr.Aggs[1], "y1"), "wrong doc count")

		qpr, _, err = env.Search(`service:x*`, 10, aggQ, setup.NoFetch(), setup.WithTotal(withTotal))
		r.NoError(err, "should be no errors")
		r.Equal(2, len(qpr.Aggs), "wrong agg count")
		r.Equal(getTotal(allDocsNum, withTotal), qpr.Total, "wrong doc count")
		r.Equal(int64(allDocsNum/3), aggTotal(qpr.Aggs[0], "x1"), "wrong doc count")
		r.Equal(int64(allDocsNum/3), aggTotal(qpr.Aggs[1], "y1"), "wrong doc count")
	}
}

func (s *IntegrationTestSuite) TestMultiFieldAggregation() {
	t := s.T()
	r := require.New(t)

	cfg := *s.Config
	cfg.Mapping = map[string]seq.MappingTypes{
		"source":       seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"service":      seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"v":            seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"rps":          seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"request_took": seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
	}
	env := setup.NewTestingEnv(&cfg)
	defer env.StopAll()

	bin0 := time.Now().UTC().Truncate(30 * time.Second).Add(-time.Minute)
	bin1 := bin0.Add(30 * time.Second)
	docs := []string{
		fmt.Sprintf(`{"ts":%q,"source":"multi","service":"mf-a","v":1,"rps":10,"request_took":100}`, bin0.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"source":"multi","service":"mf-a","v":5,"rps":30,"request_took":300}`, bin0.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"source":"multi","service":"mf-a"}`, bin0.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"source":"multi","service":"mf-b","v":7,"rps":20,"request_took":200}`, bin0.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"source":"multi","service":"mf-b","v":3,"rps":40,"request_took":400}`, bin1.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"source":"multi","service":"mf-c","v":9}`, bin1.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"source":"multi","v":2,"rps":20,"request_took":500}`, bin0.Format(time.RFC3339Nano)),
	}

	bulksNum := getBulkIterationsNum(env)
	chunks := make([][]string, bulksNum)
	for i, doc := range docs {
		chunks[i%bulksNum] = append(chunks[i%bulksNum], doc)
	}
	for _, chunk := range chunks {
		setup.Bulk(t, env.IngestorBulkAddr(), chunk)
	}
	env.WaitIdle()

	query := &seqproxyapi.SearchQuery{
		Query: "source:multi",
		From:  timestamppb.New(bin0.Add(-time.Minute)),
		To:    timestamppb.New(bin1.Add(time.Minute)),
	}
	interval := "30s"
	aggs := []*seqproxyapi.AggQuery{
		{
			GroupBy: "service",
			Fields: []*seqproxyapi.AggField{
				{Field: "v", Func: seqproxyapi.AggFunc_AGG_FUNC_MIN},
				{Field: "v", Func: seqproxyapi.AggFunc_AGG_FUNC_MAX},
				{Field: "request_took", Func: seqproxyapi.AggFunc_AGG_FUNC_AVG},
				{Field: "rps", Func: seqproxyapi.AggFunc_AGG_FUNC_UNIQUE_COUNT},
				{Func: seqproxyapi.AggFunc_AGG_FUNC_COUNT},
			},
		},
		{
			GroupBy:  "service",
			Interval: &interval,
			Fields: []*seqproxyapi.AggField{
				{Field: "v", Func: seqproxyapi.AggFunc_AGG_FUNC_MAX},
				{Func: seqproxyapi.AggFunc_AGG_FUNC_COUNT},
			},
		},
	}

	type expectedValue struct {
		value     float64
		notExists int64
	}
	value := func(value float64, notExists int64) expectedValue {
		return expectedValue{value: value, notExists: notExists}
	}
	type expectedBucket struct {
		name   string
		ts     time.Time
		values []expectedValue
	}
	bucket := func(name string, ts time.Time, values ...expectedValue) expectedBucket {
		return expectedBucket{name: name, ts: ts, values: values}
	}
	type expectedAggregation struct {
		notExists int64
		buckets   []expectedBucket
	}
	newExpectedAggregation := func(notExists int64, buckets ...expectedBucket) expectedAggregation {
		return expectedAggregation{notExists: notExists, buckets: buckets}
	}
	initialBasic := newExpectedAggregation(
		1,
		bucket("mf-a", time.Time{}, value(1, 1), value(5, 1), value(200, 1), value(2, 1), value(3, 0)),
		bucket("mf-b", time.Time{}, value(3, 0), value(7, 0), value(300, 0), value(2, 0), value(2, 0)),
		bucket("mf-c", time.Time{}, value(9, 0), value(9, 0), value(math.NaN(), 1), value(math.NaN(), 1), value(1, 0)),
	)
	initialInterval := newExpectedAggregation(
		1,
		bucket("mf-b", bin1, value(3, 0), value(1, 0)),
		bucket("mf-c", bin1, value(9, 0), value(1, 0)),
		bucket("mf-a", bin0, value(5, 0), value(3, 0)),
		bucket("mf-b", bin0, value(7, 0), value(1, 0)),
	)
	finalBasic := newExpectedAggregation(
		1,
		bucket("mf-a", time.Time{}, value(1, 1), value(5, 1), value(200, 1), value(2, 1), value(3, 0)),
		bucket("mf-b", time.Time{}, value(3, 0), value(11, 0), value(400, 0), value(3, 0), value(3, 0)),
		bucket("mf-c", time.Time{}, value(9, 0), value(9, 0), value(math.NaN(), 1), value(math.NaN(), 1), value(1, 0)),
	)
	finalInterval := newExpectedAggregation(
		1,
		bucket("mf-b", bin1, value(11, 0), value(2, 0)),
		bucket("mf-c", bin1, value(9, 0), value(1, 0)),
		bucket("mf-a", bin0, value(5, 0), value(3, 0)),
		bucket("mf-b", bin0, value(7, 0), value(1, 0)),
	)

	requireValues := func(actual []*seqproxyapi.Aggregation_Value, bucketName string, expected []expectedValue) {
		r.Len(actual, len(expected))
		for i, want := range expected {
			if math.IsNaN(want.value) {
				r.True(math.IsNaN(actual[i].Value))
			} else {
				r.Equal(want.value, actual[i].Value)
			}
			r.Equalf(want.notExists, actual[i].NotExists, "bucket %s value %d", bucketName, i)
		}
	}
	requireAggregation := func(actual *seqproxyapi.Aggregation, expected expectedAggregation) {
		r.Equal(expected.notExists, actual.NotExists)
		r.Len(actual.Buckets, len(expected.buckets))
		for i, want := range expected.buckets {
			r.Equal(want.name, actual.Buckets[i].Key)
			if want.ts.IsZero() {
				r.Nil(actual.Buckets[i].Ts)
			} else {
				r.True(want.ts.Equal(actual.Buckets[i].Ts.AsTime()))
			}
			requireValues(actual.Buckets[i].Values, want.name, want.values)
		}
	}

	conn, err := grpc.NewClient(
		env.Ingestor().Config.API.GatewayAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	r.NoError(err)
	t.Cleanup(func() { _ = conn.Close() })
	client := seqproxyapi.NewSeqProxyApiClient(conn)
	ctx := t.Context()

	checkSearch := func(expected []expectedAggregation, total int64) {
		aggResp, err := client.GetAggregation(ctx, &seqproxyapi.GetAggregationRequest{
			Query: query,
			Aggs:  aggs,
		})
		r.NoError(err)
		r.Equal(seqproxyapi.ErrorCode_ERROR_CODE_NO, aggResp.Error.Code)
		r.Len(aggResp.Aggs, len(expected))
		for i, want := range expected {
			requireAggregation(aggResp.Aggs[i], want)
		}

		searchResp, err := client.ComplexSearch(ctx, &seqproxyapi.ComplexSearchRequest{
			Query:     query,
			Aggs:      aggs,
			WithTotal: true,
		})
		r.NoError(err)
		r.Equal(seqproxyapi.ErrorCode_ERROR_CODE_NO, searchResp.Error.Code)
		r.Equal(total, searchResp.Total)
		r.Empty(searchResp.Docs)
		r.Len(searchResp.Aggs, len(expected))
		for i, want := range expected {
			requireAggregation(searchResp.Aggs[i], want)
		}
	}

	checkSearch([]expectedAggregation{initialBasic, initialInterval}, 7)
	env.SealAll()
	checkSearch([]expectedAggregation{initialBasic, initialInterval}, 7)

	extraDoc := fmt.Sprintf(
		`{"ts":%q,"source":"multi","service":"mf-b","v":11,"rps":60,"request_took":600}`,
		bin1.Format(time.RFC3339Nano),
	)
	setup.Bulk(t, env.IngestorBulkAddr(), []string{extraDoc})
	env.WaitIdle()
	checkSearch([]expectedAggregation{finalBasic, finalInterval}, 8)

	asyncReq := &seqproxyapi.StartAsyncSearchRequest{
		Retention: durationpb.New(5 * time.Minute),
		Query:     query,
		Aggs:      aggs,
	}
	asyncResp, err := client.StartAsyncSearch(ctx, asyncReq)
	r.NoError(err)
	r.NotEmpty(asyncResp.SearchId)

	fetchReq := &seqproxyapi.FetchAsyncSearchResultRequest{SearchId: asyncResp.SearchId}
	r.Eventually(func() bool {
		fetchResp, err := client.FetchAsyncSearchResult(ctx, fetchReq)
		r.NoError(err)
		return fetchResp.Status == seqproxyapi.AsyncSearchStatus_AsyncSearchStatusDone
	}, 10*time.Second, 50*time.Millisecond)

	fetchResp, err := client.FetchAsyncSearchResult(ctx, fetchReq)
	r.NoError(err)
	r.Equal(seqproxyapi.AsyncSearchStatus_AsyncSearchStatusDone, fetchResp.Status)
	r.True(proto.Equal(asyncReq, fetchResp.Request))
	r.Equal(float64(1), fetchResp.Progress)
	requireAggregation(fetchResp.Response.Aggs[0], finalBasic)
	requireAggregation(fetchResp.Response.Aggs[1], finalInterval)
}

func (s *IntegrationTestSuite) TestAggLimit() {
	t := s.T()

	cfg := *s.Config
	cfg.Mapping = map[string]seq.MappingTypes{
		"service":      seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"request_size": seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"request_took": seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
	}
	env := setup.NewTestingEnv(&cfg)
	defer env.StopAll()

	const (
		serviceNum  = 100
		docsNum     = 1000
		timeBinsNum = 2
		limit       = 10
	)
	prefix := "topk-agg"
	baseTime := time.Now().Truncate(30 * time.Second)
	timeBins := []time.Time{baseTime, baseTime.Add(30 * time.Second)}
	serviceName := func(idx int) string {
		return fmt.Sprintf("%s-%03d", prefix, idx)
	}
	orderName := func(order seq.AggOrder) string {
		if order == seq.AggOrderAsc {
			return "asc"
		}
		return "desc"
	}

	seed := time.Now().UnixNano()
	rng := rand.New(rand.NewPCG(uint64(seed), uint64(seed)))
	type testDoc struct {
		service     string
		requestSize int
		requestTook int
		timeBin     time.Time
	}
	docs := make([]testDoc, 0, docsNum)
	for i := range docsNum {
		serviceIdx := i
		if i >= serviceNum {
			serviceIdx = rng.IntN(serviceNum)
		}
		requestSize := int(math.Abs(rng.NormFloat64()) * 400)
		requestSize = min(requestSize, 1000)
		docs = append(docs, testDoc{
			service:     serviceName(serviceIdx),
			requestSize: requestSize,
			requestTook: serviceIdx,
			timeBin:     timeBins[i%timeBinsNum],
		})
	}

	jsonDocs := make([]string, len(docs))
	for i, doc := range docs {
		jsonDoc, err := json.Marshal(map[string]any{
			"ts":           doc.timeBin,
			"service":      doc.service,
			"request_size": doc.requestSize,
			"request_took": doc.requestTook,
		})
		require.NoError(t, err)
		jsonDocs[i] = string(jsonDoc)
	}

	bulksNum := getBulkIterationsNum(env)
	chunks := make([][]string, bulksNum)
	for i, doc := range jsonDocs {
		chunks[i%bulksNum] = append(chunks[i%bulksNum], doc)
	}
	for _, chunk := range chunks {
		setup.Bulk(t, env.IngestorBulkAddr(), chunk)
	}
	env.WaitIdle()

	type requestStats struct {
		count  int
		sum    int
		min    int
		max    int
		sizes  map[int]struct{}
		values []int
	}
	statsForDocs := func(docs []testDoc) map[string]*requestStats {
		stats := make(map[string]*requestStats, serviceNum)
		for _, doc := range docs {
			st := stats[doc.service]
			if st == nil {
				st = &requestStats{
					min:   math.MaxInt,
					max:   math.MinInt,
					sizes: make(map[int]struct{}),
				}
				stats[doc.service] = st
			}
			st.count++
			st.sum += doc.requestSize
			st.min = min(st.min, doc.requestSize)
			st.max = max(st.max, doc.requestSize)
			st.sizes[doc.requestSize] = struct{}{}
			st.values = append(st.values, doc.requestSize)
		}
		return stats
	}
	statsByService := statsForDocs(docs)

	quantile := func(values []int) float64 {
		sorted := slices.Clone(values)
		slices.Sort(sorted)
		index := int(float64(len(sorted)-1)*0.5 + 0.5)
		return float64(sorted[index])
	}
	expectedValue := func(st *requestStats, fn seq.AggFunc) float64 {
		switch fn {
		case seq.AggFuncCount:
			return float64(st.count)
		case seq.AggFuncSum:
			return float64(st.sum)
		case seq.AggFuncMin:
			return float64(st.min)
		case seq.AggFuncMax:
			return float64(st.max)
		case seq.AggFuncAvg:
			return float64(st.sum) / float64(st.count)
		case seq.AggFuncQuantile:
			return quantile(st.values)
		case seq.AggFuncUniqueCount:
			return float64(len(st.sizes))
		default:
			panic(fmt.Sprintf("unexpected aggregation function: %s", fn))
		}
	}
	expectedBuckets := func(stats map[string]*requestStats, fn seq.AggFunc, order seq.AggOrder) []seq.AggregationBucket {
		buckets := make([]seq.AggregationBucket, 0, len(stats))
		for service, st := range stats {
			value := expectedValue(st, fn)
			bucket := seq.AggregationBucket{
				Name:  service,
				Value: value,
			}
			if fn == seq.AggFuncQuantile {
				bucket.Quantiles = []float64{value}
			}
			buckets = append(buckets, bucket)
		}
		slices.SortFunc(buckets, func(left, right seq.AggregationBucket) int {
			valueOrder := cmp.Compare(left.Value, right.Value)
			if order == seq.AggOrderDesc {
				valueOrder = -valueOrder
			}
			return cmp.Or(valueOrder, cmp.Compare(left.Name, right.Name))
		})
		return buckets[:limit]
	}

	requireLimit := func(aggQuery search.AggQuery, aggregateArgs seq.AggregateArgs, expected []seq.AggregationBucket, wantRows int) {
		qpr, _, err := env.Search(fmt.Sprintf("service:%s-*", prefix), 1, setup.WithAggQuery(aggQuery), setup.NoFetch())
		require.NoError(t, err)
		require.Len(t, qpr.Aggs, 1)
		require.Equal(t, wantRows, qpr.Aggs[0].Count())
		result := qpr.Aggs[0].Aggregate(aggregateArgs)
		require.Equal(t, expected, result.Buckets)
		require.Zero(t, result.NotExists)
	}

	tests := []seq.AggFunc{
		seq.AggFuncCount,
		seq.AggFuncSum,
		seq.AggFuncMin,
		seq.AggFuncMax,
		seq.AggFuncAvg,
		seq.AggFuncQuantile,
		seq.AggFuncUniqueCount,
	}
	for _, order := range []seq.AggOrder{seq.AggOrderDesc, seq.AggOrderAsc} {
		for _, fn := range tests {
			t.Run(fmt.Sprintf("%s_%s", fn, orderName(order)), func(t *testing.T) {
				aggQuery := search.AggQuery{
					GroupBy:   "service",
					Func:      fn,
					Quantiles: []float64{0.5},
					Limit:     limit,
					Order:     order,
				}
				if fn != seq.AggFuncCount {
					aggQuery.Field = "request_size"
				}
				aggregateArgs := seq.AggregateArgs{
					Func:      fn,
					Quantiles: []float64{0.5},
					Limit: seq.AggLimit{
						Limit: limit,
						Order: order,
					},
				}
				requireLimit(aggQuery, aggregateArgs, expectedBuckets(statsByService, fn, order), limit)
			})
		}
	}

	for _, order := range []seq.AggOrder{seq.AggOrderDesc, seq.AggOrderAsc} {
		t.Run(fmt.Sprintf("timeseries_max_%s", orderName(order)), func(t *testing.T) {
			expected := make([]seq.AggregationBucket, 0, limit*timeBinsNum)
			for _, timeBin := range timeBins {
				binDocs := make([]testDoc, 0, docsNum/timeBinsNum)
				for _, doc := range docs {
					if doc.timeBin == timeBin {
						binDocs = append(binDocs, doc)
					}
				}
				for _, bucket := range expectedBuckets(statsForDocs(binDocs), seq.AggFuncMax, order) {
					bucket.MID = seq.TimeToMID(timeBin)
					expected = append(expected, bucket)
				}
			}

			aggQuery := search.AggQuery{
				Field:    "request_size",
				GroupBy:  "service",
				Func:     seq.AggFuncMax,
				Interval: seq.DurationToMID(30 * time.Second),
				Limit:    limit,
				Order:    order,
			}
			aggregateArgs := seq.AggregateArgs{
				Func:                 seq.AggFuncMax,
				SkipWithoutTimestamp: true,
				Limit: seq.AggLimit{
					Limit: limit,
					Order: order,
				},
			}
			requireLimit(aggQuery, aggregateArgs, expected, limit*timeBinsNum)
		})
	}

	requireMultiFieldLimit := func(t *testing.T) {
		expected := make([]seq.AggregationBucket, 0, limit)
		for service := serviceNum - 1; service >= serviceNum-limit; service-- {
			stats := statsByService[serviceName(service)]
			expected = append(expected, seq.AggregationBucket{
				Name: serviceName(service),
				Values: []seq.AggregationBucketValue{
					{Value: expectedValue(stats, seq.AggFuncMax)},
					{Value: float64(service)},
				},
			})
		}

		aggQuery := search.AggQuery{
			GroupBy: "service",
			Limit:   limit,
			Order:   seq.AggOrderDesc,
			OrderBy: 1,
			Fields: []search.AggField{
				{Field: "request_size", Func: seq.AggFuncMax},
				{Field: "request_took", Func: seq.AggFuncMax},
			},
		}
		aggregateArgs := seq.AggregateArgs{
			Fields: seq.FieldsArgs([]seq.AggFieldArg{
				{Field: "request_size", Func: seq.AggFuncMax},
				{Field: "request_took", Func: seq.AggFuncMax},
			}),
			Limit: seq.AggLimit{
				Limit:   limit,
				Order:   seq.AggOrderDesc,
				OrderBy: 1,
			},
		}
		requireLimit(aggQuery, aggregateArgs, expected, limit)
	}

	t.Run("multi_field_max_order_by_second_desc", func(t *testing.T) {
		requireMultiFieldLimit(t)
	})

	env.SealAll()

	for _, order := range []seq.AggOrder{seq.AggOrderDesc, seq.AggOrderAsc} {
		t.Run(fmt.Sprintf("sealed_max_%s", orderName(order)), func(t *testing.T) {
			aggQuery := search.AggQuery{
				Field:   "request_size",
				GroupBy: "service",
				Func:    seq.AggFuncMax,
				Limit:   limit,
				Order:   order,
			}
			aggregateArgs := seq.AggregateArgs{
				Func: seq.AggFuncMax,
				Limit: seq.AggLimit{
					Limit: limit,
					Order: order,
				},
			}
			requireLimit(aggQuery, aggregateArgs, expectedBuckets(statsByService, seq.AggFuncMax, order), limit)
		})
	}

	t.Run("sealed_multi_field_max_order_by_second_desc", func(t *testing.T) {
		requireMultiFieldLimit(t)
	})
}

func (s *IntegrationTestSuite) TestAggZeroRows() {
	t := s.T()

	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	setup.Bulk(t, env.IngestorBulkAddr(), []string{
		`{"service":"present","level":1}`,
	})
	env.WaitIdle()

	aggQueries := []search.AggQuery{
		{GroupBy: "service", Func: seq.AggFuncCount},
		{
			GroupBy:  "service",
			Func:     seq.AggFuncCount,
			Interval: seq.DurationToMID(time.Minute),
		},
		{
			Field:    "level",
			GroupBy:  "service",
			Func:     seq.AggFuncSum,
			Interval: seq.DurationToMID(time.Minute),
		},
		{
			Field:     "level",
			GroupBy:   "service",
			Func:      seq.AggFuncQuantile,
			Quantiles: []float64{0.5},
			Interval:  seq.DurationToMID(time.Minute),
		},
		{
			Field:    "level",
			GroupBy:  "service",
			Func:     seq.AggFuncUniqueCount,
			Interval: seq.DurationToMID(time.Minute),
		},
	}
	options := []setup.SearchOption{setup.NoFetch(), setup.WithTotal(false)}
	for i := range aggQueries {
		options = append(options, setup.WithAggQuery(aggQueries[i]))
	}

	qpr, _, err := env.Search(`service:absent`, 10, options...)
	require.NoError(t, err)
	require.Len(t, qpr.Aggs, len(aggQueries))

	for i := range aggQueries {
		require.Zero(t, qpr.Aggs[i].Count())

		result := qpr.Aggs[i].Aggregate(seq.AggregateArgs{
			Func:      aggQueries[i].Func,
			Quantiles: aggQueries[i].Quantiles,
		})
		require.Empty(t, result.Buckets)
		require.Zero(t, result.NotExists)
	}
}

type aggBinRow struct {
	token     string
	mid       seq.MID
	total     int64
	sum       float64
	min       float64
	max       float64
	samples   []float64
	uniqueIDs []uint32
}

func sortedAggBins(agg seq.AggregatableSamples) []aggBinRow {
	bins := make([]aggBinRow, 0, agg.Count())
	tokens := agg.Tokens[0].NewIter()
	var mids seq.Iter[int64]
	if agg.MIDs != nil {
		mids = agg.MIDs.NewIter()
	}
	rows := agg.Values[0].NewAggBinIter()
	for tokens.Next() {
		mid := seq.MID(consts.DummyMID)
		if mids != nil {
			mids.Next()
			mid = seq.MID(mids.Value())
		}
		rows.Next()
		row := rows.Row()
		bin := aggBinRow{
			token:   string(tokens.Value()),
			mid:     mid,
			total:   row.Total,
			sum:     row.Sum,
			min:     row.Min,
			max:     row.Max,
			samples: append([]float64(nil), row.Quantiles...),
		}
		bin.uniqueIDs = append(bin.uniqueIDs, row.UniqueIDs...)
		bins = append(bins, bin)
	}
	slices.SortFunc(bins, func(a, b aggBinRow) int {
		return a.mid.Time().Compare(b.mid.Time())
	})
	return bins
}

func (s *IntegrationTestSuite) TestTimeseries() {
	t := s.T()

	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	timeBinsCount := 10
	timeBins := []time.Time{time.Now().Truncate(time.Second)}

	// We have [timeBinsCount] intervals and each document will have timestamp
	// that equals to some value in [timeBins].
	//
	// Each [nextBin] documents we are going to advance selected time interval in one position
	// to the right.
	for i := 1; i < timeBinsCount; i++ {
		timeBins = append(timeBins, timeBins[i-1].Add(time.Second*30))
	}

	nextBin := 10
	batchSize := timeBinsCount * nextBin
	bulksNum := getBulkIterationsNum(env)

	bulkDataset := func(service string, level func(i int) int) {
		docs := make([]string, 0, batchSize)
		for i := range batchSize {
			first, err := json.Marshal(map[string]any{
				"ts":      timeBins[i/nextBin],
				"service": service,
				"level":   level(i),
			})
			require.NoError(t, err)

			second, err := json.Marshal(map[string]any{
				"ts":      timeBins[i/nextBin],
				"service": fmt.Sprintf("%s-noise", service),
				"level":   level(i),
			})
			require.NoError(t, err)

			docs = append(docs, string(first), string(second))
		}

		// send multiple bulks so that at least a couple of stores get the bulks
		for chunk := range slices.Chunk(docs, len(docs)/bulksNum) {
			setup.Bulk(t, env.IngestorBulkAddr(), chunk)
		}
		env.WaitIdle()
	}

	t.Run("count", func(t *testing.T) {
		bulkDataset("nginx-count", func(int) int { return 1 })

		qpr, _, err := env.Search(`service:"nginx-count"`, 1024, setup.WithAggQuery(search.AggQuery{
			GroupBy:  "level",
			Func:     seq.AggFuncCount,
			Interval: seq.DurationToMID(30 * time.Second),
		}))
		require.NoError(t, err)

		bins := sortedAggBins(qpr.Aggs[0])
		require.Len(t, bins, timeBinsCount)
		for i := range timeBinsCount {
			require.Equal(t, int64(nextBin), bins[i].total)
		}
	})

	t.Run("min", func(t *testing.T) {
		bulkDataset("nginx-min", func(i int) int { return i })

		qpr, _, err := env.Search(`service:"nginx-min"`, 1024, setup.WithAggQuery(search.AggQuery{
			Field:    "level",
			GroupBy:  "service",
			Func:     seq.AggFuncMin,
			Interval: seq.DurationToMID(30 * time.Second),
		}))
		require.NoError(t, err)

		bins := sortedAggBins(qpr.Aggs[0])
		require.Len(t, bins, timeBinsCount)
		for i := range timeBinsCount {
			require.Equal(t, float64(nextBin*i), bins[i].min)
			require.Equal(t, "nginx-min", bins[i].token)
		}
	})

	t.Run("max", func(t *testing.T) {
		bulkDataset("nginx-max", func(i int) int { return i })

		qpr, _, err := env.Search(`service:"nginx-max"`, 1024, setup.WithAggQuery(search.AggQuery{
			Field:    "level",
			Func:     seq.AggFuncMax,
			Interval: seq.DurationToMID(30 * time.Second),
		}))
		require.NoError(t, err)

		bins := sortedAggBins(qpr.Aggs[0])
		require.Len(t, bins, timeBinsCount)
		for i := range timeBinsCount {
			require.Equal(t, float64(nextBin*(i+1)-1), bins[i].max)
		}
	})

	t.Run("avg", func(t *testing.T) {
		bulkDataset("nginx-avg", func(int) int { return 1 })

		qpr, _, err := env.Search(`service:"nginx-avg"`, 1024, setup.WithAggQuery(search.AggQuery{
			Field:    "level",
			Func:     seq.AggFuncAvg,
			Interval: seq.DurationToMID(30 * time.Second),
		}))
		require.NoError(t, err)

		bins := sortedAggBins(qpr.Aggs[0])
		require.Len(t, bins, timeBinsCount)
		for i := range timeBinsCount {
			require.Equal(t, float64(1), bins[i].sum/float64(bins[i].total))
		}
	})

	t.Run("sum", func(t *testing.T) {
		bulkDataset("nginx-sum", func(int) int { return 1 })

		qpr, _, err := env.Search(`service:"nginx-sum"`, 1024, setup.WithAggQuery(search.AggQuery{
			Field:    "level",
			Func:     seq.AggFuncSum,
			Interval: seq.DurationToMID(30 * time.Second),
		}))
		require.NoError(t, err)

		bins := sortedAggBins(qpr.Aggs[0])
		require.Len(t, bins, timeBinsCount)
		for i := range timeBinsCount {
			require.Equal(t, float64(nextBin), bins[i].sum)
		}
	})

	t.Run("quantile", func(t *testing.T) {
		bulkDataset("nginx-quantile", func(i int) int { return i })

		qpr, _, err := env.Search(`service:"nginx-quantile"`, 1024, setup.WithAggQuery(search.AggQuery{
			Field:     "level",
			Func:      seq.AggFuncQuantile,
			Quantiles: []float64{0.5},
			Interval:  seq.DurationToMID(30 * time.Second),
		}))
		require.NoError(t, err)

		bins := sortedAggBins(qpr.Aggs[0])
		require.Len(t, bins, timeBinsCount)
		for i := range timeBinsCount {
			require.Equal(t, float64(nextBin*i+5), timeBinQuantile(bins[i].samples, 0.5))
		}
	})

	t.Run("unique", func(t *testing.T) {
		bulkDataset("nginx-unique", func(i int) int { return i % nextBin })

		qpr, _, err := env.Search(`service:"nginx-unique"`, 1024, setup.WithAggQuery(search.AggQuery{
			GroupBy: "level",
			Func:    seq.AggFuncUnique,
		}))
		require.NoError(t, err)

		result := qpr.Aggs[0].Aggregate(seq.AggregateArgs{Func: seq.AggFuncUnique})
		require.Len(t, result.Buckets, nextBin)
		for i := range nextBin {
			require.Equal(t, strconv.Itoa(i), result.Buckets[i].Name)
			require.Zero(t, result.Buckets[i].Value)
		}
		require.Zero(t, result.NotExists)
	})

	t.Run("unique_count", func(t *testing.T) {
		bulkDataset("nginx-unique-count", func(i int) int { return i % nextBin })

		qpr, _, err := env.Search(`service:"nginx-unique-count"`, 1024, setup.WithAggQuery(search.AggQuery{
			Field:    "level",
			GroupBy:  "service",
			Func:     seq.AggFuncUniqueCount,
			Interval: seq.DurationToMID(30 * time.Second),
		}))
		require.NoError(t, err)

		bins := sortedAggBins(qpr.Aggs[0])
		require.Len(t, bins, timeBinsCount)
		for i := range timeBinsCount {
			require.Equal(t, "nginx-unique-count", bins[i].token)
			require.Equal(t, int64(nextBin), int64(len(bins[i].uniqueIDs)))
		}

		valuesPool := qpr.Aggs[0].Values[0].ValuesPoolSlice()
		require.NotEmpty(t, valuesPool)
		levelStrings := make(map[string]bool)
		for i := 0; i < nextBin; i++ {
			levelStrings[strconv.Itoa(i)] = true
		}
		for _, val := range valuesPool {
			delete(levelStrings, val)
		}
		require.Empty(t, levelStrings)
	})
}

func timeBinQuantile(values []float64, quantile float64) float64 {
	values = slices.Clone(values)
	slices.Sort(values)
	index := int(float64(len(values)-1)*quantile + 0.5)
	return values[index]
}

func (s *IntegrationTestSuite) TestAggNoTotal() {
	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	size := 4
	parts := 5

	n := 100
	bulksNum := getBulkIterationsNum(env)
	allDocsNum := n * bulksNum
	aggCnt := uint64(allDocsNum / parts)
	tsStep := time.Second
	histInterval := time.Minute
	start := time.Now()
	getNextTs := getAutoTsGenerator(start, -tsStep)

	fromAligned := start.Add(-tsStep * time.Duration(allDocsNum-1)).Truncate(histInterval)
	toAligned := start.Truncate(histInterval)
	histCnt := int(toAligned.Sub(fromAligned)/histInterval) + 1

	for j := 0; j < bulksNum; j++ {
		origDocs := []string{}
		for i := 0; i < n; i++ {
			origDocs = append(origDocs, fmt.Sprintf(`{"service":"x%d", "ts":%q}`, i%parts, getNextTs()))
		}
		setup.Bulk(s.T(), env.IngestorBulkAddr(), origDocs)
	}

	env.WaitIdle()

	searchNoTotal := func(agg string, interval time.Duration) (*seq.QPR, [][]byte, error) {
		options := []setup.SearchOption{setup.WithInterval(interval), setup.NoFetch(), setup.WithTotal(false)}
		if agg != "" {
			options = append(options, setup.WithAggQuery(agg))
		}
		return env.Search(`service:x*`, size, options...)
	}

	searchWithTotal := func(agg string, interval time.Duration) (*seq.QPR, [][]byte, error) {
		options := []setup.SearchOption{setup.WithInterval(interval), setup.NoFetch()}
		if agg != "" {
			options = append(options, setup.WithAggQuery(agg))
		}
		return env.Search(`service:x*`, size, options...)
	}

	test := func(t *testing.T) {
		// search
		qpr, _, err := searchWithTotal("", 0)
		require.NoError(t, err, "should be no errors")
		assert.Equal(t, uint64(allDocsNum), qpr.Total, "we must scann all docs in withTotal=true mode")
		assert.Equal(t, size, len(qpr.IDs), "we must get only size ids")

		qpr, _, err = searchNoTotal("", 0)
		require.NoError(t, err, "should be no errors")
		assert.Equal(t, uint64(0), qpr.Total, "we must get Total = 0 in withTotal=false mode")
		assert.Equal(t, size, len(qpr.IDs), "we must get only size ids")

		// aggregation
		qpr, _, err = searchWithTotal("service", 0)
		require.NoError(t, err, "should be no errors")
		assert.Equal(t, uint64(allDocsNum), qpr.Total, "we must scan all docs in withTotal=true mode")
		assert.Equal(t, size, len(qpr.IDs), "we must get only size ids")
		for i := 0; i < parts; i++ {
			k := "x" + strconv.Itoa(i)
			assert.Equal(t, int(aggCnt), int(aggTotal(qpr.Aggs[0], k)), "we expect 1/%d of all documents", parts)
		}

		qpr, _, err = searchNoTotal("service", 0)
		require.NoError(t, err, "should be no errors")
		assert.Equal(t, uint64(0), qpr.Total, "we must get Total = 0 in withTotal=false mode")
		assert.Equal(t, size, len(qpr.IDs), "we must get only size ids")
		for i := 0; i < parts; i++ {
			k := "x" + strconv.Itoa(i)
			assert.Equal(t, int(aggCnt), int(aggTotal(qpr.Aggs[0], k)), "we expect 1/%d of all documents", parts)
		}

		// histogram
		qpr, _, err = searchWithTotal("", histInterval)
		require.NoError(t, err, "should be no errors")
		assert.Equal(t, uint64(allDocsNum), qpr.Total, "we must scann all docs in withTotal=true mode")
		assert.Equal(t, size, len(qpr.IDs), "we must get only size ids")
		assert.Equal(t, histCnt, len(qpr.Histogram))
		histSum := uint64(0)
		for _, v := range qpr.Histogram {
			histSum += v
		}
		assert.Equal(t, uint64(allDocsNum), histSum, "the sum of the histogram should be equal to the number of all documents")

		qpr, _, err = searchNoTotal("", histInterval)
		require.NoError(t, err, "should be no errors")
		assert.Equal(t, uint64(0), qpr.Total, "we must get Total = 0 in withTotal=false mode")
		assert.Equal(t, size, len(qpr.IDs), "we must get only size ids")
		assert.Equal(t, histCnt, len(qpr.Histogram))

		histSum = uint64(0)
		for _, v := range qpr.Histogram {
			histSum += v
		}
		assert.Equal(t, uint64(allDocsNum), histSum, "the sum of the histogram should be equal to the number of all documents")
	}

	s.T().Run("ActiveFraction", test)
	env.SealAll()
	s.T().Run("SealedFraction", test)
}

func (s *IntegrationTestSuite) TestSeal() {
	env := setup.NewTestingEnv(s.Config)

	bulksNum := getBulkIterationsNum(env)
	iterations := bulksNum
	result := 174746 * iterations
	for i := 0; i < iterations; i++ {
		file, err := os.Open(common.TestDataDir + "/k8s.logs")
		require.NoError(s.T(), err)
		reader := bufio.NewScanner(file)

		var payload []byte
		lines := 0
		for reader.Scan() {
			line := reader.Bytes()
			lines++
			payload = append(payload, `{"index":true}`...)
			payload = append(payload, '\n')
			payload = append(payload, line...)
			payload = append(payload, '\n')
		}
		require.NoError(s.T(), file.Close())
		require.True(s.T(), lines > 1024)

		resp, err := http.Post(env.IngestorBulkAddr(), "", bytes.NewReader(payload))
		assert.NoError(s.T(), err, "should be no errors")
		if resp.StatusCode != http.StatusOK {
			body, err := io.ReadAll(resp.Body)
			require.NoError(s.T(), err)
			s.T().Fatalf("wrong http status: %d: %s", resp.StatusCode, body)
		}
		esResp := struct {
			Items []json.RawMessage `json:"items"`
		}{}
		require.NoError(s.T(), json.NewDecoder(resp.Body).Decode(&esResp))
		require.Equal(s.T(), lines, len(esResp.Items))
		require.NoError(s.T(), resp.Body.Close())
	}

	env.WaitIdle()
	for _, withTotal := range []bool{true, false} {
		qpr, _, err := env.Search(`status:200`, 10, setup.NoFetch(), setup.WithTotal(withTotal))
		assert.NoError(s.T(), err, "should be no errors")
		assert.Equal(s.T(), getTotal(result, withTotal), qpr.Total, "wrong doc count")
	}

	env.WaitIdle()
	env.SealAll()

	for _, withTotal := range []bool{true, false} {
		qpr, _, err := env.Search(`status:200`, 10, setup.NoFetch(), setup.WithTotal(withTotal))
		assert.NoError(s.T(), err, "should be no errors")
		assert.Equal(s.T(), getTotal(result, withTotal), qpr.Total, "wrong doc count")
	}

	env.StopAll()

	time.Sleep(time.Millisecond * 100)

	env = setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	for _, withTotal := range []bool{true, false} {
		qpr, _, err := env.Search(`status:200`, 10, setup.NoFetch(), setup.WithTotal(withTotal))
		assert.NoError(s.T(), err, "should be no errors")
		assert.Equal(s.T(), getTotal(result, withTotal), qpr.Total, "wrong doc count")
	}
}

func (s *IntegrationTestSuite) TestQueryErr() {
	origDocs := []string{
		`{"service":"a", "xxxx":"yyyy"}`,
		`{"service":"a", "yyyy":"xxxx"}`,
	}

	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	setup.Bulk(s.T(), env.IngestorBulkAddr(), origDocs)

	for _, withTotal := range []bool{true, false} {
		_, _, err := env.Search(`service:a:`, 1000, setup.NoFetch(), setup.WithTotal(withTotal))
		assert.True(s.T(), err != nil, "should be an error")
	}
}

func (s *IntegrationTestSuite) TestConnectionRefused() {
	s.T().Skip() // temporary skip this test until we fix it in CORELOG-299

	env := setup.NewTestingEnv(s.Config)
	env.StopStore()
	defer env.StopAll()

	go func() {
		bulkQueue := [][]byte{
			[]byte(`{"service":"a", "xxxx":"yyyy"}`),
			[]byte(`{"service":"a", "yyyy":"xxxx"}`),
		}
		_, _ = env.Ingestor().BulkIngestor.ProcessDocuments(context.Background(), time.Now(), func() ([]byte, error) {
			if len(bulkQueue) == 0 {
				return nil, nil
			}
			next := bulkQueue[0]
			bulkQueue = bulkQueue[1:]
			return next, nil
		})
	}()
	_, _, err := env.Search(`service:a`, 1000, setup.NoFetch())

	if assert.True(s.T(), err != nil, "should be an error") {
		assert.True(s.T(), strings.Contains(err.Error(), "connection refused"), "error should be connection refused")
	}
}

func (s *IntegrationTestSuite) TestSearchProxyTimeout() {
	if s.Config.Name != configBasic {
		s.T().Skip("no need to run in", s.Config.Name, "env")
	}

	origDocs := []string{
		`{"service":"a", "xxxx":"yyyy"}`,
		`{"service":"a", "yyyy":"xxxx"}`,
	}

	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	setup.Bulk(s.T(), env.IngestorBulkAddr(), origDocs)

	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	cancel()

	sr := search.SearchRequest{
		Explain:     false,
		Q:           []byte(`service:a`),
		Offset:      0,
		Size:        1000,
		Interval:    0,
		From:        0,
		To:          math.MaxUint64,
		WithTotal:   true,
		ShouldFetch: true,
	}

	_, _, _, err := env.Ingestor().SearchIngestor.Search(ctx, &sr, nil)
	assert.Error(s.T(), err, "should be error")

	sr.WithTotal = false
	_, _, _, err = env.Ingestor().SearchIngestor.Search(ctx, &sr, nil)
	assert.Error(s.T(), err, "should be error")
}

func (s *IntegrationTestSuite) TestSearchStoreTimeout() {
	if s.Config.Name != configBasic {
		s.T().Skip("no need to run in", s.Config.Name, "env")
	}

	origDocs := []string{
		`{"service":"a", "xxxx":"yyyy"}`,
		`{"service":"a", "yyyy":"xxxx"}`,
	}

	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	setup.Bulk(s.T(), env.IngestorBulkAddr(), origDocs)

	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	cancel()

	data, err := env.HotStores[0][0].GrpcV1().Search(ctx, &storeapi.SearchRequest{
		Query:       "service:a",
		From:        0,
		To:          math.MaxInt64,
		Size:        100,
		Offset:      0,
		Interval:    0,
		Aggregation: "",
		Explain:     false,
	})
	assert.Error(s.T(), err, "should be a (timeout) error")
	assert.Nil(s.T(), data)
}

func (s *IntegrationTestSuite) TestBulkBadTimestamp() {
	type Doc struct {
		Service string `json:"service"`
		Level   string `json:"level"`
		Time    string `json:"time"`
	}

	doc1 := `{"service": "a", "level": "INFO", "time": "2021-01-01T00:00:00Z"}`       // this time is too old
	doc2 := fmt.Sprintf(`{"service":"a","time":%q}`, time.Now().Format(time.RFC3339)) // this doc will go as is

	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	setup.Bulk(s.T(), env.IngestorBulkAddr(), []string{doc1, doc2})
	env.WaitIdle()

	for _, o := range []seq.DocsOrder{seq.DocsOrderAsc, seq.DocsOrderDesc} {
		for _, withTotal := range []bool{true, false} {
			qpr, docs, err := env.Search(`service:a`, 1000, setup.WithTotal(withTotal), setup.WithOrder(o))
			assert.NoError(s.T(), err, "should be no errors")

			if o.IsReverse() {
				slices.Reverse(docs)
			}

			assert.Len(s.T(), qpr.IDs, 2, "wrong doc count")
			if assert.Equal(s.T(), getTotal(2, withTotal), qpr.Total, "wrong doc count") {
				assert.Equal(s.T(), doc2, string(docs[1]), "wrong doc content")

				// check correct time was applied to doc
				origDoc := &Doc{}
				_ = json.Unmarshal([]byte(doc1), origDoc)

				doc := &Doc{}
				err = json.Unmarshal(docs[0], doc)
				assert.NoError(s.T(), err, "json from search should be valid")

				assert.Equal(s.T(), origDoc.Service, doc.Service, "service field should be equal")
				assert.Equal(s.T(), origDoc.Level, doc.Level, "level field should be equal")
			}
		}
	}
}

const configBasic = "Basic"

func TestBasicIntegration(t *testing.T) {
	cfg := setup.TestingEnvConfig{
		Name:          configBasic,
		IngestorCount: 1,
		HotShards:     1,
		HotFactor:     1,
	}
	t.Parallel()
	dd := &IntegrationTestSuite{Base: *suites.NewBase(&cfg)}
	suite.Run(t, dd)
}

func TestColdStoreIntegration(t *testing.T) {
	cfg := setup.TestingEnvConfig{
		Name:           "WithColdStore",
		IngestorCount:  1,
		ColdShards:     1,
		ColdFactor:     1,
		HotShards:      1,
		HotFactor:      1,
		HotModeEnabled: false,
	}
	t.Parallel()
	dd := &IntegrationTestSuite{Base: *suites.NewBase(&cfg)}
	suite.Run(t, dd)
}

func TestColdHotStoreIntegration(t *testing.T) {
	cfg := setup.TestingEnvConfig{
		Name:           "WithColdAndHotStoreEnabled",
		IngestorCount:  2,
		ColdShards:     1,
		ColdFactor:     1,
		HotShards:      1,
		HotFactor:      1,
		HotModeEnabled: true,
	}
	t.Parallel()
	dd := &IntegrationTestSuite{Base: *suites.NewBase(&cfg)}
	suite.Run(t, dd)
}

func TestBigWithReplicasIntegration(t *testing.T) {
	cfg := setup.TestingEnvConfig{
		Name:           "BigWithReplicas",
		IngestorCount:  2,
		ColdShards:     4,
		ColdFactor:     1,
		HotShards:      4,
		HotFactor:      1,
		HotModeEnabled: true,
	}
	t.Parallel()
	dd := &IntegrationTestSuite{Base: *suites.NewBase(&cfg)}
	suite.Run(t, dd)
}

func (s *IntegrationTestSuite) TestDownsamplePropagation() {
	t := s.T()
	r := require.New(t)

	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	const (
		docsPerBulk      = 200
		tolerancePercent = 0.5
	)

	// Setup data with status field for aggregations.
	bulksNum := getBulkIterationsNum(env)
	totalDocs := docsPerBulk * bulksNum

	origDocs := make([]string, docsPerBulk)
	for j := 0; j < bulksNum; j++ {
		baseIdx := j * docsPerBulk
		for i := range origDocs {
			origDocs[i] = fmt.Sprintf(`{"service":"a","id":%d,"status":%d}`, baseIdx+i, i%3)
		}
		setup.Bulk(t, env.IngestorBulkAddr(), origDocs)
	}

	type testCase struct {
		name       string
		downsample *uint32 // nil = option not passed
		wantAll    bool    // expect all documents returned
	}

	cases := []testCase{{
		name:       "no downsample option",
		downsample: nil,
		wantAll:    true,
	}, {
		name:       "downsample=0",
		downsample: ptr[uint32](0),
		wantAll:    true,
	}, {
		name:       "downsample=1",
		downsample: ptr[uint32](1),
		wantAll:    true,
	}, {
		name:       "downsample=10",
		downsample: ptr[uint32](10),
		wantAll:    false,
	}}

	env.WaitIdle()

	for _, tc := range cases {
		opts := []setup.SearchOption{setup.NoFetch(), setup.WithTotal(true)}
		if tc.downsample != nil {
			opts = append(opts, setup.WithDownsample(*tc.downsample))
		}

		resp := env.HTTPSearch(t, `service:a`, math.MaxInt32, opts...)
		r.Equal(seqproxyapi.ErrorCode_ERROR_CODE_NO, resp.Error.Code, "store search with %s should succeed", tc.name)

		if tc.wantAll {
			r.Equal(totalDocs, len(resp.Docs), "store search %s: should return all %d docs", tc.name, totalDocs)
		} else {
			r.Greater(len(resp.Docs), 0, "store search %s: should return at least some results", tc.name)
			// downsample=N: expect approximately total/N docs with ±3% tolerance.
			ds := int(*tc.downsample)
			delta := float64(totalDocs/ds) * tolerancePercent
			r.InDelta(totalDocs/ds, len(resp.Docs), delta,
				"store search %s: should return ~%d docs", tc.name, totalDocs/ds)
		}

		r.Equal(int64(totalDocs), resp.Total,
			"store search %s: Total should reflect full count (%d)", tc.name, totalDocs)
	}
}

// ptr returns a pointer to the given value.
func ptr[T any](v T) *T {
	return &v
}

func (s *IntegrationTestSuite) TestDocuments() {
	n := 32
	env, origDocs := s.envWithDummyDocs(n)
	defer env.StopAll()

	env.WaitIdle()

	for _, o := range []seq.DocsOrder{seq.DocsOrderAsc, seq.DocsOrderDesc} {
		qpr, _, err := env.Search(`service:a`, n, setup.WithTotal(true), setup.NoFetch(), setup.WithOrder(o))
		s.Assert().NoError(err)
		s.Assert().Equal(getTotal(len(origDocs), true), qpr.Total, "wrong doc count")

		ctx, cancel := context.WithCancel(context.Background())

		docsStream, err := env.Ingestor().SearchIngestor.Documents(ctx, search.FetchRequest{IDs: qpr.IDs.IDs()})
		s.Assert().NoError(err)

		actualDocs := []string{}
		actualIDs := []seq.ID{}
		for doc, e := range search.DocsIteratorSeq(docsStream) {
			_ = e
			actualIDs = append(actualIDs, doc.ID)
			actualDocs = append(actualDocs, string(doc.Data))
		}
		s.Assert().Equal(qpr.IDs.IDs(), actualIDs)

		copyDocs := copySlice(origDocs)
		if o.IsReverse() {
			slices.Reverse(copyDocs)
		}

		s.Assert().Equal(copyDocs[:n], actualDocs)
		cancel()
	}
}

func copySlice[V any](src []V) []V {
	dst := make([]V, len(src))
	copy(dst, src)
	return dst
}

func (s *IntegrationTestSuite) TestSearchFieldsWithMultipleTypes() {
	t := s.T()

	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	docs := []string{
		`{"service":"a", "message":"doc one"}`,
		`{"service":"b", "message":"doc one"}`,
		`{"service":"a", "message":"doc two"}`,
		`{"service":"b", "message":"doc two"}`,
		`{"service":"a", "message":"doc three"}`,
		`{"service":"b", "message":"doc three"}`,
	}

	setup.Bulk(s.T(), env.IngestorBulkAddr(), docs)
	env.WaitIdle()

	type testCase struct {
		title, request string
		cnt            int
	}

	tests := []testCase{
		{title: "text field", request: "message:doc", cnt: 6},
		{title: "keyword field no matches", request: "message.keyword:\"doc\"", cnt: 0},
		{title: "keyword field wildcard", request: "message.keyword:\"doc*\"", cnt: 6},
		{title: "keyword field exact match 1", request: "message.keyword:\"doc one\"", cnt: 2},
		{title: "keyword field exact match 2", request: "message.keyword:\"doc two\"", cnt: 2},
	}

	test := func(tc testCase) func(t *testing.T) {
		return func(t *testing.T) {
			qpr, _, err := env.Search(tc.request, 100, setup.WithTotal(true))
			require.NoError(t, err)
			assert.Len(t, qpr.IDs, tc.cnt)
			assert.Equal(t, tc.cnt, int(qpr.Total))
		}
	}

	for _, tc := range tests {
		t.Run(tc.title, test(tc))
	}

	env.WaitIdle()
	env.SealAll()

	for _, tc := range tests {
		t.Run(tc.title, test(tc))
	}
}

func (s *IntegrationTestSuite) TestKGroupByAggregation() {
	t := s.T()
	r := require.New(t)

	cfg := *s.Config
	cfg.Mapping = map[string]seq.MappingTypes{
		"source":  seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"service": seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"pod":     seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"v":       seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
	}
	env := setup.NewTestingEnv(&cfg)
	defer env.StopAll()

	now := time.Now().UTC().Truncate(time.Second)
	docs := []string{
		fmt.Sprintf(`{"ts":%q,"source":"kg","service":"api","pod":"pod-1","v":1}`, now.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"source":"kg","service":"api","pod":"pod-2","v":2}`, now.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"source":"kg","service":"api","v":3}`, now.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"source":"kg","pod":"pod-3","v":4}`, now.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"source":"kg","v":5}`, now.Format(time.RFC3339Nano)),
	}
	setup.Bulk(t, env.IngestorBulkAddr(), docs)
	env.WaitIdle()

	query := &seqproxyapi.SearchQuery{
		Query: "source:kg",
		From:  timestamppb.New(now.Add(-time.Minute)),
		To:    timestamppb.New(now.Add(time.Minute)),
	}
	aggs := []*seqproxyapi.AggQuery{{
		GroupByFields: []string{"service", "pod"},
		Field:         "v",
		Func:          seqproxyapi.AggFunc_AGG_FUNC_MAX,
	}}

	conn, err := grpc.NewClient(
		env.Ingestor().Config.API.GatewayAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	r.NoError(err)
	t.Cleanup(func() { _ = conn.Close() })
	client := seqproxyapi.NewSeqProxyApiClient(conn)
	ctx := t.Context()

	expectedKeys := [][]string{
		{"_not_exists", "pod-3"},
		{"api", "_not_exists"},
		{"api", "pod-2"},
		{"api", "pod-1"},
	}
	checkResponse := func(resp *seqproxyapi.ComplexSearchResponse) {
		r.Equal(seqproxyapi.ErrorCode_ERROR_CODE_NO, resp.Error.Code)
		r.Empty(resp.Docs)
		r.Len(resp.Aggs, 1)
		r.Equal(int64(1), resp.Aggs[0].NotExists)
		r.Len(resp.Aggs[0].Buckets, len(expectedKeys))
		for i, keys := range expectedKeys {
			r.Equal(keys, resp.Aggs[0].Buckets[i].Keys)
			r.Equal(keys[0], resp.Aggs[0].Buckets[i].Key)
			r.Equal(float64(4-i), resp.Aggs[0].Buckets[i].Value)
		}
	}
	check := func() {
		aggResp, err := client.GetAggregation(ctx, &seqproxyapi.GetAggregationRequest{
			Query: query,
			Aggs:  aggs,
		})
		r.NoError(err)
		checkResponse(&seqproxyapi.ComplexSearchResponse{
			Error: aggResp.Error,
			Total: aggResp.Total,
			Aggs:  aggResp.Aggs,
		})

		searchResp, err := client.ComplexSearch(ctx, &seqproxyapi.ComplexSearchRequest{
			Query:     query,
			Aggs:      aggs,
			WithTotal: true,
		})
		r.NoError(err)
		checkResponse(searchResp)
		r.Equal(int64(5), searchResp.Total)
	}

	check()
	env.SealAll()
	check()
}

func (s *IntegrationTestSuite) TestAggregateFieldsWithMultipleTypes() {
	t := s.T()

	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	docs := []string{
		`{"service":"a", "message":"doc one", "level":"error"}`,
		`{"service":"a", "message":"doc two", "level":"error"}`,
		`{"service":"b", "message":"doc two", "level":"error"}`,
		`{"service":"a", "message":"doc three", "level":"error"}`,
		`{"service":"b", "message":"doc three", "level":"error"}`,
		`{"service":"c", "message":"doc three", "level":"error"}`,
		`{"service":"c", "message":"doc info", "level":"info"}`,
		`{"service":"c", "message":true, "level":"error"}`,
		`{"service":"c", "message":true, "level":"error"}`,
		`{"service":"c", "message":false, "level":"error"}`,
		`{"service":"c", "message":false, "level":"info"}`,
	}

	setup.Bulk(s.T(), env.IngestorBulkAddr(), docs)
	env.WaitIdle()

	qpr, _, err := env.Search(
		"level:error",
		100,
		setup.WithAggQuery(search.AggQuery{Field: "message.keyword", Func: seq.AggFuncCount}),
	)
	require.NoError(t, err)

	gotBuckets := qpr.Aggregate([]seq.AggregateArgs{{Func: seq.AggFuncCount}})

	assert.Equal(t, 1, len(gotBuckets))
	assert.ElementsMatch(
		t,
		[]seq.AggregationBucket{
			{Name: "doc three", Value: 3},
			{Name: "doc two", Value: 2},
			{Name: "doc one", Value: 1},
			{Name: "true", Value: 2},
			{Name: "false", Value: 1},
		},
		gotBuckets[0].Buckets,
	)
}

// TestTimeField checks that if time in document exceeds PastDrift or FutureDrift
// time field is replaced with time.Now()
func (s *IntegrationTestSuite) TestTimeField() {
	config := *s.Config
	config.Mapping = map[string]seq.MappingTypes{
		"event":   seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"message": seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
	}

	env := setup.NewTestingEnv(&config)
	defer env.StopAll()

	docs := []string{
		`{"level": "info","ts": "2000-01-13T17:36:10.593303253Z","logger": "fd.kubelet","message": "pipeline stats","stat": "interval=5s, active procs=0/4, events in use=0/256, out=0|0.0Mb, rate=0/s|0.0Mb/s, read ops=0/s, total=0|0.0Mb, avg size=0"}`,
		`{"level": "info","ts": "2000-01-13T17:36:12.790469375Z","logger": "fd.k8s.input.k8s","message": "file plugin stats for last 5 seconds: offsets saves=104111, jobs done=28, jobs total=28"}`,
		`{"level": "info","ts": "3000-01-13T17:36:14.715199225Z","logger": "fd.k8s.action.debug","message": "input event sample","offset": 40059539,"event": {"log": "{\"level\":\"info\",\"ts\":\"2025-01-13T17:36:08.729825704Z\",\"logger\":\"fd.dmesg\",\"message\":\"pipeline stats\",\"stat\":\"interval=5s, active procs=0/2, events in use=0/128, out=0|0.0Mb, rate=0/s|0.0Mb/s, read ops=0/s, total=100857|15.0Mb, avg size=1\"}\n","time": "2025-01-13T17:36:08.729920774Z","stream": "stderr","k8s_container_id": "52f2ab19fe0ba66f4f4e7910780da1e477be98015db58dc624a26c4a585e096b","app_label": "dmesg-reader-z504","pod_app": "dmesg-reader-z504-wjfh5@dmesg-reader-z504","k8s_pod": "dmesg-reader-z504-wjfh5","k8s_namespace": "logging","k8s_container": "dmesg-reader","k8s_node": "infrakuben87742z504","k8s_pod_label_app": "dmesg-reader-z504","k8s_node_label_topology.kubernetes.io/zone": "z504"}}`,
	}

	setup.Bulk(s.T(), env.IngestorBulkAddr(), docs)
	env.WaitIdle()

	r := require.New(s.T())

	now := time.Now()
	resp := setup.SearchHTTP(s.T(), env.IngestorSearchAddr(), &seqproxyapi.SearchRequest{
		Query: &seqproxyapi.SearchQuery{
			Query:   "",
			From:    timestamppb.New(now.Add(-time.Hour)),
			To:      timestamppb.New(now.Add(time.Hour)),
			Explain: false,
		},
		Size:      10,
		Offset:    0,
		WithTotal: false,
	})

	r.Equal(len(docs), len(resp.Docs))
}

func (s *IntegrationTestSuite) TestAsyncSearch() {
	t := s.T()
	r := require.New(t)

	cfg := *s.Config
	cfg.Mapping = map[string]seq.MappingTypes{
		"ip":     seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"method": seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"uri":    seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"status": seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"size":   seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
	}
	env := setup.NewTestingEnv(&cfg)
	defer env.StopAll()

	getNextTs := getAutoTsGenerator(time.Now(), -time.Minute*10)
	docs := []string{
		fmt.Sprintf(`{"ts":%q,"ip":"226.166.207.153","method":"PUT","uri":"/api/data","status":201,"size":5116}`, getNextTs()),
		fmt.Sprintf(`{"ts":%q,"ip":"211.170.224.81","method":"GET","uri":"/api/data","status":500,"size":2375}`, getNextTs()),
		fmt.Sprintf(`{"ts":%q,"ip":"13.30.65.187","method":"POST","uri":"/","status":201,"size":3892}`, getNextTs()),
		fmt.Sprintf(`{"ts":%q,"ip":"181.10.24.51","method":"GET","uri":"/api/data","status":201,"size":4002}`, getNextTs()),
		fmt.Sprintf(`{"ts":%q,"ip":"107.2.249.68","method":"PUT","uri":"/dashboard","status":400,"size":4334}`, getNextTs()),
		fmt.Sprintf(`{"ts":%q,"ip":"70.83.163.58","method":"DELETE","uri":"/","status":400,"size":2525}`, getNextTs()),
		fmt.Sprintf(`{"ts":%q,"ip":"106.51.48.84","method":"DELETE","uri":"/api/data","status":400,"size":3015}`, getNextTs()),
		fmt.Sprintf(`{"ts":%q,"ip":"117.81.168.0","method":"GET","uri":"/","status":404,"size":4734}`, getNextTs()),
		fmt.Sprintf(`{"ts":%q,"ip":"132.240.243.74","method":"PUT","uri":"/login","status":400,"size":1598}`, getNextTs()),
		fmt.Sprintf(`{"ts":%q,"ip":"222.36.179.145","method":"GET","uri":"/dashboard","status":404,"size":2683}`, getNextTs()),
	}

	for chunk := range slices.Chunk(docs, max(1, len(docs)/getBulkIterationsNum(env))) {
		setup.Bulk(s.T(), env.IngestorBulkAddr(), chunk)
	}
	env.WaitIdle()

	searcher := env.Ingestor().Ingestor.SearchIngestor

	ctx := t.Context()

	searchIDs := make([]string, 0)

	// StartAsyncSearch

	startReq := search.AsyncRequest{
		Query:     "* | fields ip, method, uri",
		From:      time.UnixMilli(0).UTC(),
		To:        time.Now().UTC().Add(time.Hour).Truncate(time.Millisecond),
		Retention: time.Minute * 5,
		Aggregations: []search.AggQuery{
			{
				Field:   "size",
				GroupBy: "ip",
				Func:    seq.AggFuncSum,
			},
			{
				Field:     "size",
				GroupBy:   "method",
				Func:      seq.AggFuncQuantile,
				Quantiles: []float64{0.99, 0.95, 0.50},
			},
		},
		HistogramInterval: seq.MID(time.Second.Nanoseconds()),
		WithDocs:          true,
		Size:              100,
	}
	resp, err := searcher.StartAsyncSearch(ctx, startReq)
	r.NoError(err)
	r.NotEmpty(resp.ID)
	searchIDs = append(searchIDs, resp.ID)

	// FetchAsyncSearchResult

	freq := search.FetchAsyncSearchResultRequest{
		ID:     resp.ID,
		Size:   100,
		Offset: 0,
	}

	r.Eventually(func() bool {
		resp, _, err := searcher.FetchAsyncSearchResult(ctx, freq)
		r.NoError(err)
		return resp.Status == asyncsearcher.AsyncSearchStatusDone
	}, 10*time.Second, 50*time.Millisecond)

	fresp, _, err := searcher.FetchAsyncSearchResult(ctx, freq)
	r.NoError(err)

	r.Equalf(asyncsearcher.AsyncSearchStatusDone, fresp.Status, "unexpected status code=%d with error=%q", fresp.Status, fresp.QPR.Errors)
	r.Equal([]seq.ErrorSource(nil), fresp.QPR.Errors)
	r.True(fresp.ExpiresAt.After(time.Now().UTC()))
	r.False(fresp.DoneAt.IsZero())
	r.Equal([]seq.AggregationResult{
		{
			Buckets: []seq.AggregationBucket{
				{Name: "226.166.207.153", Value: 5116},
				{Name: "117.81.168.0", Value: 4734},
				{Name: "107.2.249.68", Value: 4334},
				{Name: "181.10.24.51", Value: 4002},
				{Name: "13.30.65.187", Value: 3892},
				{Name: "106.51.48.84", Value: 3015},
				{Name: "222.36.179.145", Value: 2683},
				{Name: "70.83.163.58", Value: 2525},
				{Name: "211.170.224.81", Value: 2375},
				{Name: "132.240.243.74", Value: 1598},
			},
		},
		{
			Buckets: []seq.AggregationBucket{
				{Name: "delete", Value: 3015, Quantiles: []float64{3015, 3015, 3015}},
				{Name: "get", Value: 4734, Quantiles: []float64{4734, 4734, 4002}},
				{Name: "post", Value: 3892, Quantiles: []float64{3892, 3892, 3892}},
				{Name: "put", Value: 5116, Quantiles: []float64{5116, 5116, 4334}},
			},
		},
	}, fresp.AggResult)
	r.Equal(startReq, fresp.Request)

	r.True(len(fresp.QPR.Histogram) != 0)
	r.Equal(len(docs), fresp.QPR.IDs.Len())
	r.Equal(float64(1), fresp.Progress)

	// GetAsyncSearchesList

	startResp, err := searcher.StartAsyncSearch(ctx, startReq)
	r.NoError(err)
	r.NotEmpty(startResp.ID)
	searchIDs = append(searchIDs, startResp.ID)
	freq.ID = startResp.ID

	r.Eventually(func() bool {
		resp, _, err := searcher.FetchAsyncSearchResult(ctx, freq)
		r.NoError(err)
		return resp.Status == asyncsearcher.AsyncSearchStatusDone
	}, 10*time.Second, 50*time.Millisecond)

	listResp, err := searcher.GetAsyncSearchesList(ctx, search.GetAsyncSearchesListRequest{})
	r.NoError(err)
	r.Len(listResp, 2)

	for i, s := range listResp {
		r.True(s.ID == searchIDs[len(searchIDs)-i-1]) // list is sorted by startedAt desc
		r.Equal(asyncsearcher.AsyncSearchStatusDone, s.Status)
		r.Equal(startReq, s.Request)
		r.True(s.ExpiresAt.After(time.Now().UTC()))
		r.False(s.DoneAt.IsZero())
		r.Equal(float64(1), s.Progress)
	}

	// DeleteAsyncSearch

	err = searcher.DeleteAsyncSearch(ctx, startResp.ID)
	r.NoError(err)

	r.Eventually(func() bool {
		listResp, err := searcher.GetAsyncSearchesList(ctx, search.GetAsyncSearchesListRequest{})
		r.NoError(err)
		return len(listResp) == 1
	}, 10*time.Second, 50*time.Millisecond)
}

func (s *IntegrationTestSuite) TestAsyncSearchAggLimit() {
	t := s.T()
	r := require.New(t)

	cfg := *s.Config
	cfg.Mapping = map[string]seq.MappingTypes{
		"service": seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
		"size":    seq.NewSingleType(seq.TokenizerTypeKeyword, "", 0),
	}
	env := setup.NewTestingEnv(&cfg)
	defer env.StopAll()

	baseTime := time.Now().UTC().Truncate(30 * time.Second).Add(-2 * time.Minute)
	bin0 := baseTime
	bin1 := baseTime.Add(30 * time.Second)

	docs := []string{
		fmt.Sprintf(`{"ts":%q,"service":"svc-a","size":50}`, bin0.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"service":"svc-b","size":10}`, bin0.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"service":"svc-c","size":30}`, bin0.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"service":"svc-d","size":5}`, bin0.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"service":"svc-a","size":60}`, bin0.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"service":"svc-b","size":20}`, bin0.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"service":"svc-c","size":40}`, bin0.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"service":"svc-d","size":15}`, bin0.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"service":"svc-a","size":10}`, bin1.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"service":"svc-b","size":90}`, bin1.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"service":"svc-c","size":20}`, bin1.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"service":"svc-d","size":70}`, bin1.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"service":"svc-a","size":15}`, bin1.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"service":"svc-b","size":95}`, bin1.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"service":"svc-c","size":25}`, bin1.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"ts":%q,"service":"svc-d","size":75}`, bin1.Format(time.RFC3339Nano)),
	}

	bulksNum := max(2, getBulkIterationsNum(env))
	chunks := make([][]string, bulksNum)
	for i, doc := range docs {
		chunks[i%bulksNum] = append(chunks[i%bulksNum], doc)
	}
	for _, chunk := range chunks {
		setup.Bulk(t, env.IngestorBulkAddr(), chunk)
	}
	env.WaitIdle()

	searcher := env.Ingestor().Ingestor.SearchIngestor
	ctx := t.Context()

	startReq := search.AsyncRequest{
		Query:     "service:svc-*",
		From:      baseTime.Add(-time.Minute),
		To:        baseTime.Add(2 * time.Minute),
		Retention: 5 * time.Minute,
		Aggregations: []search.AggQuery{
			{
				Field:   "size",
				GroupBy: "service",
				Func:    seq.AggFuncSum,
				Limit:   2,
				Order:   seq.AggOrderDesc,
			},
			{
				Field:   "size",
				GroupBy: "service",
				Func:    seq.AggFuncSum,
				Limit:   2,
				Order:   seq.AggOrderAsc,
			},
			{
				Field:    "size",
				GroupBy:  "service",
				Func:     seq.AggFuncSum,
				Interval: seq.DurationToMID(30 * time.Second),
				Limit:    2,
				Order:    seq.AggOrderDesc,
			},
			{
				GroupBy: "service",
				Limit:   2,
				Order:   seq.AggOrderDesc,
				OrderBy: 1,
				Fields: []search.AggField{
					{Field: "size", Func: seq.AggFuncSum},
					{Field: "size", Func: seq.AggFuncMax},
				},
			},
		},
	}

	resp, err := searcher.StartAsyncSearch(ctx, startReq)
	r.NoError(err)
	r.NotEmpty(resp.ID)

	freq := search.FetchAsyncSearchResultRequest{ID: resp.ID}
	r.Eventually(func() bool {
		fetchResp, _, err := searcher.FetchAsyncSearchResult(ctx, freq)
		r.NoError(err)
		return fetchResp.Status == asyncsearcher.AsyncSearchStatusDone
	}, 10*time.Second, 50*time.Millisecond)

	fresp, _, err := searcher.FetchAsyncSearchResult(ctx, freq)
	r.NoError(err)
	r.Equal(asyncsearcher.AsyncSearchStatusDone, fresp.Status)
	r.Equal(startReq, fresp.Request)

	r.Len(fresp.QPR.Aggs, 4)
	r.Equal(2, fresp.QPR.Aggs[0].Count())
	r.Equal(2, fresp.QPR.Aggs[1].Count())
	r.Equal(4, fresp.QPR.Aggs[2].Count())
	r.Equal(2, fresp.QPR.Aggs[3].Count())

	r.Equal([]seq.AggregationResult{
		{
			Buckets: []seq.AggregationBucket{
				{Name: "svc-b", Value: 215},
				{Name: "svc-d", Value: 165},
			},
		},
		{
			Buckets: []seq.AggregationBucket{
				{Name: "svc-c", Value: 115},
				{Name: "svc-a", Value: 135},
			},
		},
		{
			Buckets: []seq.AggregationBucket{
				{Name: "svc-a", MID: seq.TimeToMID(bin0), Value: 110},
				{Name: "svc-c", MID: seq.TimeToMID(bin0), Value: 70},
				{Name: "svc-b", MID: seq.TimeToMID(bin1), Value: 185},
				{Name: "svc-d", MID: seq.TimeToMID(bin1), Value: 145},
			},
		},
		{
			Buckets: []seq.AggregationBucket{
				{Name: "svc-b", Values: []seq.AggregationBucketValue{{Value: 215}, {Value: 95}}},
				{Name: "svc-d", Values: []seq.AggregationBucketValue{{Value: 165}, {Value: 75}}},
			},
		},
	}, fresp.AggResult)

	listResp, err := searcher.GetAsyncSearchesList(ctx, search.GetAsyncSearchesListRequest{IDs: []string{resp.ID}})
	r.NoError(err)
	r.Len(listResp, 1)
	r.Equal(startReq, listResp[0].Request)
}

func (s *IntegrationTestSuite) TestPaginationWithOffsetAndSize() {
	t := s.T()
	r := require.New(t)

	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	docsPerBulk := 100
	bulksNum := getBulkIterationsNum(env)
	totalDocs := docsPerBulk * bulksNum

	for j := 0; j < bulksNum; j++ {
		var bulk []string
		for i := 0; i < docsPerBulk; i++ {
			bulk = append(bulk, fmt.Sprintf(`{"service":"api-gateway", "doc":"%d"}`, j*docsPerBulk+i))
		}
		setup.Bulk(s.T(), env.IngestorBulkAddr(), bulk)
	}
	env.WaitIdle()

	fetchedIDs := make(map[string]bool)
	fetchedDocs := make(map[string]bool)
	offset := 0
	pageSize := 53

	for _, order := range []seq.DocsOrder{seq.DocsOrderDesc, seq.DocsOrderAsc} {
		for {
			qpr, docs, err := env.Search(`service:*`, pageSize, setup.WithOffset(offset), setup.WithOrder(order))
			r.NoError(err, "search failed")

			if len(qpr.IDs) == 0 {
				break
			}

			for i, doc := range docs {
				docID := qpr.IDs[i].ID.String()
				r.False(fetchedIDs[docID], "seen some doc ID twice")
				fetchedIDs[docID] = true
				docStr := string(doc)
				r.False(fetchedDocs[docStr], "seen some doc twice")
				fetchedDocs[string(doc)] = true
			}

			offset += len(qpr.IDs)
		}

		r.Equal(totalDocs, len(fetchedIDs), "total doc IDs count does not match")
		r.Equal(totalDocs, len(fetchedDocs), "count of unique docs does not match")
	}
}

func (s *IntegrationTestSuite) TestPaginationWithOffsetId() {
	t := s.T()
	r := require.New(t)

	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	docsPerBulk := 100
	bulksNum := getBulkIterationsNum(env)
	totalDocs := docsPerBulk * bulksNum

	for j := 0; j < bulksNum; j++ {
		var bulk []string
		for i := 0; i < docsPerBulk; i++ {
			bulk = append(bulk, fmt.Sprintf(`{"service":"api-gateway", "doc":"%d"}`, j*docsPerBulk+i))
		}
		setup.Bulk(s.T(), env.IngestorBulkAddr(), bulk)
	}
	env.WaitIdle()

	pageSize := 53

	for _, order := range []seq.DocsOrder{seq.DocsOrderDesc, seq.DocsOrderAsc} {

		fetchedIDs := make(map[string]bool)
		fetchedDocs := make(map[string]bool)
		var offsetId string
		for {
			qpr, docs, err := env.Search(`service:*`, pageSize, setup.WithOffsetId(offsetId), setup.WithOrder(order))
			r.NoError(err, "search failed")

			if len(qpr.IDs) == 0 {
				break
			}

			for i, doc := range docs {
				docID := qpr.IDs[i].ID.String()
				r.False(fetchedIDs[docID], "doc ID has appeared more than once")
				fetchedIDs[docID] = true
				docStr := string(doc)
				r.False(fetchedDocs[docStr], "doc has appeared more than once")
				fetchedDocs[string(doc)] = true
			}

			offsetId = qpr.IDs.IDs()[qpr.IDs.Len()-1].String()
		}

		r.Equal(totalDocs, len(fetchedIDs), "total doc IDs count does not match")
		r.Equal(totalDocs, len(fetchedDocs), "count of unique docs does not match")
	}
}

func (s *IntegrationTestSuite) TestSkipMaskManager() {
	t := s.T()
	r := require.New(t)

	cfg := *s.Config
	env := setup.NewTestingEnv(&cfg)

	docs := []string{
		`{"service":"visible", "message":"doc1"}`,
		`{"service":"hidden", "message":"doc2"}`,
		`{"service":"visible", "message":"doc3"}`,
		`{"service":"hidden", "message":"doc4"}`,
	}
	setup.Bulk(t, env.IngestorBulkAddr(), docs)
	env.WaitIdle()
	env.SealAll()

	// bulk docs one more time to have sealed and active fracs
	setup.Bulk(t, env.IngestorBulkAddr(), docs)

	// save hidden doc ids to test fetch later
	qpr, _, err := env.Search(`service:hidden`, 10, setup.WithTotal(true))
	r.NoError(err)
	hiddenDocIDs := qpr.IDs.IDs()

	env.WaitIdle()
	env.StopAll()

	cfg.SkipMaskParams = []skipmaskmanager.SkipMaskParams{
		{
			Query: "service:hidden",
			From:  0,
			To:    seq.TimeToMID(time.Now()),
		},
	}
	env = setup.NewTestingEnv(&cfg)
	defer env.StopAll()

	var checkSkipMasksStatus = func(stores setup.Stores) bool {
		for _, ss := range stores {
			for _, s := range ss {
				if !s.SkipMaskManager.IsDone() {
					return false
				}
			}
		}
		return true
	}

	// wait for skip masks processing
	r.Eventually(func() bool {
		return checkSkipMasksStatus(env.HotStores) && checkSkipMasksStatus(env.ColdStores)
	}, 5*time.Second, 100*time.Millisecond)

	// test search

	qpr, _, err = env.Search(`service:hidden`, 10, setup.WithTotal(true))
	r.NoError(err)
	r.Equal(uint64(0), qpr.Total)

	qpr, _, err = env.Search(`service:*`, 10, setup.WithTotal(true))
	r.NoError(err)
	r.Equal(uint64(4), qpr.Total)

	// test fetch

	fetchedDocs, err := env.Fetch(hiddenDocIDs)
	r.NoError(err)
	r.Len(fetchedDocs, len(hiddenDocIDs))
	for _, doc := range fetchedDocs {
		r.Len(doc, 0) // fetch hiddenID returns nothing
	}

	// refresh frac

	env.WaitIdle()
	env.SealAll()

	// wait for skip masks processing
	r.Eventually(func() bool {
		return checkSkipMasksStatus(env.HotStores) && checkSkipMasksStatus(env.ColdStores)
	}, 5*time.Second, 100*time.Millisecond)

	qpr, _, err = env.Search(`service:hidden`, 10, setup.WithTotal(true))
	r.NoError(err)
	r.Equal(uint64(0), qpr.Total)
}

// newStreamSearchClient connects to a random ingestor's gRPC endpoint and opens
// a StreamSearch stream.
func newStreamSearchClient(t *testing.T, env *setup.TestingEnv) (
	seqproxyapi.SeqProxyApi_StreamSearchClient,
	*grpc.ClientConn,
	context.Context,
	context.CancelFunc,
) {
	t.Helper()
	addr := env.Ingestor().Config.API.GatewayAddr
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	stream, err := seqproxyapi.NewSeqProxyApiClient(conn).StreamSearch(ctx)
	require.NoError(t, err)
	return stream, conn, ctx, cancel
}

// sendStreamSearchQuery sends the initial search query on the stream.
func sendStreamSearchQuery(t *testing.T, stream seqproxyapi.SeqProxyApi_StreamSearchClient, query string) {
	t.Helper()
	now := time.Now()
	require.NoError(t, stream.Send(&seqproxyapi.StreamSearchRequest{
		RequestType: &seqproxyapi.StreamSearchRequest_Query{
			Query: &seqproxyapi.StreamSearchQuery{
				Query:     query,
				From:      timestamppb.New(now.Add(-time.Hour)),
				To:        timestamppb.New(now.Add(time.Hour)),
				WithTotal: true,
				Explain:   true,
			},
		},
	}))
}

// collectStreamData reads responses until the summary is received or the stream
// ends. It returns the collected document payloads (the "data" column of each
// record), the record count and the final summary.
func collectStreamData(
	t *testing.T,
	stream seqproxyapi.SeqProxyApi_StreamSearchClient,
) ([][]byte, *seqproxyapi.ResponseSummary) {
	t.Helper()
	var docs [][]byte
	for {
		resp, err := stream.Recv()
		if err != nil {
			return docs, nil
		}
		switch v := resp.ResponseType.(type) {
		case *seqproxyapi.StreamSearchResponse_Header:
			// expected: typing metadata
		case *seqproxyapi.StreamSearchResponse_Data:
			for _, rec := range v.Data.GetBatch().GetRecords() {
				raw := rec.GetRawData()
				if len(raw) > 0 {
					docs = append(docs, raw[len(raw)-1])
				}
			}
		case *seqproxyapi.StreamSearchResponse_Summary:
			return docs, v.Summary
		}
	}
}

func (s *IntegrationTestSuite) TestStreamSearch() {
	t := s.T()
	r := require.New(t)

	env := setup.NewTestingEnv(s.Config)
	defer env.StopAll()

	// A large dataset is required so that the response exceeds the gRPC
	// flow-control window: this forces the server to block between batches and
	// actually observe the control actions the client sends mid-stream. With a
	// tiny dataset the server buffers the whole response and finishes before any
	// control message arrives.
	const totalDocs = 20020
	getNextTs := getAutoTsGenerator(time.Now(), -time.Nanosecond)
	origDocs := make([]string, totalDocs)
	for i := range totalDocs {
		origDocs[i] = fmt.Sprintf(`{"service":"a", "trace_id":"%d", "ts":%q}`, i, getNextTs())
	}
	const bulkBatchSize = 1000
	for i := 0; i < totalDocs; i += bulkBatchSize {
		end := min(i+bulkBatchSize, totalDocs)
		setup.Bulk(t, env.IngestorBulkAddr(), origDocs[i:end])
	}
	env.WaitIdle()

	streamQuery := func(limit int) string {
		return fmt.Sprintf(`service:a | limit %d`, limit)
	}

	t.Run("finalize after full stream", func(t *testing.T) {
		stream, conn, _, cancel := newStreamSearchClient(t, env)
		defer cancel()
		defer conn.Close()

		sendStreamSearchQuery(t, stream, streamQuery(totalDocs))
		// No explicit control action: the server must send the summary once the
		// data is exhausted.
		docs, summary := collectStreamData(t, stream)
		r.Len(docs, totalDocs)

		gotDocs := make([]string, 0, len(docs))
		for _, d := range docs {
			gotDocs = append(gotDocs, string(d))
		}
		wantDocs := make([]string, 0, len(origDocs))
		for _, d := range origDocs {
			wantDocs = append(wantDocs, d)
		}
		r.Equal(wantDocs, gotDocs, "streamed documents must match the ingested ones")

		r.NotNil(summary)
		r.Equal(uint64(totalDocs), summary.GetTotal(), "summary total must match the document count")
		r.Equal(seqproxyapi.ErrorCode_ERROR_CODE_NO, summary.GetError().GetCode())
	})

	t.Run("explicit finalize", func(t *testing.T) {
		stream, conn, _, cancel := newStreamSearchClient(t, env)
		defer cancel()
		defer conn.Close()

		sendStreamSearchQuery(t, stream, streamQuery(totalDocs))

		// Read until the first data batch arrives, then ask the server to
		// finalize before all data is consumed.
		var gotRecordsCount int
		finalizeSent := false
		for {
			resp, err := stream.Recv()
			r.NoError(err)

			switch v := resp.ResponseType.(type) {
			case *seqproxyapi.StreamSearchResponse_Data:
				gotRecordsCount += len(v.Data.GetBatch().GetRecords())
				if !finalizeSent {
					require.NoError(t, stream.Send(&seqproxyapi.StreamSearchRequest{
						RequestType: &seqproxyapi.StreamSearchRequest_Control{
							Control: &seqproxyapi.StreamControl{Action: seqproxyapi.ControlAction_CONTROL_ACTION_FINALIZE},
						},
					}))
					finalizeSent = true
				}
			case *seqproxyapi.StreamSearchResponse_Summary:
				r.True(finalizeSent, "got summary without finalize")
				r.Greater(gotRecordsCount, 0)
				r.Less(gotRecordsCount, totalDocs, "finalize should stop the stream before all data is sent")
				r.Equal(uint64(totalDocs), v.Summary.GetTotal(), "finalize must not lose the store-reported total")
				r.Equal(seqproxyapi.ErrorCode_ERROR_CODE_NO, v.Summary.GetError().GetCode())
				return
			}
		}
	})

	t.Run("cancel mid-stream", func(t *testing.T) {
		stream, conn, _, cancel := newStreamSearchClient(t, env)
		defer cancel()
		defer conn.Close()

		sendStreamSearchQuery(t, stream, streamQuery(totalDocs))

		// Cancel the stream as soon as the first data batch arrives, then keep
		// reading until the stream ends. The server must terminate without a summary.
		canceled := false
		for {
			resp, err := stream.Recv()
			if err != nil {
				// The canceled context kills the client side of the RPC too, so the client sees a Canceled status, not EOF.
				r.Equal(codes.Canceled, status.Code(err), "cancel must terminate the stream without a summary")
				return
			}
			switch resp.ResponseType.(type) {
			case *seqproxyapi.StreamSearchResponse_Data:
				if !canceled {
					cancel()
					canceled = true
				}
			case *seqproxyapi.StreamSearchResponse_Summary:
				r.Fail("cancel must not produce a summary")
			}
		}
	})

	t.Run("query with filter", func(t *testing.T) {
		stream, conn, _, cancel := newStreamSearchClient(t, env)
		defer cancel()
		defer conn.Close()

		sendStreamSearchQuery(t, stream, `service:a | filter service:a | limit 10`)
		docs, summary := collectStreamData(t, stream)
		r.Len(docs, 10)

		gotDocs := make([]string, 0, len(docs))
		for _, d := range docs {
			gotDocs = append(gotDocs, string(d))
		}
		wantDocs := make([]string, 0, len(origDocs))
		for _, d := range origDocs {
			wantDocs = append(wantDocs, d)
		}
		r.Equal(wantDocs[:10], gotDocs, "streamed documents must match the ingested ones")

		r.NotNil(summary)
		r.Equal(uint64(totalDocs), summary.GetTotal(), "summary total must match the document count")
		r.Equal(seqproxyapi.ErrorCode_ERROR_CODE_NO, summary.GetError().GetCode())
	})

	t.Run("aggregation stream", func(t *testing.T) {
		stream, conn, _, cancel := newStreamSearchClient(t, env)
		defer cancel()
		defer conn.Close()

		sendStreamSearchQuery(t, stream, `service:a | stats count by (trace_id)`)

		var gotBucketsCount int
		for {
			resp, err := stream.Recv()
			if err != nil {
				break
			}
			switch v := resp.ResponseType.(type) {
			case *seqproxyapi.StreamSearchResponse_Data:
				gotBucketsCount += len(v.Data.GetBatch().GetRecords())
			case *seqproxyapi.StreamSearchResponse_Summary:
				return
			}
		}
		r.Equal(totalDocs, gotBucketsCount, "each distinct `trace_id` value should produce one bucket")
	})

	t.Run("timeseries aggregation stream", func(t *testing.T) {
		// Ingest documents for a distinct service spread across two
		// minute-aligned bins so the interval(1m) stats produce separate
		// (trace_id, ts) buckets.
		base := time.Now().Truncate(time.Minute)
		bin0 := base.Add(-2 * time.Minute)
		bin1 := base.Add(-time.Minute)
		const docsPerBin = 5
		tsDocs := make([]string, 0, 2*docsPerBin)
		for i := range docsPerBin {
			tsDocs = append(
				tsDocs,
				fmt.Sprintf(`{"service":"ts", "trace_id":"t0", "ts":%q}`,
					bin0.Add(time.Duration(i)*time.Second).Format(time.RFC3339Nano),
				),
			)
		}
		for i := range docsPerBin {
			tsDocs = append(
				tsDocs,
				fmt.Sprintf(`{"service":"ts", "trace_id":"t0", "ts":%q}`,
					bin1.Add(time.Duration(i)*time.Second).Format(time.RFC3339Nano),
				),
			)
		}
		setup.Bulk(t, env.IngestorBulkAddr(), tsDocs)
		env.WaitIdle()

		stream, conn, _, cancel := newStreamSearchClient(t, env)
		defer cancel()
		defer conn.Close()

		sendStreamSearchQuery(t, stream, `service:ts | stats count by (trace_id) interval(1m)`)

		got := make(map[uint64]float64) // ts -> summed count
		var gotBuckets int
		for {
			resp, err := stream.Recv()
			if err != nil {
				break
			}
			switch v := resp.ResponseType.(type) {
			case *seqproxyapi.StreamSearchResponse_Data:
				for _, rec := range v.Data.GetBatch().GetRecords() {
					raw := rec.GetRawData()
					// [key:STRING, value:FLOAT64, ts:UINT64]
					r.Len(raw, 3)
					value := math.Float64frombits(binary.LittleEndian.Uint64(raw[1]))
					ts := binary.LittleEndian.Uint64(raw[2])
					got[ts] += value
					gotBuckets++
				}
			case *seqproxyapi.StreamSearchResponse_Summary:
				// Two minute bins, each with 5 documents -> two buckets.
				r.Equal(2, gotBuckets, "expected one bucket per minute bin")
				r.Len(got, 2, "expected two distinct ts bins")

				wantBins := []time.Time{bin0, bin1}
				for _, want := range wantBins {
					wantMID := uint64(seq.MID(seq.TimeToMID(want)))
					// Floor to the minute boundary the aggregator bins by.
					wantBin := wantMID - wantMID%uint64(seq.MID(seq.DurationToMID(time.Minute)))
					r.Contains(got, wantBin, "missing bin for %s", want)
					r.Equal(float64(docsPerBin), got[wantBin], "bin %s count mismatch", want)
				}
			}
		}
	})

	t.Run("quantile aggregation stream", func(t *testing.T) {
		const quantDocs = 10
		qDocs := make([]string, 0, quantDocs)
		for i := range quantDocs {
			qDocs = append(qDocs, fmt.Sprintf(`{"service":"q","level":%d}`, i))
		}
		setup.Bulk(t, env.IngestorBulkAddr(), qDocs)
		env.WaitIdle()

		stream, conn, _, cancel := newStreamSearchClient(t, env)
		defer cancel()
		defer conn.Close()

		sendStreamSearchQuery(t, stream, `service:q | stats quantile(level, 0, 0.5, 1) by (service)`)

		var gotRecords int
		var value float64
		var quantiles []float64
		for {
			resp, err := stream.Recv()
			if err != nil {
				break
			}
			switch v := resp.ResponseType.(type) {
			case *seqproxyapi.StreamSearchResponse_Data:
				for _, rec := range v.Data.GetBatch().GetRecords() {
					raw := rec.GetRawData()
					// [key:STRING, value:FLOAT64, quantiles:FLOAT64_ARRAY, not_exists:UINT64].
					r.Len(raw, 4)
					gotRecords++
					value = math.Float64frombits(binary.LittleEndian.Uint64(raw[1]))
					quantiles = encoding.Float64ArrayFromBytes(raw[2])
				}
			case *seqproxyapi.StreamSearchResponse_Summary:
				r.Equal(1, gotRecords, "one bucket per `service` group")
				r.Len(quantiles, 3)
				r.Equal(0.0, value)
				r.Equal(0.0, quantiles[0], "q=0 -> min")
				r.Equal(9.0, quantiles[2], "q=1 -> max")
				r.Equal(5.0, quantiles[1], "q=0.5 -> median")
				return
			}
		}
		r.Fail("expected a summary message")
	})

	t.Run("unique_count aggregation stream", func(t *testing.T) {
		const uniqLevels = 5
		const reps = 2
		uDocs := make([]string, 0, uniqLevels*reps)
		for i := range uniqLevels {
			for range reps {
				uDocs = append(uDocs, fmt.Sprintf(`{"service":"uc","level":%d}`, i))
			}
		}
		setup.Bulk(t, env.IngestorBulkAddr(), uDocs)
		env.WaitIdle()

		stream, conn, _, cancel := newStreamSearchClient(t, env)
		defer cancel()
		defer conn.Close()

		sendStreamSearchQuery(t, stream, `service:uc | stats unique_count(level) by (service)`)

		var gotRecords int
		var value float64
		for {
			resp, err := stream.Recv()
			if err != nil {
				break
			}
			switch v := resp.ResponseType.(type) {
			case *seqproxyapi.StreamSearchResponse_Data:
				for _, rec := range v.Data.GetBatch().GetRecords() {
					raw := rec.GetRawData()
					r.Len(raw, 3)
					gotRecords++
					value = math.Float64frombits(binary.LittleEndian.Uint64(raw[1]))
				}
			case *seqproxyapi.StreamSearchResponse_Summary:
				r.Equal(1, gotRecords, "one bucket per `service` group")
				r.Equal(float64(uniqLevels), value, "value = number of unique levels")
				return
			}
		}
		r.Fail("expected a summary message")
	})

	t.Run("missing query is rejected", func(t *testing.T) {
		stream, conn, _, cancel := newStreamSearchClient(t, env)
		defer cancel()
		defer conn.Close()

		require.NoError(t, stream.Send(&seqproxyapi.StreamSearchRequest{
			RequestType: &seqproxyapi.StreamSearchRequest_Control{
				Control: &seqproxyapi.StreamControl{Action: seqproxyapi.ControlAction_CONTROL_ACTION_FINALIZE},
			},
		}))
		_, err := stream.Recv()
		r.ErrorIs(err, status.Error(codes.InvalidArgument, "first message must be a search query"))
	})
}

func aggTotal(agg seq.AggregatableSamples, token string) int64 {
	return findAggBin(agg, seq.AggBin{Token: token}).Total
}

func findAggBin(agg seq.AggregatableSamples, bin seq.AggBin) *seq.AggRow {
	if len(agg.Tokens) != 1 {
		return nil
	}
	target := []byte(bin.Token)
	tokens := agg.Tokens[0].NewIter()
	var mids seq.Iter[int64]
	if agg.MIDs != nil {
		mids = agg.MIDs.NewIter()
	}
	rows := agg.Values[0].NewAggBinIter()
	for tokens.Next() {
		mid := seq.MID(consts.DummyMID)
		if mids != nil {
			mids.Next()
			mid = seq.MID(mids.Value())
		}
		rows.Next()
		c := 0
		if bin.MID < mid {
			c = -1
		} else if bin.MID > mid {
			c = 1
		}
		if c == 0 {
			c = bytes.Compare(tokens.Value(), target)
		}
		if c > 0 {
			break
		}
		if c == 0 {
			return rows.Row()
		}
	}
	return nil
}
