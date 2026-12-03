package opensearch_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	os "github.com/opensearch-project/opensearch-go/v5"
	osapi "github.com/opensearch-project/opensearch-go/v5/opensearchapi"

	"github.com/ory/dockertest/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/internal/impl/opensearch"
	_ "github.com/warpstreamlabs/bento/public/components/pure"
	"github.com/warpstreamlabs/bento/public/service"
	"github.com/warpstreamlabs/bento/public/service/integration"
)

func outputFromConf(t testing.TB, confStr string, args ...any) *opensearch.Output {
	t.Helper()

	pConf, err := opensearch.OutputSpec().ParseYAML(fmt.Sprintf(confStr, args...), nil)
	require.NoError(t, err)

	o, err := opensearch.OutputFromParsed(pConf, service.MockResources())
	require.NoError(t, err)

	return o
}

func TestIntegration(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	pool := dockertest.NewPoolT(t, "", dockertest.WithMaxWait(time.Second*60))

	resource, err := pool.Run(t.Context(), "opensearchproject/opensearch",
		dockertest.WithTag("latest"),
		dockertest.WithEnv([]string{
			"discovery.type=single-node",
			"DISABLE_SECURITY_PLUGIN=true",
		}),
		dockertest.WithoutReuse(),
	)
	if err != nil {
		t.Fatalf("Could not start resource: %s", err)
	}

	urls := []string{fmt.Sprintf("http://127.0.0.1:%v", resource.GetPort("9200/tcp"))}

	var client *osapi.Client
	if err = pool.Retry(t.Context(), 0, func() error {
		var cerr error
		client, cerr = osapi.NewClient(osapi.Config{Client: os.Config{
			Addresses: urls,
			Transport: http.DefaultTransport,
			// HACK: Discovery would route to the container's internal publish_address.
			DiscoverNodesOnStart:  new(false),
			DiscoverNodesInterval: -1,
		}})
		if cerr != nil {
			return cerr
		}
		_, cerr = client.Info(t.Context(), nil)
		return cerr
	}); err != nil {
		t.Fatalf("Could not connect to docker resource: %s", err)
	}

	index := `{
	"settings":{
		"number_of_shards": 1,
		"number_of_replicas": 0
	},
	"mappings":{
		"properties": {
			"user":{
				"type":"keyword"
			},
			"message":{
				"type":"text",
				"store": true,
				"fielddata": true
			}
		}
	}
}`
	for _, name := range []string{"test_conn_index", "test_conn_index_2"} {
		_, err = client.Indices.Create(t.Context(), osapi.IndicesCreateReq{
			Index:      name,
			BodyReader: strings.NewReader(index),
		})
		require.NoError(t, err)
	}

	// Create index template for data stream
	template := `{
	"index_patterns": ["test_datastream*"],
	"data_stream": {},
	"priority": 100,
	"template": {
		"settings": {
			"number_of_shards": 1,
			"number_of_replicas": 0
		},
		"mappings": {
			"properties": {
				"@timestamp": {
					"type": "date"
				},
				"user": {
					"type": "keyword"
				},
				"message": {
					"type": "text",
					"store": true,
					"fielddata": true
				}
			}
		}
	}
}`
	_, err = client.Indices.PutIndexTemplate(t.Context(), osapi.IndicesPutIndexTemplateReq{
		Name:       "test_datastream_template",
		BodyReader: strings.NewReader(template),
	})
	require.NoError(t, err)

	_, err = client.Indices.CreateDataStream(t.Context(), osapi.IndicesCreateDataStreamReq{
		Name: "test_datastream",
	})
	require.NoError(t, err)

	t.Run("TestOpenSearchNoIndex", func(te *testing.T) {
		testOpenSearchNoIndex(urls, client, te)
	})

	t.Run("TestOpenSearchParallelWrites", func(te *testing.T) {
		testOpenSearchParallelWrites(urls, client, te)
	})

	t.Run("TestOpenSearchErrorHandling", func(te *testing.T) {
		testOpenSearchErrorHandling(urls, client, te)
	})

	t.Run("TestOpenSearchConnect", func(te *testing.T) {
		testOpenSearchConnect(urls, client, te)
	})

	t.Run("TestOpenSearchIndexInterpolation", func(te *testing.T) {
		testOpenSearchIndexInterpolation(urls, client, te)
	})

	t.Run("TestOpenSearchBatch", func(te *testing.T) {
		testOpenSearchBatch(urls, client, te)
	})

	t.Run("TestOpenSearchBatchDelete", func(te *testing.T) {
		testOpenSearchBatchDelete(urls, client, te)
	})

	t.Run("TestOpenSearchBatchIDCollision", func(te *testing.T) {
		testOpenSearchBatchIDCollision(urls, client, te)
	})

	t.Run("TestOpenSearchDataStream", func(te *testing.T) {
		testOpenSearchDataStream(urls, client, te)
	})

	t.Run("TestOpenSearchBatchCreate", func(te *testing.T) {
		testOpenSearchBatchCreate(urls, client, te)
	})

	t.Run("TestOpenSearchInterruptWrite", func(te *testing.T) {
		testOpenSearchInterruptWrite(urls, te)
	})
}

func testOpenSearchNoIndex(urls []string, client *osapi.Client, t *testing.T) {
	ctx, done := context.WithTimeout(context.Background(), time.Second*30)
	defer done()

	m := outputFromConf(t, `
index: does_not_exist
id: 'foo-${!count("noIndexTest")}'
urls: %v
action: index
`, urls)

	require.NoError(t, m.Connect(ctx))
	defer func() {
		require.NoError(t, m.Close(ctx))
	}()

	require.NoError(t, m.WriteBatch(ctx, service.MessageBatch{
		service.NewMessage([]byte(`{"message":"hello world","user":"1"}`)),
	}))

	require.NoError(t, m.WriteBatch(ctx, service.MessageBatch{
		service.NewMessage([]byte(`{"message":"hello world","user":"2"}`)),
		service.NewMessage([]byte(`{"message":"hello world","user":"3"}`)),
	}))

	for i := range 3 {
		id := fmt.Sprintf("foo-%v", i+1)
		_, err := client.Document.Get(ctx, osapi.GetReq{Index: "does_not_exist", ID: id})
		require.NoError(t, err, id)
	}
}

func testOpenSearchParallelWrites(urls []string, client *osapi.Client, t *testing.T) {
	ctx, done := context.WithTimeout(context.Background(), time.Second*30)
	defer done()

	m := outputFromConf(t, `
index: new_index_parallel_writes
id: '${!json("key")}'
urls: %v
action: index
`, urls)

	require.NoError(t, m.Connect(ctx))
	defer func() {
		require.NoError(t, m.Close(ctx))
	}()

	N := 10

	startChan := make(chan struct{})
	wg := sync.WaitGroup{}
	wg.Add(N)

	docs := map[string]string{}

	for i := range N {
		str := fmt.Sprintf(`{"key":"doc-%v","message":"foobar"}`, i)
		docs[fmt.Sprintf("doc-%v", i)] = str
		go func(content string) {
			<-startChan
			assert.NoError(t, m.WriteBatch(ctx, service.MessageBatch{
				service.NewMessage([]byte(content)),
			}))
			wg.Done()
		}(str)
	}

	close(startChan)
	wg.Wait()

	for id, exp := range docs {
		res, err := client.Document.Get(ctx, osapi.GetReq{Index: "new_index_parallel_writes", ID: id})
		require.NoError(t, err, id)
		assert.JSONEq(t, exp, string(res.Source))
	}
}

func testOpenSearchErrorHandling(urls []string, client *osapi.Client, t *testing.T) {
	ctx, done := context.WithTimeout(context.Background(), time.Second*30)
	defer done()

	m := outputFromConf(t, `
index: test_conn_index?
id: 'foo-static'
urls: %v
action: index
`, urls)

	require.NoError(t, m.Connect(ctx))
	defer func() {
		require.NoError(t, m.Close(ctx))
	}()

	require.Error(t, m.WriteBatch(ctx, service.MessageBatch{
		service.NewMessage([]byte(`{"message":true}`)),
	}))

	require.Error(t, m.WriteBatch(ctx, service.MessageBatch{
		service.NewMessage([]byte(`{"message":"foo"}`)),
		service.NewMessage([]byte(`{"message":"bar"}`)),
	}))
}

func testOpenSearchConnect(urls []string, client *osapi.Client, t *testing.T) {
	ctx, done := context.WithTimeout(context.Background(), time.Second*30)
	defer done()

	m := outputFromConf(t, `
index: test_conn_index
id: 'foo-${!count("foo")}'
urls: %v
action: index
`, urls)

	require.NoError(t, m.Connect(ctx))
	defer func() {
		require.NoError(t, m.Close(ctx))
	}()

	N := 10

	var testMsgs [][]byte
	for i := range N {
		testData := fmt.Appendf(nil, `{"message":"hello world","user":"%v"}`, i)
		testMsgs = append(testMsgs, testData)
	}
	for i := range N {
		require.NoError(t, m.WriteBatch(ctx, service.MessageBatch{
			service.NewMessage(testMsgs[i]),
		}))
	}
	for i := range N {
		id := fmt.Sprintf("foo-%v", i+1)
		res, err := client.Document.Get(ctx, osapi.GetReq{Index: "test_conn_index", ID: id})
		require.NoError(t, err, id)
		assert.JSONEq(t, string(testMsgs[i]), string(res.Source))
	}
}

func testOpenSearchIndexInterpolation(urls []string, client *osapi.Client, t *testing.T) {
	ctx, done := context.WithTimeout(context.Background(), time.Second*30)
	defer done()

	m := outputFromConf(t, `
index: ${! @index }
id: 'bar-${!count("bar")}'
urls: %v
action: index
`, urls)

	require.NoError(t, m.Connect(ctx))
	defer func() {
		require.NoError(t, m.Close(ctx))
	}()

	N := 10

	testMsgs := [][]byte{}
	for i := range N {
		testMsgs = append(testMsgs, fmt.Appendf(nil, `{"message":"hello world","user":"%v"}`, i))
	}
	for i := range N {
		msg := service.NewMessage(testMsgs[i])
		msg.MetaSetMut("index", "test_conn_index")
		require.NoError(t, m.WriteBatch(ctx, service.MessageBatch{msg}))
	}
	for i := range N {
		id := fmt.Sprintf("bar-%v", i+1)
		res, err := client.Document.Get(ctx, osapi.GetReq{Index: "test_conn_index", ID: id})
		require.NoError(t, err, id)
		assert.JSONEq(t, string(testMsgs[i]), string(res.Source))
	}
}

func testOpenSearchBatch(urls []string, client *osapi.Client, t *testing.T) {
	ctx, done := context.WithTimeout(context.Background(), time.Second*30)
	defer done()

	m := outputFromConf(t, `
index: ${! @index }
id: 'baz-${!count("baz")}'
urls: %v
action: index
`, urls)

	require.NoError(t, m.Connect(ctx))
	defer func() {
		require.NoError(t, m.Close(ctx))
	}()

	N := 10

	var testMsg [][]byte
	var testBatch service.MessageBatch
	for i := range N {
		testMsg = append(testMsg, fmt.Appendf(nil, `{"message":"hello world","user":"%v"}`, i))
		testBatch = append(testBatch, service.NewMessage(testMsg[i]))
		testBatch[i].MetaSetMut("index", "test_conn_index")
	}

	require.NoError(t, m.WriteBatch(ctx, testBatch))

	for i := range N {
		id := fmt.Sprintf("baz-%v", i+1)
		res, err := client.Document.Get(ctx, osapi.GetReq{Index: "test_conn_index", ID: id})
		require.NoError(t, err, id)
		assert.JSONEq(t, string(testMsg[i]), string(res.Source))
	}
}

func testOpenSearchBatchDelete(urls []string, client *osapi.Client, t *testing.T) {
	ctx, done := context.WithTimeout(context.Background(), time.Second*30)
	defer done()

	m := outputFromConf(t, `
index: test_conn_index
id: ${! @elastic_id }
urls: %v
action: ${! @elastic_action }
`, urls)

	require.NoError(t, m.Connect(ctx))
	defer func() {
		require.NoError(t, m.Close(ctx))
	}()

	N := 10

	var testMsg [][]byte
	var testBatch service.MessageBatch
	for i := range N {
		id := fmt.Sprintf("buz-%v", i+1)
		testMsg = append(testMsg, fmt.Appendf(nil, `{"message":"hello world","user":"%v"}`, i))
		testBatch = append(testBatch, service.NewMessage(testMsg[i]))
		testBatch[i].MetaSetMut("elastic_action", "index")
		testBatch[i].MetaSetMut("elastic_id", id)
	}

	require.NoError(t, m.WriteBatch(ctx, testBatch))

	for i := range N {
		id := fmt.Sprintf("buz-%v", i+1)
		res, err := client.Document.Get(ctx, osapi.GetReq{Index: "test_conn_index", ID: id})
		require.NoError(t, err, id)
		assert.JSONEq(t, string(testMsg[i]), string(res.Source))
	}

	// Set elastic_action to deleted for some message parts
	for i := N / 2; i < N; i++ {
		testBatch[i].MetaSetMut("elastic_action", "delete")
	}

	require.NoError(t, m.WriteBatch(ctx, testBatch))

	for i := range N {
		id := fmt.Sprintf("buz-%v", i+1)

		partAction, _ := testBatch[i].MetaGet("elastic_action")
		if partAction == "delete" {
			res, err := client.Document.Get(ctx, osapi.GetReq{Index: "test_conn_index", ID: id})
			require.Error(t, err, id)
			assert.Equal(t, http.StatusNotFound, res.Inspect().Response.StatusCode, id)
		} else {
			res, err := client.Document.Get(ctx, osapi.GetReq{Index: "test_conn_index", ID: id})
			require.NoError(t, err, id)
			assert.JSONEq(t, string(testMsg[i]), string(res.Source))
		}
	}

	// Test deleting a non-existing document
	m2 := outputFromConf(t, `
index: test_conn_index
id: 'non-existing-id'
urls: %v
action: delete
`, urls)

	require.NoError(t, m2.Connect(ctx))
	defer func() {
		require.NoError(t, m2.Close(ctx))
	}()

	require.Error(t, m2.WriteBatch(ctx, service.MessageBatch{
		service.NewMessage([]byte{}),
	}))

	// Verify the document was not found
	res, err := client.Document.Get(ctx, osapi.GetReq{Index: "test_conn_index", ID: "non-existing-id"})
	require.Error(t, err, "non-existing-id")
	assert.Equal(t, http.StatusNotFound, res.Inspect().Response.StatusCode, "non-existing-id")
}

func testOpenSearchBatchIDCollision(urls []string, client *osapi.Client, t *testing.T) {
	ctx, done := context.WithTimeout(context.Background(), time.Second*30)
	defer done()

	m := outputFromConf(t, `
index: ${! @index }
id: 'bar-id'
urls: %v
action: index
`, urls)

	require.NoError(t, m.Connect(ctx))
	defer func() {
		require.NoError(t, m.Close(ctx))
	}()

	testMsg := [][]byte{
		[]byte(`{"message":"hello world","user":"0"}`),
		[]byte(`{"message":"hello world","user":"1"}`),
	}
	testBatch := service.MessageBatch{
		service.NewMessage(testMsg[0]),
		service.NewMessage(testMsg[1]),
	}

	testBatch[0].MetaSetMut("index", "test_conn_index")
	testBatch[1].MetaSetMut("index", "test_conn_index_2")

	require.NoError(t, m.WriteBatch(ctx, testBatch))

	for i := range 2 {
		index, _ := testBatch[i].MetaGet("index")
		res, err := client.Document.Get(ctx, osapi.GetReq{Index: index, ID: "bar-id"})
		require.NoError(t, err, "bar-id")
		assert.JSONEq(t, string(testMsg[i]), string(res.Source))
	}

	// testing sequential updates to a document created above
	m2 := outputFromConf(t, `
index: test_conn_index
id: 'bar-id'
urls: %v
action: update
`, urls)

	require.NoError(t, m2.Connect(ctx))
	defer func() {
		require.NoError(t, m2.Close(ctx))
	}()

	testBatch = service.MessageBatch{
		service.NewMessage([]byte(`{"doc":{"message":"goodbye"}}`)),
		service.NewMessage([]byte(`{"doc":{"user": "updated"}}`)),
	}
	require.NoError(t, m2.WriteBatch(ctx, testBatch))

	var source map[string]any
	res, err := client.Document.Get(ctx, osapi.GetReq{Index: "test_conn_index", ID: "bar-id"})
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(res.Source, &source))

	assert.Equal(t, "updated", source["user"])
	assert.Equal(t, "goodbye", source["message"])
}

func testOpenSearchDataStream(urls []string, client *osapi.Client, t *testing.T) {
	ctx, done := context.WithTimeout(context.Background(), time.Second*30)
	defer done()

	m := outputFromConf(t, `
index: test_datastream
id: 'doc-${!count("datastream")}'
urls: %v
action: create
`, urls)

	require.NoError(t, m.Connect(ctx))
	defer func() {
		require.NoError(t, m.Close(ctx))
	}()

	N := 10

	var testBatch service.MessageBatch
	for i := range N {
		testData := fmt.Appendf(nil, `{"@timestamp":"%s","message":"hello world","user":"%v"}`, time.Now().UTC().Format(time.RFC3339), i)
		testBatch = append(testBatch, service.NewMessage(testData))
	}

	err := m.WriteBatch(ctx, testBatch)
	require.NoError(t, err, "Failed to write batch to data stream")

	_, err = client.Indices.Refresh(ctx, &osapi.IndicesRefreshReq{
		Indices: []string{"test_datastream"},
	})
	require.NoError(t, err, "Failed to refresh data stream")

	// No query body means match_all.
	searchRes, err := client.Search(ctx, &osapi.SearchReq{
		Indices: []string{"test_datastream"},
	})
	require.NoError(t, err)

	// Verify the number of hits matches the number of messages sent
	assert.Len(t, searchRes.Hits.Hits, N, "Expected %d documents in the data stream", N)
}

func testOpenSearchBatchCreate(urls []string, client *osapi.Client, t *testing.T) {
	ctx, done := context.WithTimeout(context.Background(), time.Second*30)
	defer done()

	o := outputFromConf(t, `
index: test_index
id: ${! @id }
urls: %v
action: index
`, urls)

	require.NoError(t, o.Connect(ctx))
	defer func() {
		require.NoError(t, o.Close(ctx))
	}()

	testMsg := [][]byte{
		[]byte(`{"message":"hello world","user":"0"}`),
		[]byte(`{"message":"hello world","user":"1"}`),
	}
	testBatch := service.MessageBatch{
		service.NewMessage(testMsg[0]),
		service.NewMessage(testMsg[1]),
	}

	testBatch[0].MetaSetMut("id", "0")
	testBatch[1].MetaSetMut("id", "1")

	require.NoError(t, o.WriteBatch(ctx, testBatch))

	for i := range 2 {
		res, err := client.Document.Get(ctx, osapi.GetReq{Index: "test_index", ID: strconv.Itoa(i)})
		require.NoError(t, err, strconv.Itoa(i))
		assert.JSONEq(t, string(testMsg[i]), string(res.Source))
	}

	// test successful create action:
	o2 := outputFromConf(t, `
index: test_index
id: '3'
urls: %v
action: create
`, urls)

	require.NoError(t, o2.Connect(ctx))
	defer func() {
		require.NoError(t, o2.Close(ctx))
	}()

	testBatch = service.MessageBatch{
		service.NewMessage([]byte(`{"message":"hello world","user":"3"}`)),
	}
	require.NoError(t, o2.WriteBatch(ctx, testBatch))

	var doc struct {
		Message string `json:"message"`
		User    string `json:"user"`
	}
	res, err := client.Document.Get(ctx, osapi.GetReq{Index: "test_index", ID: "3"})
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(res.Source, &doc))
	assert.Equal(t, "3", doc.User)
	assert.Equal(t, "hello world", doc.Message)

	// test create action on existing doc:
	o3 := outputFromConf(t, `
index: test_index
id: '3'
urls: %v
action: create
`, urls)

	require.NoError(t, o3.Connect(ctx))
	defer func() {
		require.NoError(t, o3.Close(ctx))
	}()

	testBatch = service.MessageBatch{
		service.NewMessage([]byte(`{"message":"hello world","user":"3"}`)),
	}
	err = o3.WriteBatch(ctx, testBatch)
	require.ErrorContains(t, err, "document already exists")
}

func testOpenSearchInterruptWrite(urls []string, t *testing.T) {
	ctx, done := context.WithTimeout(context.Background(), time.Second*30)
	defer done()

	m := outputFromConf(t, `
index: does_not_exist
id: 'foo-${!count("interruptWriteTest")}'
urls: %v
action: index
`, urls)

	require.NoError(t, m.Connect(ctx))
	defer func() {
		require.NoError(t, m.Close(ctx))
	}()

	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	err := m.WriteBatch(cancelCtx, service.MessageBatch{
		service.NewMessage([]byte(`{"message":"hello world","user":"1"}`)),
	})
	require.ErrorIs(t, err, context.Canceled)
}
