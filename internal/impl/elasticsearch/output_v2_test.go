package elasticsearch

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
)

// fakeES answers the client's product check on "/" and passes every _bulk
// request to bulk.
func fakeES(t *testing.T, bulk http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Elastic-Product", "Elasticsearch")
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/_bulk") {
			bulk(w, r)
			return
		}
		_, _ = w.Write([]byte(`{"version":{"number":"9.0.0","build_flavor":"default"},"tagline":"You Know, for Search"}`))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// bulkIDs returns the document ids of a _bulk request body, in order.
func bulkIDs(t *testing.T, r *http.Request) []string {
	t.Helper()
	var ids []string
	sc := bufio.NewScanner(r.Body)
	for line := 0; sc.Scan(); line++ {
		if line%2 != 0 {
			continue
		}
		var action map[string]struct {
			ID string `json:"_id"`
		}
		require.NoError(t, json.Unmarshal(sc.Bytes(), &action))
		for _, a := range action {
			ids = append(ids, a.ID)
		}
	}
	require.NoError(t, sc.Err())
	return ids
}

func newTestOutputV2(t *testing.T, conf string) *EsOutput {
	t.Helper()

	pConf, err := OutputSpecV2().ParseYAML(conf, nil)
	require.NoError(t, err)

	out, err := EsoOutputConstructor(pConf, service.MockResources())
	require.NoError(t, err)

	return out
}

//------------------------------------------------------------------------------

func TestOutputV2WholeBulkRequestFailure_(t *testing.T) {
	srv := fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"boom","status":500}`))
	})

	conf := fmt.Sprintf(`
urls: [ %s ]
index: test
id: ${! json("id") }
`, srv.URL)

	out := newTestOutputV2(t, conf)

	err := out.Connect(context.Background())
	require.NoError(t, err)

	err = out.WriteBatch(context.Background(), service.MessageBatch{
		service.NewMessage([]byte(`{"id":"a"}`)),
		service.NewMessage([]byte(`{"id":"b"}`)),
	})

	assert.ErrorContains(t, err, `[500 Internal Server Error] {"error":"boom","status":500}`)
}

func TestOutputV2BulkUnreachable_(t *testing.T) {
	srv := fakeES(t, func(w http.ResponseWriter, r *http.Request) {})

	conf := fmt.Sprintf(`
urls: [ %s ]
index: test
id: ${! json("id") }
`, srv.URL)

	out := newTestOutputV2(t, conf)

	connCtx, cancelFunc := context.WithTimeout(context.Background(), time.Second*5)
	defer cancelFunc()

	err := out.Connect(connCtx)
	require.NoError(t, err)

	err = out.WriteBatch(context.Background(), service.MessageBatch{
		service.NewMessage([]byte(`{"id":"a"}`)),
	})
	require.Error(t, err)
}

func TestOutputV2PartialBulkFailure_(t *testing.T) {
	srv := fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		var items []string
		for _, id := range bulkIDs(t, r) {
			if id == "bad" {
				items = append(items, fmt.Sprintf(`{"index":{"_id":%q,"status":400,"error":{"type":"document_parsing_exception","reason":"failed to parse"}}}`, id))
				continue
			}
			items = append(items, fmt.Sprintf(`{"index":{"_id":%q,"status":201,"result":"created"}}`, id))
		}
		_, _ = fmt.Fprintf(w, `{"errors":true,"items":[%s]}`, strings.Join(items, ","))
	})

	conf := fmt.Sprintf(`
urls: [ %s ]
index: test
id: ${! json("id") }
`, srv.URL)

	out := newTestOutputV2(t, conf)

	connCtx, cancelFunc := context.WithTimeout(context.Background(), time.Second*5)
	defer cancelFunc()

	err := out.Connect(connCtx)
	require.NoError(t, err)

	batch := service.MessageBatch{
		service.NewMessage([]byte(`{"id":"ok"}`)),
		service.NewMessage([]byte(`{"id":"bad"}`)),
	}
	indexer := batch.Index()

	err = out.WriteBatch(context.Background(), batch)
	var batchErr *service.BatchError
	require.ErrorAs(t, err, &batchErr)
	assert.Equal(t, 1, batchErr.IndexedErrors())

	failed := map[int]bool{}
	batchErr.WalkMessagesIndexedBy(indexer, func(i int, _ *service.Message, err error) bool {
		if err != nil {
			failed[i] = true
		}
		return true
	})
	assert.Equal(t, map[int]bool{1: true}, failed)
}

func TestOutputV2BulkSuccess_(t *testing.T) {
	srv := fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		var items []string
		for _, id := range bulkIDs(t, r) {
			items = append(items, fmt.Sprintf(`{"index":{"_id":%q,"status":201,"result":"created"}}`, id))
		}
		_, _ = fmt.Fprintf(w, `{"errors":false,"items":[%s]}`, strings.Join(items, ","))
	})

	conf := fmt.Sprintf(`
urls: [ %s ]
index: test
id: ${! json("id") }
`, srv.URL)

	out := newTestOutputV2(t, conf)

	connCtx, cancelFunc := context.WithTimeout(context.Background(), time.Second*5)
	defer cancelFunc()

	err := out.Connect(connCtx)
	require.NoError(t, err)

	err = out.WriteBatch(context.Background(), service.MessageBatch{
		service.NewMessage([]byte(`{"id":"a"}`)),
		service.NewMessage([]byte(`{"id":"b"}`)),
	})
	assert.NoError(t, err)
}

func TestOutputV2ContextCancelAbortsBulkRequest_(t *testing.T) {
	started := make(chan struct{})
	aborted := make(chan bool, 1)
	srv := fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		close(started)
		select {
		case <-r.Context().Done():
			aborted <- true
		case <-time.After(2 * time.Second):
			aborted <- false
		}
	})

	conf := fmt.Sprintf(`
urls: [ %s ]
index: test
id: ${! json("id") }
`, srv.URL)

	out := newTestOutputV2(t, conf)

	connCtx, cancelFunc := context.WithTimeout(context.Background(), time.Second*5)
	defer cancelFunc()

	err := out.Connect(connCtx)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-started
		cancel()
	}()

	err = out.WriteBatch(ctx, service.MessageBatch{
		service.NewMessage([]byte(`{"id":"a"}`)),
	})
	assert.ErrorContains(t, err, "context canceled")
	assert.True(t, <-aborted, "cancelling the context must abort the in-flight _bulk request")
}

//------------------------------------------------------------------------------

func TestOutputV2UpdateBodyErrors(t *testing.T) {
	srv := fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		var items []string
		for _, id := range bulkIDs(t, r) {
			items = append(items, fmt.Sprintf(`{"index":{"_id":%q,"status":201,"result":"created"}}`, id))
		}
		_, _ = fmt.Fprintf(w, `{"errors":false,"items":[%s]}`, strings.Join(items, ","))
	})

	for name, tc := range map[string]struct {
		updateBodyMapping string
		wantErr           string
	}{
		"update_body_mapping bloblang error": {
			updateBodyMapping: `update_body_mapping: 'root = throw("ERROR")'`,
			wantErr:           "update_body_mapping failed: failed assignment (line 1): ERROR",
		},
		"update_body_mapping result not JSON": {
			updateBodyMapping: `update_body_mapping: 'root = "string"'`,
			wantErr:           "update_body_mapping must return a JSON object: invalid character 's' looking for beginning of value",
		},
		"update_body_mapping result bool": {
			updateBodyMapping: `update_body_mapping: 'root = true'`,
			wantErr:           "update_body_mapping must return a JSON object, got bool",
		},
		"update_body_mapping no error": {
			updateBodyMapping: `update_body_mapping: 'root = this'`,
			wantErr:           "",
		},
		"update_body_mapping deleted": {
			updateBodyMapping: `update_body_mapping: 'root = deleted()'`,
			wantErr:           "",
		},
	} {
		t.Run(name, func(t *testing.T) {
			conf := fmt.Sprintf(`
urls: [ %s ]
index: test
id: ${! json("id") }
action: update_body_mapping
%s
`, srv.URL, tc.updateBodyMapping)

			out := newTestOutputV2(t, conf)

			connCtx, cancelFunc := context.WithTimeout(context.Background(), time.Second*5)
			defer cancelFunc()

			err := out.Connect(connCtx)
			require.NoError(t, err)

			err = out.WriteBatch(context.Background(), service.MessageBatch{
				service.NewMessage([]byte(`{"id":"a"}`)),
			})

			if tc.wantErr != "" {
				assert.ErrorContains(t, err, tc.wantErr)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestOutputV2UpdateMappingErrorFailsOnlyThatMessage(t *testing.T) {
	srv := fakeES(t, func(w http.ResponseWriter, r *http.Request) {
		var items []string
		for _, id := range bulkIDs(t, r) {
			items = append(items, fmt.Sprintf(`{"index":{"_id":%q,"status":201,"result":"created"}}`, id))
		}
		_, _ = fmt.Fprintf(w, `{"errors":false,"items":[%s]}`, strings.Join(items, ","))
	})

	conf := fmt.Sprintf(`
urls: [ %s ]
index: test
id: ${! json("id") }
action: update_body_mapping
update_body_mapping: |
    if this.id == "bad" {
      throw("ERROR")
    }
`, srv.URL)

	out := newTestOutputV2(t, conf)

	connCtx, cancelFunc := context.WithTimeout(context.Background(), time.Second*5)
	defer cancelFunc()

	err := out.Connect(connCtx)
	require.NoError(t, err)

	batch := service.MessageBatch{
		service.NewMessage([]byte(`{"id":"ok"}`)),
		service.NewMessage([]byte(`{"id":"bad"}`)),
	}
	indexer := batch.Index()

	err = out.WriteBatch(context.Background(), batch)
	var batchErr *service.BatchError
	require.ErrorAs(t, err, &batchErr)
	assert.Equal(t, 1, batchErr.IndexedErrors())

	failed := map[int]error{}
	batchErr.WalkMessagesIndexedBy(indexer, func(i int, _ *service.Message, err error) bool {
		if err != nil {
			failed[i] = err
		}
		return true
	})
	assert.Len(t, failed, 1)
	assert.ErrorContains(t, failed[1], "update_body_mapping failed: failed assignment (line 1): ERROR")
}
