package elasticsearch

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
)

type bulkAction struct {
	Op       string
	Index    string
	ID       string
	Pipeline string
	Routing  string
}

func TestOutputInterpolatesPerMessage(t *testing.T) {
	var mut sync.Mutex
	var requests [][]bulkAction

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if !strings.HasSuffix(r.URL.Path, "/_bulk") {
			_, _ = w.Write([]byte(`{}`))
			return
		}

		var actions []bulkAction
		sc := bufio.NewScanner(r.Body)
		for sc.Scan() {
			var line map[string]struct {
				Index    string `json:"_index"`
				ID       string `json:"_id"`
				Pipeline string `json:"pipeline"`
				Routing  string `json:"routing"`
			}
			if err := json.Unmarshal(sc.Bytes(), &line); err != nil {
				continue
			}
			for op, meta := range line {
				switch op {
				case "index", "create", "update", "delete":
					actions = append(actions, bulkAction{op, meta.Index, meta.ID, meta.Pipeline, meta.Routing})
				}
			}
		}

		mut.Lock()
		requests = append(requests, actions)
		mut.Unlock()

		_, _ = w.Write([]byte(`{"errors":false,"items":[]}`))
	}))
	t.Cleanup(srv.Close)

	newOutput := func(t *testing.T) *Output {
		t.Helper()
		pConf, err := OutputSpec().ParseYAML(fmt.Sprintf(`
urls: [ %q ]
sniff: false
healthcheck: false
action: ${! meta("action") }
index: idx-${! meta("idx").not_null() }
id: id-${! meta("n") }
pipeline: pipe-${! meta("n") }
routing: route-${! meta("n") }
`, srv.URL), nil)
		require.NoError(t, err)

		out, err := OutputFromParsed(pConf, service.MockResources())
		require.NoError(t, err)
		require.NoError(t, out.Connect(context.Background()))
		return out
	}

	newMsg := func(action string, n int, idx any) *service.Message {
		m := service.NewMessage([]byte(fmt.Sprintf(`{"doc":%v}`, n)))
		m.MetaSetMut("action", action)
		m.MetaSetMut("n", n)
		if idx != nil {
			m.MetaSetMut("idx", idx)
		}
		return m
	}

	t.Run("each request resolves its own fields in order", func(t *testing.T) {
		mut.Lock()
		requests = nil
		mut.Unlock()

		require.NoError(t, newOutput(t).WriteBatch(context.Background(), service.MessageBatch{
			newMsg("index", 1, "a"),
			newMsg("delete", 2, "b"),
			newMsg("create", 3, "c"),
		}))

		mut.Lock()
		defer mut.Unlock()
		require.Len(t, requests, 1)
		assert.Equal(t, []bulkAction{
			{"index", "idx-a", "id-1", "pipe-1", "route-1"},
			{"delete", "idx-b", "id-2", "", "route-2"},
			{"create", "idx-c", "id-3", "pipe-3", "route-3"},
		}, requests[0])
	})

	t.Run("a failing interpolation fails the batch before sending", func(t *testing.T) {
		mut.Lock()
		requests = nil
		mut.Unlock()

		require.Error(t, newOutput(t).WriteBatch(context.Background(), service.MessageBatch{
			newMsg("index", 1, "a"),
			newMsg("index", 2, nil),
			newMsg("index", 3, "c"),
		}))

		mut.Lock()
		defer mut.Unlock()
		assert.Empty(t, requests)
	})
}
