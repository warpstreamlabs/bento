package opensearch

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
	Op      string
	Index   string
	ID      string
	Routing string
	Body    string
}

func TestOutputInterpolatesPerMessage(t *testing.T) {
	var mut sync.Mutex
	var actions []bulkAction

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if !strings.HasSuffix(r.URL.Path, "/_bulk") {
			_, _ = w.Write([]byte(`{}`))
			return
		}

		var got []bulkAction
		var lines []string
		sc := bufio.NewScanner(r.Body)
		for sc.Scan() {
			lines = append(lines, sc.Text())
		}
		for li := 0; li < len(lines); li++ {
			var line map[string]struct {
				Index   string `json:"_index"`
				ID      string `json:"_id"`
				Routing string `json:"routing"`
			}
			if err := json.Unmarshal([]byte(lines[li]), &line); err != nil {
				continue
			}
			for op, meta := range line {
				switch op {
				case "index", "create", "update", "delete":
					body := ""
					if op != "delete" && li+1 < len(lines) {
						body = lines[li+1]
					}
					got = append(got, bulkAction{op, meta.Index, meta.ID, meta.Routing, body})
					if op != "delete" {
						li++
					}
				}
			}
		}

		mut.Lock()
		actions = append(actions, got...)
		mut.Unlock()

		items := make([]string, len(got))
		for i, a := range got {
			items[i] = fmt.Sprintf(`{%q:{"_index":%q,"_id":%q,"status":200}}`, a.Op, a.Index, a.ID)
		}
		_, _ = fmt.Fprintf(w, `{"errors":false,"items":[%v]}`, strings.Join(items, ","))
	}))
	t.Cleanup(srv.Close)

	newOutput := func(t *testing.T) *Output {
		t.Helper()
		pConf, err := OutputSpec().ParseYAML(fmt.Sprintf(`
urls: [ %q ]
action: ${! meta("action") }
index: idx-${! meta("idx").not_null() }
id: id-${! meta("n") }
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

	t.Run("each request resolves its own fields", func(t *testing.T) {
		mut.Lock()
		actions = nil
		mut.Unlock()

		require.NoError(t, newOutput(t).WriteBatch(context.Background(), service.MessageBatch{
			newMsg("index", 1, "a"),
			newMsg("delete", 2, "b"),
			newMsg("create", 3, "c"),
		}))

		mut.Lock()
		defer mut.Unlock()
		// Bulk items may be flushed by several workers, so only the set of
		// resolved requests is stable, not their order on the wire.
		assert.ElementsMatch(t, []bulkAction{
			{"index", "idx-a", "id-1", "route-1", `{"doc":1}`},
			{"delete", "idx-b", "id-2", "route-2", ""},
			{"create", "idx-c", "id-3", "route-3", `{"doc":3}`},
		}, actions)
	})

	t.Run("a failing interpolation fails the batch before sending", func(t *testing.T) {
		mut.Lock()
		actions = nil
		mut.Unlock()

		require.Error(t, newOutput(t).WriteBatch(context.Background(), service.MessageBatch{
			newMsg("index", 1, "a"),
			newMsg("index", 2, nil),
			newMsg("index", 3, "c"),
		}))

		mut.Lock()
		defer mut.Unlock()
		assert.Empty(t, actions)
	})
}
