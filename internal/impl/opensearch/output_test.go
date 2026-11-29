package opensearch_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
)

func TestWriteBatchCancelsInFlightBulkRequest(t *testing.T) {
	started := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/_bulk" {
			http.NotFound(w, r)
			return
		}
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			return
		}
		started <- struct{}{}
		select {
		case <-r.Context().Done():
			cancelled <- struct{}{}
		case <-release:
		}
	}))
	defer server.Close()
	defer close(release)

	o := outputFromConf(t, "index: test\nid: doc\nurls: [%q]\naction: index\n", server.URL)
	require.NoError(t, o.Connect(t.Context()))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	// Exceed the 5 MB flush threshold so a worker sends the request using
	// the indexer context, before Close can flush using the batch context.
	payload := []byte(`{"value":"` + strings.Repeat("x", 6<<20) + `"}`)
	done := make(chan error, 1)
	go func() {
		done <- o.WriteBatch(ctx, service.MessageBatch{service.NewMessage(payload)})
	}()

	select {
	case <-started:
	case err := <-done:
		t.Fatalf("WriteBatch returned before the server received the bulk request: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("server did not receive the bulk request")
	}

	cancel()
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("server did not observe cancellation of the in-flight bulk request")
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("WriteBatch did not return after cancellation")
	}
}

// cancelOnFirstErr lets cancellation race with worker startup after WriteBatch
// has sampled an active context in its early error check.
type cancelOnFirstErr struct {
	context.Context
	startCancellation chan struct{}
	once              sync.Once
}

func (c *cancelOnFirstErr) Err() error {
	err := c.Context.Err()
	c.once.Do(func() { close(c.startCancellation) })
	return err
}

func TestWriteBatchCancellationDuringIndexerStartup(t *testing.T) {
	previous := runtime.GOMAXPROCS(2)
	defer runtime.GOMAXPROCS(previous)

	o := outputFromConf(t, "index: test\nid: doc\nurls: [http://localhost:9200]\naction: index\n")
	require.NoError(t, o.Connect(t.Context()))
	for range 50 {
		ctx, cancel := context.WithCancel(t.Context())
		startCancellation := make(chan struct{})
		cancelled := make(chan struct{})
		go func() {
			defer close(cancelled)
			select {
			case <-startCancellation:
			case <-ctx.Done():
			}
			cancel()
		}()
		// An empty batch exercises the constructor without issuing HTTP requests.
		err := o.WriteBatch(&cancelOnFirstErr{Context: ctx, startCancellation: startCancellation}, nil)
		cancel()
		<-cancelled
		if err != nil {
			require.ErrorIs(t, err, context.Canceled)
		}
	}
}
