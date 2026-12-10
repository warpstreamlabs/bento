package io_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/internal/api"
	"github.com/warpstreamlabs/bento/internal/component/input"
	"github.com/warpstreamlabs/bento/internal/component/metrics"
	"github.com/warpstreamlabs/bento/internal/component/testutil"
	"github.com/warpstreamlabs/bento/internal/log"
	"github.com/warpstreamlabs/bento/internal/manager"
	"github.com/warpstreamlabs/bento/internal/manager/mock"
	"github.com/warpstreamlabs/bento/internal/message"
	"github.com/warpstreamlabs/bento/internal/transaction"

	_ "github.com/warpstreamlabs/bento/public/components/pure"
)

type apiRegGorillaMutWrapper struct {
	mut *mux.Router
}

func (a apiRegGorillaMutWrapper) RegisterEndpoint(path, desc string, h http.HandlerFunc) {
	api.GetMuxRoute(a.mut, path).Handler(h)
}

func TestHTTPBasic(t *testing.T) {
	tCtx, done := context.WithTimeout(context.Background(), time.Minute)
	defer done()

	t.Parallel()

	nTestLoops := 100

	reg := apiRegGorillaMutWrapper{mut: mux.NewRouter()}
	mgr, err := manager.New(manager.ResourceConfig{}, manager.OptSetAPIReg(reg))
	require.NoError(t, err)

	conf := parseYAMLInputConf(t, `
http_server:
  path: /testpost
`)

	h, err := mgr.NewInput(conf)
	require.NoError(t, err)

	server := httptest.NewServer(reg.mut)
	defer server.Close()

	// Test both single and multipart messages.
	for i := range nTestLoops {
		testStr := fmt.Sprintf("test%v", i)
		testResponse := fmt.Sprintf("response%v", i)
		// Send it as single part
		go func(input, output string) {
			res, err := http.Post(
				server.URL+"/testpost",
				"application/octet-stream",
				bytes.NewBufferString(input),
			)
			if err != nil {
				t.Error(err)
			} else if res.StatusCode != 200 {
				t.Errorf("Wrong error code returned: %v", res.StatusCode)
			}
			resBytes, err := io.ReadAll(res.Body)
			if err != nil {
				t.Error(err)
			}
			if exp, act := output, string(resBytes); exp != act {
				t.Errorf("Wrong sync response: %v != %v", act, exp)
			}
		}(testStr, testResponse)

		var ts message.Transaction
		select {
		case ts = <-h.TransactionChan():
			if res := string(ts.Payload.Get(0).AsBytes()); res != testStr {
				t.Errorf("Wrong result, %v != %v", ts.Payload, res)
			}
			ts.Payload.Get(0).SetBytes([]byte(testResponse))
			require.NoError(t, transaction.SetAsResponse(ts.Payload))
		case <-time.After(time.Second):
			t.Error("Timed out waiting for message")
		}
		require.NoError(t, ts.Ack(tCtx, nil))
	}

	// Test MIME multipart parsing, as defined in RFC 2046
	for i := range nTestLoops {
		partOne := fmt.Sprintf("test%v part one", i)
		partTwo := fmt.Sprintf("test%v part two", i)

		testStr := fmt.Sprintf(
			"--foo\r\n"+
				"Content-Type: application/octet-stream\r\n\r\n"+
				"%v\r\n"+
				"--foo\r\n"+
				"Content-Type: application/octet-stream\r\n\r\n"+
				"%v\r\n"+
				"--foo--\r\n",
			partOne, partTwo)

		// Send it as multi part
		go func() {
			if res, err := http.Post(
				server.URL+"/testpost",
				"multipart/mixed; boundary=foo",
				bytes.NewBufferString(testStr),
			); err != nil {
				t.Error(err)
			} else if res.StatusCode != 200 {
				t.Errorf("Wrong error code returned: %v", res.StatusCode)
			}
		}()

		var ts message.Transaction
		select {
		case ts = <-h.TransactionChan():
			if exp, actual := 2, ts.Payload.Len(); exp != actual {
				t.Errorf("Wrong number of parts: %v != %v", actual, exp)
			} else if exp, actual := partOne, string(ts.Payload.Get(0).AsBytes()); exp != actual {
				t.Errorf("Wrong result, %v != %v", actual, exp)
			} else if exp, actual := partTwo, string(ts.Payload.Get(1).AsBytes()); exp != actual {
				t.Errorf("Wrong result, %v != %v", actual, exp)
			}
		case <-time.After(time.Second):
			t.Error("Timed out waiting for message")
		}
		require.NoError(t, ts.Ack(tCtx, nil))
	}

	// Test requests without content-type
	client := &http.Client{}

	for i := range nTestLoops {
		testStr := fmt.Sprintf("test%v", i)
		testResponse := fmt.Sprintf("response%v", i)
		// Send it as single part
		go func(input, output string) {
			req, err := http.NewRequest(
				"POST", server.URL+"/testpost", bytes.NewBufferString(input))
			if err != nil {
				t.Error(err)
			}
			res, err := client.Do(req)
			if err != nil {
				t.Error(err)
			} else if res.StatusCode != 200 {
				t.Errorf("Wrong error code returned: %v", res.StatusCode)
			}
			resBytes, err := io.ReadAll(res.Body)
			if err != nil {
				t.Error(err)
			}
			if exp, act := output, string(resBytes); exp != act {
				t.Errorf("Wrong sync response: %v != %v", act, exp)
			}
		}(testStr, testResponse)

		var ts message.Transaction
		select {
		case ts = <-h.TransactionChan():
			if res := string(ts.Payload.Get(0).AsBytes()); res != testStr {
				t.Errorf("Wrong result, %v != %v", ts.Payload, res)
			}
			ts.Payload.Get(0).SetBytes([]byte(testResponse))
			require.NoError(t, transaction.SetAsResponse(ts.Payload))
		case <-time.After(time.Second):
			t.Error("Timed out waiting for message")
		}
		require.NoError(t, ts.Ack(tCtx, nil))
	}

	h.TriggerStopConsuming()
}

func getFreePort(t testing.TB) int {
	t.Helper()

	addr, err := net.ResolveTCPAddr("tcp", "localhost:0")
	require.NoError(t, err)

	listener, err := net.ListenTCP("tcp", addr)
	require.NoError(t, err)

	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())
	return port
}

func TestHTTPServerLifecycle(t *testing.T) {
	t.Skip("This test seems to break on many systems")

	tCtx, done := context.WithTimeout(context.Background(), time.Minute)
	defer done()

	freePort := getFreePort(t)

	apiConf := api.NewConfig()
	apiConf.Address = fmt.Sprintf("0.0.0.0:%v", freePort)
	apiConf.Enabled = true

	testURL := fmt.Sprintf("http://localhost:%v/foo/bar", freePort)

	apiImpl, err := api.New("", "", apiConf, nil, log.Noop(), metrics.Noop())
	require.NoError(t, err)

	go func() {
		_ = apiImpl.ListenAndServe()
	}()
	defer func() {
		_ = apiImpl.Shutdown(context.Background())
	}()

	mgr, err := manager.New(manager.ResourceConfig{}, manager.OptSetAPIReg(apiImpl))
	require.NoError(t, err)

	conf := parseYAMLInputConf(t, `
http_server:
  path: /foo/bar
`)

	timeout := time.Second * 5
	readNextMsg := func(in input.Streamed) (message.Batch, error) {
		t.Helper()
		var tran message.Transaction
		select {
		case tran = <-in.TransactionChan():
			require.NoError(t, tran.Ack(tCtx, nil))
		case <-time.After(timeout):
			return nil, errors.New("timed out 2")
		}
		return tran.Payload, nil
	}

	server, err := mgr.NewInput(conf)
	require.NoError(t, err)

	dummyData := []byte("a bunch of jolly leprechauns await")
	go func() {
		resp, cerr := http.Post(testURL, "text/plain", bytes.NewReader(dummyData))
		if assert.NoError(t, cerr) {
			resp.Body.Close()
		}
	}()

	msg, err := readNextMsg(server)
	require.NoError(t, err)
	assert.Equal(t, dummyData, message.GetAllBytes(msg)[0])

	server.TriggerStopConsuming()
	assert.NoError(t, server.WaitForClose(tCtx))

	res, err := http.Post(testURL, "text/plain", bytes.NewReader(dummyData))
	assert.NoError(t, err)
	assert.Equal(t, 503, res.StatusCode)

	serverTwo, err := mgr.NewInput(conf)
	require.NoError(t, err)

	go func() {
		resp, cerr := http.Post(testURL, "text/plain", bytes.NewReader(dummyData))
		if assert.NoError(t, cerr) {
			resp.Body.Close()
		}
	}()

	msg, err = readNextMsg(serverTwo)
	require.NoError(t, err)
	assert.Equal(t, dummyData, message.GetAllBytes(msg)[0])

	serverTwo.TriggerStopConsuming()
	assert.NoError(t, serverTwo.WaitForClose(tCtx))
}

func TestHTTPServerMetadata(t *testing.T) {
	tCtx, done := context.WithTimeout(context.Background(), time.Minute)
	defer done()

	reg := apiRegGorillaMutWrapper{mut: mux.NewRouter()}
	mgr, err := manager.New(manager.ResourceConfig{}, manager.OptSetAPIReg(reg))
	require.NoError(t, err)

	conf := parseYAMLInputConf(t, `
http_server:
  path: /across/the/rainbow/bridge
`)

	server, err := mgr.NewInput(conf)
	require.NoError(t, err)

	defer func() {
		server.TriggerStopConsuming()
		assert.NoError(t, server.WaitForClose(tCtx))
	}()

	testServer := httptest.NewServer(reg.mut)
	defer testServer.Close()

	dummyPath := "/across/the/rainbow/bridge"
	dummyQuery := url.Values{"foo": []string{"bar"}}
	serverURL, err := url.Parse(testServer.URL)
	require.NoError(t, err)

	serverURL.Path = dummyPath
	serverURL.RawQuery = dummyQuery.Encode()

	dummyData := []byte("a bunch of jolly leprechauns await")
	go func() {
		resp, cerr := http.Post(serverURL.String(), "text/plain", bytes.NewReader(dummyData))
		require.NoError(t, cerr)
		defer resp.Body.Close()
	}()

	timeout := time.Second * 5

	readNextMsg := func() (message.Batch, error) {
		var tran message.Transaction
		select {
		case tran = <-server.TransactionChan():
			require.NoError(t, tran.Ack(tCtx, nil))
		case <-time.After(timeout):
			return nil, errors.New("timed out 2")
		}
		return tran.Payload, nil
	}

	msg, err := readNextMsg()
	require.NoError(t, err)
	assert.Equal(t, dummyData, message.GetAllBytes(msg)[0])

	part := msg.Get(0)
	assert.Equal(t, dummyPath, part.MetaGetStr("http_server_request_path"))
	assert.Equal(t, "POST", part.MetaGetStr("http_server_verb"))
	assert.Regexp(t, "^Go-http-client/", part.MetaGetStr("http_server_user_agent"))
	assert.Equal(t, "127.0.0.1", part.MetaGetStr("http_server_remote_ip"))
	// Make sure query params are set in the metadata
	assert.Contains(t, "bar", part.MetaGetStr("foo"))
}

func TestHTTPServerPathParameters(t *testing.T) {
	tCtx, done := context.WithTimeout(context.Background(), time.Minute)
	defer done()

	reg := apiRegGorillaMutWrapper{mut: mux.NewRouter()}
	mgr, err := manager.New(manager.ResourceConfig{}, manager.OptSetAPIReg(reg))
	require.NoError(t, err)

	conf := parseYAMLInputConf(t, `
http_server:
  path: /test/{foo}/{bar}
  allowed_verbs: [ "POST", "PUT" ]
`)

	server, err := mgr.NewInput(conf)
	require.NoError(t, err)

	defer func() {
		server.TriggerStopConsuming()
		assert.NoError(t, server.WaitForClose(tCtx))
	}()

	testServer := httptest.NewServer(reg.mut)
	defer testServer.Close()

	dummyPath := "/test/foo1/bar1"
	dummyQuery := url.Values{"mylove": []string{"will go on"}}
	serverURL, err := url.Parse(testServer.URL)
	require.NoError(t, err)

	serverURL.Path = dummyPath
	serverURL.RawQuery = dummyQuery.Encode()

	dummyData := []byte("a bunch of jolly leprechauns await")
	go func() {
		req, cerr := http.NewRequest("PUT", serverURL.String(), bytes.NewReader(dummyData))
		require.NoError(t, cerr)
		req.Header.Set("Content-Type", "text/plain")
		resp, cerr := http.DefaultClient.Do(req)
		require.NoError(t, cerr)
		defer resp.Body.Close()
	}()

	readNextMsg := func() (message.Batch, error) {
		var tran message.Transaction
		select {
		case tran = <-server.TransactionChan():
			require.NoError(t, tran.Ack(tCtx, nil))
		case <-time.After(time.Second):
			return nil, errors.New("timed out")
		}
		return tran.Payload, nil
	}

	msg, err := readNextMsg()
	require.NoError(t, err)
	assert.Equal(t, dummyData, message.GetAllBytes(msg)[0])

	part := msg.Get(0)

	assert.Equal(t, dummyPath, part.MetaGetStr("http_server_request_path"))
	assert.Equal(t, "PUT", part.MetaGetStr("http_server_verb"))
	assert.Equal(t, "foo1", part.MetaGetStr("foo"))
	assert.Equal(t, "bar1", part.MetaGetStr("bar"))
	assert.Equal(t, "will go on", part.MetaGetStr("mylove"))
}

func TestHTTPServerPathParametersPrefixedMetadata(t *testing.T) {
	tCtx, done := context.WithTimeout(context.Background(), time.Minute)
	defer done()

	reg := apiRegGorillaMutWrapper{mut: mux.NewRouter()}
	mgr, err := manager.New(manager.ResourceConfig{}, manager.OptSetAPIReg(reg))
	require.NoError(t, err)

	conf := parseYAMLInputConf(t, `
http_server:
  path: /test/{foo}/{bar}
  allowed_verbs: [ "POST", "PUT" ]
  prefix_metadata_keys: true
`)

	server, err := mgr.NewInput(conf)
	require.NoError(t, err)

	defer func() {
		server.TriggerStopConsuming()
		assert.NoError(t, server.WaitForClose(tCtx))
	}()

	testServer := httptest.NewServer(reg.mut)
	defer testServer.Close()

	dummyPath := "/test/foo1/bar1"
	dummyQuery := url.Values{"mylove": []string{"will go on"}}
	serverURL, err := url.Parse(testServer.URL)
	require.NoError(t, err)

	serverURL.Path = dummyPath
	serverURL.RawQuery = dummyQuery.Encode()

	dummyData := []byte("a bunch of jolly leprechauns await")
	go func() {
		req, cerr := http.NewRequest("PUT", serverURL.String(), bytes.NewReader(dummyData))
		require.NoError(t, cerr)
		req.Header.Set("Content-Type", "text/plain")
		req.Header.Set("X-Custom-Header", "header-value")
		req.AddCookie(&http.Cookie{Name: "mycookie", Value: "cookie-value"})
		resp, cerr := http.DefaultClient.Do(req)
		require.NoError(t, cerr)
		defer resp.Body.Close()
	}()

	readNextMsg := func() (message.Batch, error) {
		var tran message.Transaction
		select {
		case tran = <-server.TransactionChan():
			require.NoError(t, tran.Ack(tCtx, nil))
		case <-time.After(time.Second):
			return nil, errors.New("timed out")
		}
		return tran.Payload, nil
	}

	msg, err := readNextMsg()
	require.NoError(t, err)
	assert.Equal(t, dummyData, message.GetAllBytes(msg)[0])

	part := msg.Get(0)

	assert.Equal(t, dummyPath, part.MetaGetStr("http_server_request_path"))
	assert.Equal(t, "PUT", part.MetaGetStr("http_server_verb"))
	// Path parameters are prefixed with "path_".
	assert.Equal(t, "foo1", part.MetaGetStr("path_foo"))
	assert.Equal(t, "bar1", part.MetaGetStr("path_bar"))
	// Headers are prefixed with "header_".
	assert.Equal(t, "header-value", part.MetaGetStr("header_X-Custom-Header"))
	// Query parameters are prefixed with "query_".
	assert.Equal(t, "will go on", part.MetaGetStr("query_mylove"))
	// Cookies are prefixed with "cookie_".
	assert.Equal(t, "cookie-value", part.MetaGetStr("cookie_mycookie"))
	// The unprefixed keys should no longer be present.
	_, exists := part.MetaGetMut("foo")
	assert.False(t, exists)
	_, exists = part.MetaGetMut("bar")
	assert.False(t, exists)
	_, exists = part.MetaGetMut("mylove")
	assert.False(t, exists)
	_, exists = part.MetaGetMut("mycookie")
	assert.False(t, exists)
}

func TestHTTPServerPathIsPrefix(t *testing.T) {
	tCtx, done := context.WithTimeout(context.Background(), time.Minute)
	defer done()

	reg := apiRegGorillaMutWrapper{mut: mux.NewRouter()}
	mgr, err := manager.New(manager.ResourceConfig{}, manager.OptSetAPIReg(reg))
	require.NoError(t, err)

	conf := parseYAMLInputConf(t, `
http_server:
  path: /test/{foo}/{bar}/
  allowed_verbs: [ "POST", "PUT" ]
`)
	server, err := mgr.NewInput(conf)
	require.NoError(t, err)

	defer func() {
		server.TriggerStopConsuming()
		assert.NoError(t, server.WaitForClose(tCtx))
	}()

	testServer := httptest.NewServer(reg.mut)
	defer testServer.Close()

	dummyPath := "/test/foo1/bar1/baz1"
	dummyQuery := url.Values{"mylove": []string{"will go on"}}
	serverURL, err := url.Parse(testServer.URL)
	require.NoError(t, err)

	serverURL.Path = dummyPath
	serverURL.RawQuery = dummyQuery.Encode()

	dummyData := []byte("a bunch of jolly leprechauns await")
	go func() {
		req, cerr := http.NewRequest("PUT", serverURL.String(), bytes.NewReader(dummyData))
		require.NoError(t, cerr)
		req.Header.Set("Content-Type", "text/plain")
		resp, cerr := http.DefaultClient.Do(req)
		require.NoError(t, cerr)
		defer resp.Body.Close()
	}()

	readNextMsg := func() (message.Batch, error) {
		var tran message.Transaction
		select {
		case tran = <-server.TransactionChan():
			require.NoError(t, tran.Ack(tCtx, nil))
		case <-time.After(time.Second):
			return nil, errors.New("timed out")
		}
		return tran.Payload, nil
	}

	msg, err := readNextMsg()
	require.NoError(t, err)
	assert.Equal(t, dummyData, message.GetAllBytes(msg)[0])

	part := msg.Get(0)

	assert.Equal(t, dummyPath, part.MetaGetStr("http_server_request_path"))
	assert.Equal(t, "PUT", part.MetaGetStr("http_server_verb"))
	assert.Equal(t, "foo1", part.MetaGetStr("foo"))
	assert.Equal(t, "bar1", part.MetaGetStr("bar"))
	assert.Equal(t, "will go on", part.MetaGetStr("mylove"))
}

func TestHTTPServerPathParametersCustomServer(t *testing.T) {
	tCtx, done := context.WithTimeout(context.Background(), time.Minute)
	defer done()

	freePort := getFreePort(t)

	conf := parseYAMLInputConf(t, `
http_server:
  address: 0.0.0.0:%v
  path: /test/{foo}/{bar}
`, freePort)

	server, err := mock.NewManager().NewInput(conf)
	require.NoError(t, err)

	defer func() {
		server.TriggerStopConsuming()
		assert.NoError(t, server.WaitForClose(tCtx))
	}()

	dummyPath := "/test/foo1/bar1"
	dummyQuery := url.Values{"mylove": []string{"will go on"}}
	serverURL, err := url.Parse(fmt.Sprintf("http://localhost:%v", freePort))
	require.NoError(t, err)

	serverURL.Path = dummyPath
	serverURL.RawQuery = dummyQuery.Encode()

	dummyData := []byte("a bunch of jolly leprechauns await")
	go func() {
		assert.Eventually(t, func() (succeeded bool) {
			req, cerr := http.NewRequest("POST", serverURL.String(), bytes.NewReader(dummyData))
			require.NoError(t, cerr)
			req.Header.Set("Content-Type", "text/plain")

			if resp, cerr := http.DefaultClient.Do(req); cerr == nil {
				succeeded = true
				_ = resp.Body.Close()
			}
			return
		}, time.Second, 50*time.Millisecond)
	}()

	readNextMsg := func() (message.Batch, error) {
		var tran message.Transaction
		select {
		case tran = <-server.TransactionChan():
			require.NoError(t, tran.Ack(tCtx, nil))
		case <-time.After(time.Second):
			return nil, errors.New("timed out")
		}
		return tran.Payload, nil
	}

	msg, err := readNextMsg()
	require.NoError(t, err)
	assert.Equal(t, dummyData, message.GetAllBytes(msg)[0])

	part := msg.Get(0)

	assert.Equal(t, dummyPath, part.MetaGetStr("http_server_request_path"))
	assert.Equal(t, "POST", part.MetaGetStr("http_server_verb"))
	assert.Equal(t, "foo1", part.MetaGetStr("foo"))
	assert.Equal(t, "bar1", part.MetaGetStr("bar"))
	assert.Equal(t, "will go on", part.MetaGetStr("mylove"))
}

func TestHTTPServerPathParametersCustomServerPathIsPrefix(t *testing.T) {
	tCtx, done := context.WithTimeout(context.Background(), time.Minute)
	defer done()

	freePort := getFreePort(t)

	conf := parseYAMLInputConf(t, `
http_server:
  address: 0.0.0.0:%v
  path: /test/{foo}/{bar}/
`, freePort)

	server, err := mock.NewManager().NewInput(conf)
	require.NoError(t, err)

	defer func() {
		server.TriggerStopConsuming()
		assert.NoError(t, server.WaitForClose(tCtx))
	}()

	dummyPath := "/test/foo1/bar1/baz1"
	dummyQuery := url.Values{"mylove": []string{"will go on"}}
	serverURL, err := url.Parse(fmt.Sprintf("http://localhost:%v", freePort))
	require.NoError(t, err)

	serverURL.Path = dummyPath
	serverURL.RawQuery = dummyQuery.Encode()

	dummyData := []byte("a bunch of jolly leprechauns await")
	go func() {
		require.Eventually(t, func() (succeeded bool) {
			req, cerr := http.NewRequest("POST", serverURL.String(), bytes.NewReader(dummyData))
			require.NoError(t, cerr)
			req.Header.Set("Content-Type", "text/plain")

			if resp, cerr := http.DefaultClient.Do(req); cerr == nil {
				succeeded = true
				_ = resp.Body.Close()
			}
			return
		}, time.Second, 50*time.Millisecond)
	}()

	readNextMsg := func() (message.Batch, error) {
		var tran message.Transaction
		select {
		case tran = <-server.TransactionChan():
			require.NoError(t, tran.Ack(tCtx, nil))
		case <-time.After(time.Second):
			return nil, errors.New("timed out")
		}
		return tran.Payload, nil
	}

	msg, err := readNextMsg()
	require.NoError(t, err)
	assert.Equal(t, dummyData, message.GetAllBytes(msg)[0])

	part := msg.Get(0)

	assert.Equal(t, dummyPath, part.MetaGetStr("http_server_request_path"))
	assert.Equal(t, "POST", part.MetaGetStr("http_server_verb"))
	assert.Equal(t, "foo1", part.MetaGetStr("foo"))
	assert.Equal(t, "bar1", part.MetaGetStr("bar"))
	assert.Equal(t, "will go on", part.MetaGetStr("mylove"))
}

func TestHTTPBadRequests(t *testing.T) {
	t.Parallel()

	ctx, done := context.WithTimeout(context.Background(), time.Second*30)
	defer done()

	reg := apiRegGorillaMutWrapper{mut: mux.NewRouter()}
	mgr, err := manager.New(manager.ResourceConfig{}, manager.OptSetAPIReg(reg))
	if err != nil {
		t.Fatal(err)
	}

	conf := parseYAMLInputConf(t, `
http_server:
  path: /testpost
`)

	h, err := mgr.NewInput(conf)
	require.NoError(t, err)

	server := httptest.NewServer(reg.mut)
	defer server.Close()

	res, err := http.Get(server.URL + "/testpost")
	if err != nil {
		t.Error(err)
		return
	}
	if exp, act := http.StatusMethodNotAllowed, res.StatusCode; exp != act {
		t.Errorf("unexpected HTTP response code: %v != %v", exp, act)
	}

	h.TriggerStopConsuming()
	assert.NoError(t, h.WaitForClose(ctx))
}

func TestHTTPTimeout(t *testing.T) {
	tCtx, done := context.WithTimeout(context.Background(), time.Minute)
	defer done()

	t.Parallel()

	reg := apiRegGorillaMutWrapper{mut: mux.NewRouter()}
	mgr, err := manager.New(manager.ResourceConfig{}, manager.OptSetAPIReg(reg))
	if err != nil {
		t.Fatal(err)
	}

	conf := parseYAMLInputConf(t, `
http_server:
  path: /testpost
  timeout: 1ms
`)

	h, err := mgr.NewInput(conf)
	require.NoError(t, err)

	server := httptest.NewServer(reg.mut)
	defer server.Close()

	var res *http.Response
	res, err = http.Post(
		server.URL+"/testpost",
		"application/octet-stream",
		bytes.NewBufferString("hello world"),
	)
	if err != nil {
		t.Fatal(err)
	}
	if exp, act := http.StatusRequestTimeout, res.StatusCode; exp != act {
		t.Errorf("Unexpected status code: %v != %v", exp, act)
	}

	h.TriggerStopConsuming()
	if err := h.WaitForClose(tCtx); err != nil {
		t.Error(err)
	}
}

func TestHTTPRateLimit(t *testing.T) {
	tCtx, done := context.WithTimeout(context.Background(), time.Minute)
	defer done()

	t.Parallel()

	reg := apiRegGorillaMutWrapper{mut: mux.NewRouter()}

	mgrConf, err := testutil.ManagerFromYAML(`
rate_limit_resources:
  - label: foorl
    local:
      count: 1
      interval: 60s
`)
	require.NoError(t, err)

	mgr, err := manager.New(mgrConf, manager.OptSetAPIReg(reg))
	if err != nil {
		t.Fatal(err)
	}

	conf := parseYAMLInputConf(t, `
http_server:
  path: /testpost
  rate_limit: foorl
`)

	h, err := mgr.NewInput(conf)
	require.NoError(t, err)

	server := httptest.NewServer(reg.mut)
	defer server.Close()

	go func() {
		var ts message.Transaction
		select {
		case ts = <-h.TransactionChan():
		case <-time.After(time.Second):
			t.Error("Timed out waiting for message")
		}
		require.NoError(t, ts.Ack(tCtx, nil))
	}()

	var res *http.Response
	res, err = http.Post(
		server.URL+"/testpost",
		"application/octet-stream",
		bytes.NewBufferString("hello world"),
	)
	if err != nil {
		t.Fatal(err)
	}
	if exp, act := http.StatusOK, res.StatusCode; exp != act {
		t.Errorf("Unexpected status code: %v != %v", exp, act)
	}

	res, err = http.Post(
		server.URL+"/testpost",
		"application/octet-stream",
		bytes.NewBufferString("hello world"),
	)
	if err != nil {
		t.Fatal(err)
	}
	if exp, act := http.StatusTooManyRequests, res.StatusCode; exp != act {
		t.Errorf("Unexpected status code: %v != %v", exp, act)
	}

	h.TriggerStopConsuming()
	if err := h.WaitForClose(tCtx); err != nil {
		t.Error(err)
	}
}

func TestHTTPServerWebsockets(t *testing.T) {
	tCtx, done := context.WithTimeout(context.Background(), time.Minute)
	defer done()

	t.Parallel()

	reg := apiRegGorillaMutWrapper{mut: mux.NewRouter()}

	mgr, err := manager.New(manager.ResourceConfig{}, manager.OptSetAPIReg(reg))
	if err != nil {
		t.Fatal(err)
	}

	conf := parseYAMLInputConf(t, `
http_server:
  ws_path: /testws
`)

	h, err := mgr.NewInput(conf)
	require.NoError(t, err)

	server := httptest.NewServer(reg.mut)
	defer server.Close()

	purl, err := url.Parse(server.URL + "/testws")
	if err != nil {
		t.Fatal(err)
	}
	purl.Scheme = "ws"

	var client *websocket.Conn
	if client, _, err = websocket.DefaultDialer.Dial(purl.String(), http.Header{}); err != nil {
		t.Fatal(err)
	}

	wg := sync.WaitGroup{}
	wg.Go(func() {
		if clientErr := client.WriteMessage(
			websocket.BinaryMessage, []byte("hello world 1"),
		); clientErr != nil {
			t.Error(clientErr)
		}
	})

	var ts message.Transaction
	select {
	case ts = <-h.TransactionChan():
	case <-time.After(time.Second):
		t.Error("Timed out waiting for message")
	}
	if exp, act := `[hello world 1]`, fmt.Sprintf("%s", message.GetAllBytes(ts.Payload)); exp != act {
		t.Errorf("Unexpected message: %v != %v", act, exp)
	}
	require.NoError(t, ts.Ack(tCtx, nil))
	wg.Wait()

	wg.Go(func() {
		if closeErr := client.WriteMessage(
			websocket.BinaryMessage, []byte("hello world 2"),
		); closeErr != nil {
			t.Error(closeErr)
		}
	})

	select {
	case ts = <-h.TransactionChan():
	case <-time.After(time.Second):
		t.Error("Timed out waiting for message")
	}
	if exp, act := `[hello world 2]`, fmt.Sprintf("%s", message.GetAllBytes(ts.Payload)); exp != act {
		t.Errorf("Unexpected message: %v != %v", act, exp)
	}
	require.NoError(t, ts.Ack(tCtx, nil))
	wg.Wait()

	h.TriggerStopConsuming()
	if err := h.WaitForClose(tCtx); err != nil {
		t.Error(err)
	}
}

func TestHTTPServerWSRateLimit(t *testing.T) {
	tCtx, done := context.WithTimeout(context.Background(), time.Minute)
	defer done()

	t.Parallel()

	reg := apiRegGorillaMutWrapper{mut: mux.NewRouter()}

	mgrConf, err := testutil.ManagerFromYAML(`
rate_limit_resources:
  - label: foorl
    local:
      count: 1
      interval: 60s
`)
	require.NoError(t, err)

	mgr, err := manager.New(mgrConf, manager.OptSetAPIReg(reg))
	if err != nil {
		t.Fatal(err)
	}

	conf := parseYAMLInputConf(t, `
http_server:
  ws_path: /testws
  ws_welcome_message: test welcome
  ws_rate_limit_message: test rate limited
  rate_limit: foorl
`)

	h, err := mgr.NewInput(conf)
	require.NoError(t, err)

	server := httptest.NewServer(reg.mut)
	defer server.Close()

	purl, err := url.Parse(server.URL + "/testws")
	if err != nil {
		t.Fatal(err)
	}
	purl.Scheme = "ws"

	var client *websocket.Conn
	if client, _, err = websocket.DefaultDialer.Dial(purl.String(), http.Header{}); err != nil {
		t.Fatal(err)
	}

	go func() {
		var ts message.Transaction
		select {
		case ts = <-h.TransactionChan():
		case <-time.After(time.Second):
			t.Error("Timed out waiting for message")
		}
		require.NoError(t, ts.Ack(tCtx, nil))
	}()

	var msgBytes []byte
	if _, msgBytes, err = client.ReadMessage(); err != nil {
		t.Fatal(err)
	}
	if exp, act := "test welcome", string(msgBytes); exp != act {
		t.Errorf("Unexpected welcome message: %v != %v", act, exp)
	}

	if err = client.WriteMessage(
		websocket.BinaryMessage, []byte("hello world"),
	); err != nil {
		t.Fatal(err)
	}

	if err = client.WriteMessage(
		websocket.BinaryMessage, []byte("hello world"),
	); err != nil {
		t.Fatal(err)
	}

	if _, msgBytes, err = client.ReadMessage(); err != nil {
		t.Fatal(err)
	}
	if exp, act := "test rate limited", string(msgBytes); exp != act {
		t.Errorf("Unexpected rate limit message: %v != %v", act, exp)
	}

	h.TriggerStopConsuming()
	if err := h.WaitForClose(tCtx); err != nil {
		t.Error(err)
	}
}

func TestHTTPSyncResponseHeaders(t *testing.T) {
	tCtx, done := context.WithTimeout(context.Background(), time.Minute)
	defer done()

	t.Parallel()

	reg := apiRegGorillaMutWrapper{mut: mux.NewRouter()}
	mgr, err := manager.New(manager.ResourceConfig{}, manager.OptSetAPIReg(reg))
	if err != nil {
		t.Fatal(err)
	}

	conf := parseYAMLInputConf(t, `
http_server:
  path: /testpost
  sync_response:
    headers:
      Content-Type: application/json
      foo: '${!json("field1")}'
    metadata_headers:
      include_prefixes: [ 'Loca' ]
      include_patterns: [ 'name' ]
`)

	h, err := mgr.NewInput(conf)
	require.NoError(t, err)

	server := httptest.NewServer(reg.mut)
	defer server.Close()

	input := `{"foo":"test message","field1":"bar"}`

	wg := sync.WaitGroup{}
	wg.Go(func() {

		req, err := http.NewRequest(http.MethodPost, server.URL+"/testpost", bytes.NewBufferString(input))
		if err != nil {
			t.Error(err)
		}
		req.Header.Set("Content-Type", "application/octet-stream")
		req.Header.Set("Location", "Asgard")
		req.Header.Set("Username", "Thor")
		req.Header.Set("Language", "Norse")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Error(err)
		} else if res.StatusCode != 200 {
			t.Errorf("Wrong error code returned: %v", res.StatusCode)
		}
		resBytes, err := io.ReadAll(res.Body)
		if err != nil {
			t.Error(err)
		}
		assert.JSONEq(t, input, string(resBytes))
		if exp, act := "application/json", res.Header.Get("Content-Type"); exp != act {
			t.Errorf("Wrong sync response header: %v != %v", act, exp)
		}
		if exp, act := "bar", res.Header.Get("foo"); exp != act {
			t.Errorf("Wrong sync response header: %v != %v", act, exp)
		}
		if exp, act := "Asgard", res.Header.Get("Location"); exp != act {
			t.Errorf("Wrong sync response header: %v != %v", act, exp)
		}
		if exp, act := "Thor", res.Header.Get("Username"); exp != act {
			t.Errorf("Wrong sync response header: %v != %v", act, exp)
		}
		if exp, act := "", res.Header.Get("Language"); exp != act {
			t.Errorf("Wrong sync response header: %v != %v", act, exp)
		}
	})

	var ts message.Transaction
	select {
	case ts = <-h.TransactionChan():
		if res := string(ts.Payload.Get(0).AsBytes()); res != input {
			t.Errorf("Wrong result, %v != %v", ts.Payload, res)
		}
		require.NoError(t, transaction.SetAsResponse(ts.Payload))
	case <-time.After(time.Second):
		t.Fatal("Timed out waiting for message")
	}
	require.NoError(t, ts.Ack(tCtx, nil))

	h.TriggerStopConsuming()
	if err := h.WaitForClose(tCtx); err != nil {
		t.Error(err)
	}

	wg.Wait()
}

func createMultipart(payloads []string, contentType string) (hdr string, bodyBytes []byte, err error) {
	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)

	for i := 0; i < len(payloads) && err == nil; i++ {
		var part io.Writer
		if part, err = writer.CreatePart(textproto.MIMEHeader{
			"Content-Type": []string{contentType},
		}); err == nil {
			_, err = io.Copy(part, bytes.NewReader([]byte(payloads[i])))
		}
	}

	if err != nil {
		return "", nil, err
	}

	writer.Close()
	return writer.FormDataContentType(), body.Bytes(), nil
}

func readMultipart(res *http.Response) ([]string, error) {
	var params map[string]string
	var err error
	if contentType := res.Header.Get("Content-Type"); contentType != "" {
		if _, params, err = mime.ParseMediaType(contentType); err != nil {
			return nil, err
		}
	}

	var buffer bytes.Buffer
	var output []string

	mr := multipart.NewReader(res.Body, params["boundary"])
	var bufferIndex int64
	for {
		var p *multipart.Part
		if p, err = mr.NextPart(); err != nil {
			if err == io.EOF {
				break
			}
			return nil, err
		}

		var bytesRead int64
		if bytesRead, err = buffer.ReadFrom(p); err != nil {
			return nil, err
		}

		output = append(output, string(buffer.Bytes()[bufferIndex:bufferIndex+bytesRead]))
		bufferIndex += bytesRead
	}

	return output, nil
}

func TestHTTPSyncResponseMultipart(t *testing.T) {
	tCtx, done := context.WithTimeout(context.Background(), time.Minute)
	defer done()

	t.Parallel()

	reg := apiRegGorillaMutWrapper{mut: mux.NewRouter()}
	mgr, err := manager.New(manager.ResourceConfig{}, manager.OptSetAPIReg(reg))
	require.NoError(t, err)

	conf := parseYAMLInputConf(t, `
http_server:
  path: /testpost
  sync_response:
    headers:
      Content-Type: application/json
`)

	h, err := mgr.NewInput(conf)
	require.NoError(t, err)

	server := httptest.NewServer(reg.mut)
	t.Cleanup(func() {
		server.Close()
	})

	input := []string{
		`{"foo":"test message 1","field1":"bar"}`,
		`{"foo":"test message 2","field1":"baz"}`,
		`{"foo":"test message 3","field1":"buz"}`,
	}
	output := []string{
		`{"foo":"test message 4","field1":"bar"}`,
		`{"foo":"test message 5","field1":"baz"}`,
		`{"foo":"test message 6","field1":"buz"}`,
	}

	wg := sync.WaitGroup{}
	wg.Go(func() {

		hdr, body, err := createMultipart(input, "application/octet-stream")
		require.NoError(t, err)

		res, err := http.Post(server.URL+"/testpost", hdr, bytes.NewReader(body))
		require.NoError(t, err)
		require.Equal(t, 200, res.StatusCode)

		act, err := readMultipart(res)
		require.NoError(t, err)
		assert.Equal(t, output, act)
	})

	var ts message.Transaction
	select {
	case ts = <-h.TransactionChan():
		for i, in := range input {
			assert.Equal(t, in, string(ts.Payload.Get(i).AsBytes()))
		}
		for i, o := range output {
			ts.Payload.Get(i).SetBytes([]byte(o))
		}
		require.NoError(t, transaction.SetAsResponse(ts.Payload))
	case <-time.After(time.Second):
		t.Fatal("Timed out waiting for message")
	}
	require.NoError(t, ts.Ack(tCtx, nil))

	h.TriggerStopConsuming()
	err = h.WaitForClose(tCtx)
	require.NoError(t, err)

	wg.Wait()
}

func TestHTTPSyncResponseHeadersStatus(t *testing.T) {
	tCtx, done := context.WithTimeout(context.Background(), time.Minute)
	defer done()

	t.Parallel()

	reg := apiRegGorillaMutWrapper{mut: mux.NewRouter()}
	mgr, err := manager.New(manager.ResourceConfig{}, manager.OptSetAPIReg(reg))
	if err != nil {
		t.Fatal(err)
	}

	conf := parseYAMLInputConf(t, `
http_server:
  path: /testpost
  sync_response:
    status: '${! metadata("status").or("200").string() }'
    headers:
      Content-Type: application/json
      foo: '${!json("field1")}'
`)

	h, err := mgr.NewInput(conf)
	require.NoError(t, err)

	server := httptest.NewServer(reg.mut)
	defer server.Close()

	input := `{"foo":"test message","field1":"bar"}`

	wg := sync.WaitGroup{}
	wg.Go(func() {

		res, err := http.Post(
			server.URL+"/testpost",
			"application/octet-stream",
			bytes.NewBufferString(input),
		)
		if err != nil {
			t.Error(err)
		} else if res.StatusCode != 200 {
			t.Errorf("Wrong error code returned: %v", res.StatusCode)
		}
		resBytes, err := io.ReadAll(res.Body)
		if err != nil {
			t.Error(err)
		}
		assert.JSONEq(t, input, string(resBytes))
		if exp, act := "application/json", res.Header.Get("Content-Type"); exp != act {
			t.Errorf("Wrong sync response header: %v != %v", act, exp)
		}
		if exp, act := "bar", res.Header.Get("foo"); exp != act {
			t.Errorf("Wrong sync response header: %v != %v", act, exp)
		}

		res, err = http.Post(
			server.URL+"/testpost",
			"application/octet-stream",
			bytes.NewBufferString(input),
		)
		if err != nil {
			t.Error(err)
		} else if res.StatusCode != 400 {
			t.Errorf("Wrong error code returned: %v", res.StatusCode)
		}
		resBytes, err = io.ReadAll(res.Body)
		if err != nil {
			t.Error(err)
		}
		assert.JSONEq(t, input, string(resBytes))
		if exp, act := "application/json", res.Header.Get("Content-Type"); exp != act {
			t.Errorf("Wrong sync response header: %v != %v", act, exp)
		}
		if exp, act := "bar", res.Header.Get("foo"); exp != act {
			t.Errorf("Wrong sync response header: %v != %v", act, exp)
		}
	})

	// Non errored message
	var ts message.Transaction
	select {
	case ts = <-h.TransactionChan():
		if res := string(ts.Payload.Get(0).AsBytes()); res != input {
			t.Errorf("Wrong result, %v != %v", ts.Payload, res)
		}
		require.NoError(t, transaction.SetAsResponse(ts.Payload))
	case <-time.After(time.Second):
		t.Fatal("Timed out waiting for message")
	}
	require.NoError(t, ts.Ack(tCtx, nil))

	// Errored message
	select {
	case ts = <-h.TransactionChan():
		if res := string(ts.Payload.Get(0).AsBytes()); res != input {
			t.Errorf("Wrong result, %v != %v", ts.Payload, res)
		}
		ts.Payload.Get(0).MetaSetMut("status", "400")
		require.NoError(t, transaction.SetAsResponse(ts.Payload))
	case <-time.After(time.Second):
		t.Fatal("Timed out waiting for message")
	}
	require.NoError(t, ts.Ack(tCtx, nil))

	h.TriggerStopConsuming()
	if err := h.WaitForClose(tCtx); err != nil {
		t.Error(err)
	}

	wg.Wait()
}

func TestHTTPServerInputEnableCORSOrigins(t *testing.T) {
	tCtx, done := context.WithTimeout(context.Background(), time.Minute)
	defer done()

	freePort := getFreePort(t)

	conf := parseYAMLInputConf(t, `
http_server:
  address: 0.0.0.0:%v
  path: /test/{foo}/{bar}
  allowed_verbs: [ POST ]
  cors:
    enabled: true
    allowed_origins: [ foo, bar ]
`, freePort)

	server, err := mock.NewManager().NewInput(conf)
	require.NoError(t, err)

	defer func() {
		server.TriggerStopConsuming()
		assert.NoError(t, server.WaitForClose(tCtx))
	}()

	var resp *http.Response
	require.Eventually(t, func() (succeeded bool) {
		req, cerr := http.NewRequest("OPTIONS", fmt.Sprintf("http://localhost:%v/test/foo1/bar1", freePort), http.NoBody)
		require.NoError(t, cerr)

		req.Header.Add("Origin", "foo")
		req.Header.Add("Access-Control-Request-Method", "POST")
		req.Header.Set("Content-Type", "text/plain")

		if resp, cerr = http.DefaultClient.Do(req); cerr == nil {
			succeeded = true
			resp.Body.Close()
		}
		return
	}, time.Second, 50*time.Millisecond)

	assert.Equal(t, "200 OK", resp.Status)
	assert.Equal(t, "foo", resp.Header.Get("Access-Control-Allow-Origin"))
}

func TestHTTPServerMaxBodySize(t *testing.T) {
	tCtx, done := context.WithTimeout(context.Background(), time.Minute)
	defer done()

	t.Parallel()

	reg := apiRegGorillaMutWrapper{mut: mux.NewRouter()}
	mgr, err := manager.New(manager.ResourceConfig{}, manager.OptSetAPIReg(reg))
	require.NoError(t, err)

	conf := parseYAMLInputConf(t, `
http_server:
  path: /testpost
  max_body_size: 10
`)

	h, err := mgr.NewInput(conf)
	require.NoError(t, err)

	server := httptest.NewServer(reg.mut)
	defer server.Close()

	// A body that exceeds the limit is rejected and never reaches the pipeline.
	res, err := http.Post(server.URL+"/testpost", "application/octet-stream", bytes.NewBufferString("this body is too large"))
	require.NoError(t, err)
	_ = res.Body.Close()
	assert.Equal(t, http.StatusRequestEntityTooLarge, res.StatusCode)

	// A multipart body is limited as a whole.
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for _, content := range []string{"part one", "part two"} {
		pw, err := mw.CreatePart(textproto.MIMEHeader{})
		require.NoError(t, err)
		_, err = pw.Write([]byte(content))
		require.NoError(t, err)
	}
	require.NoError(t, mw.Close())
	res, err = http.Post(server.URL+"/testpost", mw.FormDataContentType(), &buf)
	require.NoError(t, err)
	_ = res.Body.Close()
	assert.Equal(t, http.StatusRequestEntityTooLarge, res.StatusCode)

	// A body within the limit is still delivered, including one of exactly the limit.
	for _, body := range []string{"small", "0123456789"} {
		resChan := make(chan int, 1)
		go func() {
			res, err := http.Post(server.URL+"/testpost", "application/octet-stream", bytes.NewBufferString(body))
			if err != nil {
				t.Error(err)
				resChan <- 0
				return
			}
			_ = res.Body.Close()
			resChan <- res.StatusCode
		}()

		select {
		case ts := <-h.TransactionChan():
			assert.Equal(t, body, string(ts.Payload.Get(0).AsBytes()))
			require.NoError(t, ts.Ack(tCtx, nil))
		case <-time.After(time.Second * 5):
			t.Fatal("Timed out waiting for message")
		}
		assert.Equal(t, http.StatusOK, <-resChan)
	}

	h.TriggerStopConsuming()
	require.NoError(t, h.WaitForClose(tCtx))
}

func TestHTTPServerMaxBodySizeNegative(t *testing.T) {
	t.Parallel()

	mgr, err := manager.New(manager.ResourceConfig{})
	require.NoError(t, err)

	conf := parseYAMLInputConf(t, `
http_server:
  path: /testpost
  max_body_size: -1
`)

	_, err = mgr.NewInput(conf)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "max_body_size")
}

func TestHTTPServerWebsocketsMaxBodySize(t *testing.T) {
	tCtx, done := context.WithTimeout(context.Background(), time.Minute)
	defer done()

	t.Parallel()

	reg := apiRegGorillaMutWrapper{mut: mux.NewRouter()}
	mgr, err := manager.New(manager.ResourceConfig{}, manager.OptSetAPIReg(reg))
	require.NoError(t, err)

	conf := parseYAMLInputConf(t, `
http_server:
  ws_path: /testws
  max_body_size: 10
`)

	h, err := mgr.NewInput(conf)
	require.NoError(t, err)

	server := httptest.NewServer(reg.mut)
	defer server.Close()

	purl, err := url.Parse(server.URL + "/testws")
	require.NoError(t, err)
	purl.Scheme = "ws"

	client, _, err := websocket.DefaultDialer.Dial(purl.String(), http.Header{})
	require.NoError(t, err)
	defer client.Close()

	// A message within the limit is delivered.
	require.NoError(t, client.WriteMessage(websocket.BinaryMessage, []byte("small")))
	select {
	case ts := <-h.TransactionChan():
		assert.Equal(t, "small", string(ts.Payload.Get(0).AsBytes()))
		require.NoError(t, ts.Ack(tCtx, nil))
	case <-time.After(time.Second * 5):
		t.Fatal("Timed out waiting for message")
	}

	// A message over the limit closes the connection and is not delivered.
	require.NoError(t, client.WriteMessage(websocket.BinaryMessage, []byte("this message is too large")))
	select {
	case <-h.TransactionChan():
		t.Fatal("Oversized message must not be delivered")
	case <-time.After(time.Millisecond * 200):
	}
	_, _, err = client.ReadMessage()
	var closeErr *websocket.CloseError
	require.ErrorAs(t, err, &closeErr)
	assert.Equal(t, websocket.CloseMessageTooBig, closeErr.Code)

	h.TriggerStopConsuming()
	require.NoError(t, h.WaitForClose(tCtx))
}
