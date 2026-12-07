package sftp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	pkgsftp "github.com/pkg/sftp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
)

// runInputStream runs a stream that reads the *.txt files on srv with the sftp
// input and passes each message to consume. With static paths the stream ends
// once every file is read; with the watcher it runs until the test ends.
func runInputStream(t *testing.T, srv *testSFTPServer, watcher bool, scanner string, consume service.MessageHandlerFunc) <-chan error {
	t.Helper()
	return runInputStreamWith(t, service.NewStreamBuilder(), srv, watcher, scanner, consume)
}

// runInputStreamWith is runInputStream with a stream builder from a given
// environment, e.g. one with test plugins.
func runInputStreamWith(t *testing.T, sb *service.StreamBuilder, srv *testSFTPServer, watcher bool, scanner string, consume service.MessageHandlerFunc) <-chan error {
	t.Helper()

	conf := fmt.Sprintf(`
sftp:
  address: %s
  paths: [ "*.txt" ]
`, srv.address)
	if scanner != "" {
		conf += fmt.Sprintf(`
  scanner:
    %s: {}
`, scanner)
	}
	if watcher {
		conf += `
  watcher:
    enabled: true
    cache: files
`
	}

	require.NoError(t, sb.AddInputYAML(conf))
	require.NoError(t, sb.AddCacheYAML(`
label: files
memory: {}
`))
	require.NoError(t, sb.AddConsumerFunc(consume))
	_, done := runStream(t, sb)
	return done
}

// received counts the messages a stream consumes, by content.
type received struct {
	mu     sync.Mutex
	counts map[string]int
}

func (r *received) add(_ context.Context, m *service.Message) error {
	b, err := m.AsBytes()
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.counts == nil {
		r.counts = map[string]int{}
	}
	r.counts[string(b)]++
	return nil
}

func (r *received) get() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return maps.Clone(r.counts)
}

// After the server dropped the connection, the input kept using the dead
// client. With static paths it closed the client but carried on opening the
// remaining files on the nil client, which panicked. The watcher logged
// "Failed to scan files from path" on every poll forever, inside Connect.
func TestSFTPInputReconnectsAfterConnectionDrop(t *testing.T) {
	for _, watcher := range []bool{false, true} {
		t.Run(fmt.Sprintf("watcher=%t", watcher), func(t *testing.T) {
			srv := startTestSFTPServer(t)
			want := map[string]int{"a": 1, "b": 1, "c": 1}
			for name := range want {
				srv.writeFile(t, name+".txt", name)
			}

			var got received
			var dropOnce sync.Once
			done := runInputStream(t, srv, watcher, "", func(ctx context.Context, m *service.Message) error {
				dropOnce.Do(srv.dropConnections)
				return got.add(ctx, m)
			})

			if watcher {
				assert.Eventually(t, func() bool { return len(got.get()) == len(want) }, 10*time.Second, 10*time.Millisecond)
			} else {
				waitForStream(t, done)
			}
			assert.Equal(t, want, got.get())
		})
	}
}

// A file whose read is cut short by a lost connection must be read again
// after reconnecting, not acked as fully read.
func TestSFTPInputRereadsFileInterruptedByConnectionDrop(t *testing.T) {
	for _, watcher := range []bool{false, true} {
		t.Run(fmt.Sprintf("watcher=%t", watcher), func(t *testing.T) {
			srv := startTestSFTPServer(t)

			// a.txt is far bigger than the lines scanner's buffer, so that it
			// is still being read when the connection drops.
			var aLines []string
			for i := range 2000 {
				aLines = append(aLines, fmt.Sprintf("a-%04d-%s", i, strings.Repeat("x", 90)))
			}
			srv.writeFile(t, "a.txt", strings.Join(aLines, "\n")+"\n")
			srv.writeFile(t, "b.txt", "b\n")

			// Files are listed in directory order, so b.txt may be read first.
			// Drop the connection once a.txt has started.
			var got received
			var dropOnce sync.Once
			done := runInputStream(t, srv, watcher, "lines", func(ctx context.Context, m *service.Message) error {
				if b, _ := m.AsBytes(); string(b) == aLines[0] {
					dropOnce.Do(srv.dropConnections)
				}
				return got.add(ctx, m)
			})

			want := append([]string{"b"}, aLines...)
			readAll := func() bool {
				counts := got.get()
				for _, line := range want {
					if counts[line] == 0 {
						return false
					}
				}
				return true
			}
			if watcher {
				assert.Eventually(t, readAll, 10*time.Second, 10*time.Millisecond)
			} else {
				waitForStream(t, done)
				assert.True(t, readAll())
			}

			// a.txt was read again from the start.
			assert.Equal(t, 2, got.get()[aLines[0]])
		})
	}
}

// A watcher whose connection drops while it has nothing to read must
// reconnect and go on finding new files, not poll the dead connection.
func TestSFTPInputWatcherReconnectsWhenIdle(t *testing.T) {
	srv := startTestSFTPServer(t)
	srv.writeFile(t, "a.txt", "a")

	var got received
	runInputStream(t, srv, true, "", got.add)
	require.Eventually(t, func() bool { return got.get()["a"] == 1 }, 10*time.Second, 10*time.Millisecond)

	srv.dropConnections()
	srv.writeFile(t, "b.txt", "b")
	require.Eventually(t, func() bool { return got.get()["b"] == 1 }, 10*time.Second, 10*time.Millisecond,
		"the watcher did not reconnect")
	assert.Equal(t, map[string]int{"a": 1, "b": 1}, got.get())
}

// Client.Glob drops the errors of the requests it makes, so on a dead
// connection it reports no matches. glob must report the lost connection, or a
// static-path input would end without reading its files.
func TestSFTPGlobReportsLostConnection(t *testing.T) {
	srv := startTestSFTPServer(t)
	srv.writeFile(t, "a.txt", "a")

	client, err := Credentials{}.GetClient(nil, srv.address)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	paths, err := glob(client, "*.txt")
	require.NoError(t, err)
	assert.Equal(t, []string{"a.txt"}, paths)

	srv.dropConnections()
	paths, err = glob(client, "*.txt")
	require.Error(t, err)
	assert.True(t, isConnLost(err), "not a lost connection: %v", err)
	assert.Empty(t, paths)
}

// dropOnCreate is a scanner that reads a whole file as one message, like
// to_the_end, but reads it inside Create, as csv reads its header row there.
// It calls drop first.
type dropOnCreate struct{ drop func() }

func (d dropOnCreate) Create(rdr io.ReadCloser, aFn service.AckFunc, _ *service.ScannerSourceDetails) (service.BatchScanner, error) {
	d.drop()
	content, err := io.ReadAll(rdr)
	if err != nil {
		return nil, err
	}
	return service.AutoAggregateBatchScannerAcks(&wholeFile{rdr: rdr, content: content}, aFn), nil
}

func (dropOnCreate) Close(context.Context) error { return nil }

type wholeFile struct {
	rdr     io.ReadCloser
	content []byte
	done    bool
}

func (w *wholeFile) NextBatch(context.Context) (service.MessageBatch, error) {
	if w.done {
		return nil, io.EOF
	}
	w.done = true
	return service.MessageBatch{service.NewMessage(w.content)}, nil
}

func (w *wholeFile) Close(context.Context) error { return w.rdr.Close() }

// A connection lost while a scanner reads the file inside Create must put the
// file back to be read after reconnecting, as one lost while reading does.
// The input used to drop the file and keep the dead client.
func TestSFTPInputRereadsFileWhenScannerCreateLosesConnection(t *testing.T) {
	srv := startTestSFTPServer(t)
	srv.writeFile(t, "a.txt", "a")
	srv.writeFile(t, "b.txt", "b")

	env := service.GlobalEnvironment().Clone()
	var dropOnce sync.Once
	require.NoError(t, env.RegisterBatchScannerCreator("drop_on_create", service.NewConfigSpec(),
		func(*service.ParsedConfig, *service.Resources) (service.BatchScannerCreator, error) {
			return dropOnCreate{drop: func() { dropOnce.Do(srv.dropConnections) }}, nil
		}))

	var got received
	done := runInputStreamWith(t, env.NewStreamBuilder(), srv, false, "drop_on_create", got.add)
	waitForStream(t, done)
	assert.Equal(t, map[string]int{"a": 1, "b": 1}, got.get())
}

// A scanner that fails in Create, such as csv on an empty file, used to leave
// a nil scanner behind, and the next read panicked. The file must be skipped.
func TestSFTPInputSkipsFileWhenScannerCreateFails(t *testing.T) {
	srv := startTestSFTPServer(t)
	srv.writeFile(t, "a.txt", "")
	srv.writeFile(t, "b.txt", "x\n1\n")

	var got received
	done := runInputStream(t, srv, false, "csv", got.add)
	waitForStream(t, done)
	assert.Equal(t, map[string]int{`{"x":"1"}`: 1}, got.get())
}

// With delete_on_finish, an ack that arrives after the input dropped its client
// opens a private client to delete the file. When that failed too, because
// the server was still down, the ack closed the nil client and panicked.
func TestSFTPInputDeleteOnFinishAckWhileServerDown(t *testing.T) {
	srv := startTestSFTPServer(t)
	srv.writeFile(t, "a.txt", "a")

	parsed, err := sftpInputSpec().ParseYAML(fmt.Sprintf(`
address: %s
paths: [ "*.txt" ]
delete_on_finish: true
`, srv.address), nil)
	require.NoError(t, err)
	r, err := newSFTPReaderFromParsed(parsed, service.MockResources())
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close(context.Background()) })

	// Read a.txt to the end, so that acking its message acks the file. This
	// test calls the reader directly, since a stream can't hold the ack back
	// until the reader has dropped its client.
	ctx := t.Context()
	require.NoError(t, r.Connect(ctx))
	batch, ackFn, err := r.ReadBatch(ctx)
	require.NoError(t, err)
	require.Len(t, batch, 1)
	_, _, err = r.ReadBatch(ctx)
	require.ErrorIs(t, err, service.ErrNotConnected)

	// The server goes down and the input drops its client, as it does after
	// losing the connection while reading the next file.
	srv.stop()
	r.scannerMut.Lock()
	r.dropClientLocked(errors.New("connection lost"))
	r.scannerMut.Unlock()

	require.ErrorContains(t, ackFn(ctx, nil), "obtain private client")
	assert.FileExists(t, filepath.Join(srv.dir, "a.txt"))
}

// Closing the input must close the SSH connection, not just the SFTP session
// on it.
func TestSFTPInputClosesSSHConnection(t *testing.T) {
	srv := startTestSFTPServer(t)
	srv.writeFile(t, "a.txt", "a")

	var got received
	done := runInputStream(t, srv, false, "", got.add)
	waitForStream(t, done)
	require.Equal(t, map[string]int{"a": 1}, got.get())

	require.Eventually(t, func() bool { return srv.liveConns() == 0 }, 5*time.Second, 10*time.Millisecond,
		"%d SSH connections left open", srv.liveConns())
}

type failingReadCloser struct{ err error }

func (f failingReadCloser) Read([]byte) (int, error) { return 0, f.err }
func (failingReadCloser) Close() error               { return nil }

// A read sent as the connection closes fails with an error that wraps io.EOF.
// The scanner must not take it for the end of the file and ack the file as
// fully read, which would keep the watcher from reading it again and would
// delete it when delete_on_finish is set.
func TestSFTPInputConnectionLostMidReadIsNotEndOfFile(t *testing.T) {
	for _, tt := range []struct {
		name    string
		readErr error
		wantAck error
	}{
		{name: "end of file", readErr: io.EOF},
		{name: "lost connection", readErr: fmt.Errorf("failed to send packet: %w", io.EOF), wantAck: pkgsftp.ErrSSHFxConnectionLost},
	} {
		t.Run(tt.name, func(t *testing.T) {
			parsed, err := sftpInputSpec().ParseYAML(`
address: localhost:22
paths: [ "*.txt" ]
`, nil)
			require.NoError(t, err)
			r, err := newSFTPReaderFromParsed(parsed, service.MockResources())
			require.NoError(t, err)

			acked := false
			var ackErr error
			scanner, err := r.scannerCtor.Create(connLostReader{failingReadCloser{tt.readErr}}, func(_ context.Context, err error) error {
				acked, ackErr = true, err
				return nil
			}, service.NewScannerSourceDetails())
			require.NoError(t, err)

			// Read the way ReadBatch does: until the scanner returns an error,
			// then close it.
			ctx := t.Context()
			for range 3 {
				_, ackFn, err := scanner.NextBatch(ctx)
				if err != nil {
					break
				}
				require.NoError(t, ackFn(ctx, nil))
			}
			require.NoError(t, scanner.Close(ctx))

			require.True(t, acked)
			if tt.wantAck == nil {
				require.NoError(t, ackErr)
			} else {
				require.ErrorIs(t, ackErr, tt.wantAck)
			}
		})
	}
}

// With nothing to read, the watcher used to poll again straight away instead
// of waiting poll_interval, and didn't check its context between polls, so
// Next never returned.
func TestWatcherNextWaitsForPollInterval(t *testing.T) {
	// From https://github.com/warpstreamlabs/bento/issues/1184
	clientConn, serverConn := net.Pipe()
	server := pkgsftp.NewRequestServer(serverConn, pkgsftp.InMemHandler())
	go func() { _ = server.Serve() }()

	client, err := pkgsftp.NewClientPipe(clientConn, clientConn)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})

	w := &watcherPathProvider{
		mgr:          service.MockResources(service.MockResourcesOptAddCache("files")),
		cacheName:    "files",
		pollInterval: 100 * time.Millisecond,
		targetPaths:  []string{"/*.txt"},
	}

	ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		_, err := w.Next(ctx, client)
		done <- err
	}()

	select {
	case err := <-done:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(5 * time.Second):
		t.Fatal("Next did not return: it ignored poll_interval and its context")
	}
}
