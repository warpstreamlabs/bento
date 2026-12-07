package sftp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	pkgsftp "github.com/pkg/sftp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
)

// runOutputStream runs a stream that writes to srv with the sftp output. Each
// call of the returned func sends one message and waits for it to be written.
func runOutputStream(t *testing.T, srv *testSFTPServer, path, codec string) (*service.Stream, service.MessageHandlerFunc) {
	t.Helper()

	sb := service.NewStreamBuilder()
	produce, err := sb.AddProducerFunc()
	require.NoError(t, err)
	require.NoError(t, sb.AddOutputYAML(fmt.Sprintf(`
sftp:
  address: %s
  path: '%s'
  codec: %s
`, srv.address, path, codec)))
	stream, _ := runStream(t, sb)

	return stream, func(ctx context.Context, m *service.Message) error {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		return produce(ctx, m)
	}
}

// Writes must recover after the server drops the connection, whether the
// writer notices the drop before or during a write.
func TestSFTPOutputReconnectsAfterConnectionDrop(t *testing.T) {
	for _, codec := range []string{"all-bytes", "lines"} {
		t.Run(codec, func(t *testing.T) {
			srv := startTestSFTPServer(t)
			stream, produce := runOutputStream(t, srv, `${! meta("name") }.txt`, codec)
			ctx := t.Context()

			send := func(name string) error {
				m := service.NewMessage([]byte(name))
				m.MetaSetMut("name", name)
				return produce(ctx, m)
			}

			names := []string{"first"}
			require.NoError(t, send("first"))
			for i := range 20 {
				srv.dropConnections()
				name := fmt.Sprintf("file-%d", i)
				names = append(names, name)
				require.NoError(t, send(name))
			}
			require.NoError(t, stream.StopWithin(5*time.Second))

			for _, name := range names {
				assert.Equal(t, name, strings.TrimSuffix(srv.readFile(t, name+".txt"), "\n"))
			}
		})
	}
}

// Closing the output must close the SSH connection, not just the SFTP session
// on it.
func TestSFTPOutputClosesSSHConnection(t *testing.T) {
	srv := startTestSFTPServer(t)
	stream, produce := runOutputStream(t, srv, "out.txt", "all-bytes")

	require.NoError(t, produce(t.Context(), service.NewMessage([]byte("x"))))
	require.NoError(t, stream.StopWithin(5*time.Second))
	require.Equal(t, "x", srv.readFile(t, "out.txt"))

	require.Eventually(t, func() bool { return srv.liveConns() == 0 }, 5*time.Second, 10*time.Millisecond,
		"%d SSH connections left open", srv.liveConns())
}

type discardSink struct{}

func (*discardSink) Close() error                { return nil }
func (*discardSink) Write(p []byte) (int, error) { return len(p), nil }

func TestOutputDropsClientOnConnectionLost(t *testing.T) {
	c, err := pkgsftp.NewClientPipe(bytes.NewReader([]byte{0, 0, 0, 5, 2, 0, 0, 0, 3}), &discardSink{})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.Wait()
	path, err := service.NewInterpolatedString("folder/file.txt")
	if err != nil {
		t.Fatal(err)
	}
	w := &sftpWriter{client: c, path: path}
	err = w.Write(context.Background(), service.NewMessage([]byte("message")))
	if !errors.Is(err, service.ErrNotConnected) {
		t.Fatalf("expected ErrNotConnected, got %v", err)
	}
	if w.client != nil {
		t.Fatal("dead client retained: subsequent Connect returns nil without establishing a connection")
	}
}
