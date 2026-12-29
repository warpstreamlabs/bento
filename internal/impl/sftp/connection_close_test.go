package sftp

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	pkgsftp "github.com/pkg/sftp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"

	"github.com/warpstreamlabs/bento/public/service"

	_ "github.com/warpstreamlabs/bento/public/components/pure"
)

// testSFTPServer serves the local filesystem over SFTP, and counts the SSH
// connections that were accepted and those that are still open.
type testSFTPServer struct {
	address  string
	accepted atomic.Int64
	open     atomic.Int64
}

func newTestSFTPServer(t *testing.T) *testSFTPServer {
	t.Helper()

	_, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	signer, err := ssh.NewSignerFromKey(key)
	require.NoError(t, err)

	config := &ssh.ServerConfig{
		PasswordCallback: func(ssh.ConnMetadata, []byte) (*ssh.Permissions, error) {
			return nil, nil
		},
	}
	config.AddHostKey(signer)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	s := &testSFTPServer{address: listener.Addr().String()}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go s.serve(conn, config)
		}
	}()
	return s
}

func (s *testSFTPServer) serve(conn net.Conn, config *ssh.ServerConfig) {
	defer conn.Close()

	sshConn, channels, requests, err := ssh.NewServerConn(conn, config)
	if err != nil {
		return
	}
	s.accepted.Add(1)
	s.open.Add(1)
	defer s.open.Add(-1)

	go ssh.DiscardRequests(requests)
	go func() {
		for newChannel := range channels {
			channel, requests, err := newChannel.Accept()
			if err != nil {
				return
			}
			go func() {
				for req := range requests {
					_ = req.Reply(req.Type == "subsystem", nil)
				}
			}()
			go func() {
				defer channel.Close()
				if server, err := pkgsftp.NewServer(channel); err == nil {
					_ = server.Serve()
				}
			}()
		}
	}()
	_ = sshConn.Wait()
}

func (s *testSFTPServer) requireAllClosed(t *testing.T) {
	t.Helper()
	require.Positive(t, s.accepted.Load())
	assert.Eventually(t, func() bool { return s.open.Load() == 0 },
		5*time.Second, 10*time.Millisecond, "SSH connections were left open")
}

func runTestStream(t *testing.T, config string) {
	t.Helper()

	builder := service.NewStreamBuilder()
	require.NoError(t, builder.SetYAML(config))
	stream, err := builder.Build()
	require.NoError(t, err)

	ctx, done := context.WithTimeout(context.Background(), 30*time.Second)
	defer done()
	require.NoError(t, stream.Run(ctx))
}

func TestInputClosesSSHConnection(t *testing.T) {
	server := newTestSFTPServer(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "a.txt")
	require.NoError(t, os.WriteFile(path, []byte("hello"), 0o644))

	runTestStream(t, fmt.Sprintf(`
input:
  sftp:
    address: %v
    credentials: { username: foo, password: bar }
    paths: [ '%v/*.txt' ]
    delete_on_finish: true
    scanner: { to_the_end: {} }
output:
  drop: {}
logger:
  level: NONE
`, server.address, dir))

	assert.NoFileExists(t, path)
	server.requireAllClosed(t)
}

func TestOutputClosesSSHConnection(t *testing.T) {
	server := newTestSFTPServer(t)
	path := filepath.Join(t.TempDir(), "b.txt")

	runTestStream(t, fmt.Sprintf(`
input:
  generate: { count: 1, interval: "", mapping: 'root = "hello"' }
output:
  sftp:
    address: %v
    credentials: { username: foo, password: bar }
    path: '%v'
    codec: all-bytes
logger:
  level: NONE
`, server.address, path))

	content, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, "hello", string(content))
	server.requireAllClosed(t)
}
