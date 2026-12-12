package sftp

import (
	"context"
	"crypto/ed25519"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/pkg/sftp"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"

	"github.com/warpstreamlabs/bento/public/service"
)

// testSFTPServer is an in-process SSH server that serves SFTP from a
// temporary directory and can drop every open connection on demand. Paths
// used by tests must be relative, so that they resolve inside dir.
type testSFTPServer struct {
	address  string
	dir      string
	listener net.Listener

	mu    sync.Mutex
	conns []net.Conn
	live  int // SSH connections that are up
}

func startTestSFTPServer(t *testing.T) *testSFTPServer {
	t.Helper()

	_, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	signer, err := ssh.NewSignerFromKey(key)
	require.NoError(t, err)

	// Clients log in without credentials, so tests configure none.
	conf := &ssh.ServerConfig{NoClientAuth: true}
	conf.AddHostKey(signer)

	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	srv := &testSFTPServer{
		address:  l.Addr().String(),
		dir:      t.TempDir(),
		listener: l,
	}
	t.Cleanup(srv.stop)

	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			srv.mu.Lock()
			srv.conns = append(srv.conns, conn)
			srv.mu.Unlock()
			go srv.serve(conn, conf)
		}
	}()
	return srv
}

func (s *testSFTPServer) serve(conn net.Conn, conf *ssh.ServerConfig) {
	sconn, chans, reqs, err := ssh.NewServerConn(conn, conf)
	if err != nil {
		_ = conn.Close()
		return
	}
	s.mu.Lock()
	s.live++
	s.mu.Unlock()
	go func() {
		_ = sconn.Wait()
		s.mu.Lock()
		s.live--
		s.mu.Unlock()
	}()
	go ssh.DiscardRequests(reqs)

	for newCh := range chans {
		if newCh.ChannelType() != "session" {
			_ = newCh.Reject(ssh.UnknownChannelType, "unsupported channel type")
			continue
		}
		ch, chReqs, err := newCh.Accept()
		if err != nil {
			continue
		}
		go func() {
			for req := range chReqs {
				// An SFTP client starts SFTP by requesting the "sftp"
				// subsystem on the session (RFC 4254 section 6.5), whose
				// payload is the subsystem name. Refuse anything else, such
				// as a shell or exec request.
				var subsystem struct{ Name string }
				ok := req.Type == "subsystem" &&
					ssh.Unmarshal(req.Payload, &subsystem) == nil &&
					subsystem.Name == "sftp"
				_ = req.Reply(ok, nil)
				if ok {
					go func() {
						srv, err := sftp.NewServer(ch, sftp.WithServerWorkingDirectory(s.dir))
						if err != nil {
							_ = ch.Close()
							return
						}
						_ = srv.Serve()
						_ = srv.Close()
					}()
				}
			}
		}()
	}
}

// dropConnections closes every connection the server has accepted, as an
// idle timeout or a network failure would.
func (s *testSFTPServer) dropConnections() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conns {
		_ = c.Close()
	}
	s.conns = nil
}

// stop shuts the server down: it drops every connection and refuses new ones.
func (s *testSFTPServer) stop() {
	_ = s.listener.Close()
	s.dropConnections()
}

// liveConns returns how many SSH connections to the server are still up.
func (s *testSFTPServer) liveConns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.live
}

func (s *testSFTPServer) readFile(t *testing.T, path string) string {
	t.Helper()

	b, err := os.ReadFile(filepath.Join(s.dir, path))
	require.NoError(t, err)
	return string(b)
}

// writeFile writes a file to the server. Its modification time is set a
// minute back, so that the watcher's default minimum_age doesn't hold it back.
func (s *testSFTPServer) writeFile(t *testing.T, path, data string) {
	t.Helper()

	path = filepath.Join(s.dir, path)
	require.NoError(t, os.WriteFile(path, []byte(data), 0o644))
	modTime := time.Now().Add(-time.Minute)
	require.NoError(t, os.Chtimes(path, modTime, modTime))
}

// runStream builds the stream and runs it until it ends or the test ends. The
// returned channel receives the error Run returns.
func runStream(t *testing.T, sb *service.StreamBuilder) (*service.Stream, <-chan error) {
	t.Helper()

	stream, err := sb.Build()
	require.NoError(t, err)

	done := make(chan error, 1)
	stopped := make(chan struct{})
	go func() {
		done <- stream.Run(context.Background())
		close(stopped)
	}()
	t.Cleanup(func() {
		select {
		case <-stopped:
		default:
			_ = stream.StopWithin(5 * time.Second)
		}
	})
	return stream, done
}

// waitForStream waits for a stream started with runStream to end by itself.
func waitForStream(t *testing.T, done <-chan error) {
	t.Helper()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("stream did not end")
	}
}
