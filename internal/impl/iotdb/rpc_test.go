package iotdb

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	iotdbclient "github.com/apache/iotdb-client-go/v2/client"
	"github.com/apache/iotdb-client-go/v2/common"
	"github.com/apache/iotdb-client-go/v2/rpc"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
)

type fakeRPCService struct {
	insertStatus *common.TSStatus
	insertErr    error
	insertBlock  bool
	insertReq    *rpc.TSInsertTabletReq

	closeStatus *common.TSStatus
	closeErr    error
	closeCalls  int
}

func (f *fakeRPCService) OpenSession(context.Context, *rpc.TSOpenSessionReq) (*rpc.TSOpenSessionResp, error) {
	return nil, errors.New("not implemented")
}

func (f *fakeRPCService) RequestStatementId(context.Context, int64) (int64, error) {
	return 0, nil
}

func (f *fakeRPCService) InsertTablet(ctx context.Context, req *rpc.TSInsertTabletReq) (*common.TSStatus, error) {
	f.insertReq = req
	if f.insertBlock {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return f.insertStatus, f.insertErr
}

func (f *fakeRPCService) CloseSession(context.Context, *rpc.TSCloseSessionReq) (*common.TSStatus, error) {
	f.closeCalls++
	return f.closeStatus, f.closeErr
}

type fakeRPCSocket struct {
	closeCalls    int
	socketTimeout time.Duration
	closeErr      error
}

func (s *fakeRPCSocket) Read([]byte) (int, error) {
	return 0, io.EOF
}

func (s *fakeRPCSocket) Write(p []byte) (int, error) {
	return len(p), nil
}

func (s *fakeRPCSocket) Flush(context.Context) error {
	return nil
}

func (s *fakeRPCSocket) Open() error {
	return nil
}

func (s *fakeRPCSocket) IsOpen() bool {
	return s.closeCalls == 0
}

func (s *fakeRPCSocket) Close() error {
	s.closeCalls++
	return s.closeErr
}

func (s *fakeRPCSocket) RemainingBytes() uint64 {
	return 0
}

func (s *fakeRPCSocket) SetSocketTimeout(timeout time.Duration) error {
	s.socketTimeout = timeout
	return nil
}

func newTestRPCSession(t *testing.T, svc rpcService) (*rpcSession, *fakeRPCSocket, *iotdbclient.Tablet, *outputConfig) {
	t.Helper()

	cfg := testOutputConfig(
		testColumn("id", iotdbclient.STRING, iotdbclient.TAG),
		testColumn("value", iotdbclient.DOUBLE, iotdbclient.FIELD),
	)
	cfg.timestampField = ""
	msg := service.NewMessage([]byte(`{"id":"a","value":1.5}`))
	tablet, fails, err := buildTablet(service.MessageBatch{msg}, cfg, 3)
	require.NoError(t, err)
	require.Empty(t, fails)
	require.NotNil(t, tablet)

	socket := &fakeRPCSocket{}
	return &rpcSession{
		cfg:       cfg,
		svc:       svc,
		transport: socket,
		socket:    socket,
		sessionID: 42,
		precision: 3,
	}, socket, tablet, cfg
}

func TestRPCSessionInsertSuccess(t *testing.T) {
	t.Parallel()

	svc := &fakeRPCService{insertStatus: &common.TSStatus{Code: iotdbclient.SuccessStatus}}
	session, socket, tablet, cfg := newTestRPCSession(t, svc)

	require.NoError(t, session.Insert(t.Context(), tablet))
	require.NotNil(t, svc.insertReq)
	require.Equal(t, int64(42), svc.insertReq.SessionId)
	require.Equal(t, cfg.table, svc.insertReq.PrefixPath)
	require.Equal(t, int32(1), svc.insertReq.Size)
	require.Len(t, svc.insertReq.Types, 2)
	require.Equal(t, int32(iotdbclient.STRING), svc.insertReq.Types[0])
	require.Equal(t, []int8{int8(iotdbclient.TAG), int8(iotdbclient.FIELD)}, svc.insertReq.ColumnCategories)
	require.Equal(t, cfg.requestTimeout, socket.socketTimeout)
	require.False(t, session.dead)
	require.Equal(t, 0, socket.closeCalls)
}

func TestRPCSessionInsertServerError(t *testing.T) {
	t.Parallel()

	svc := &fakeRPCService{insertStatus: &common.TSStatus{Code: 701}}
	session, socket, tablet, _ := newTestRPCSession(t, svc)

	err := session.Insert(t.Context(), tablet)
	require.Error(t, err)
	require.False(t, isConnectionError(err))
	require.False(t, session.dead)
	require.Equal(t, 0, socket.closeCalls)
}

func TestRPCSessionInsertConnectionError(t *testing.T) {
	t.Parallel()

	svc := &fakeRPCService{insertErr: errors.New("connection reset")}
	session, socket, tablet, _ := newTestRPCSession(t, svc)

	err := session.Insert(t.Context(), tablet)
	require.Error(t, err)
	require.True(t, isConnectionError(err))
	require.True(t, session.dead)
	require.Greater(t, socket.closeCalls, 0)
}

func TestRPCSessionInsertContextTimeout(t *testing.T) {
	t.Parallel()

	svc := &fakeRPCService{insertBlock: true}
	session, socket, tablet, cfg := newTestRPCSession(t, svc)
	cfg.requestTimeout = 20 * time.Millisecond

	start := time.Now()
	err := session.Insert(context.Background(), tablet)
	elapsed := time.Since(start)

	require.Error(t, err)
	require.True(t, isConnectionError(err))
	require.Less(t, elapsed, 2*time.Second)
	require.True(t, session.dead)
	require.Greater(t, socket.closeCalls, 0)
}

func TestRPCSessionCloseClosesTransportOnRPCError(t *testing.T) {
	t.Parallel()

	svc := &fakeRPCService{
		closeStatus: &common.TSStatus{Code: 701},
		closeErr:    errors.New("close failed"),
	}
	session, socket, _, _ := newTestRPCSession(t, svc)

	err := session.Close()
	require.ErrorIs(t, err, svc.closeErr)
	require.Equal(t, 1, svc.closeCalls)
	require.Greater(t, socket.closeCalls, 0)
	require.True(t, session.closed)

	require.NoError(t, session.Close())
	require.Equal(t, 1, svc.closeCalls)
}

func TestRPCSessionCloseSkipsRPCWhenDead(t *testing.T) {
	t.Parallel()

	svc := &fakeRPCService{}
	session, socket, _, _ := newTestRPCSession(t, svc)
	session.markDead()

	require.NoError(t, session.Close())
	require.Equal(t, 0, svc.closeCalls)
	require.Greater(t, socket.closeCalls, 0)
}

type fakePoolSession struct {
	precision int
	closed    bool
}

func (s *fakePoolSession) Insert(context.Context, *iotdbclient.Tablet) error {
	return nil
}

func (s *fakePoolSession) Precision() int {
	return s.precision
}

func (s *fakePoolSession) Close() error {
	s.closed = true
	return nil
}

func TestRPCSessionPoolReusesIdleSession(t *testing.T) {
	t.Parallel()

	var created []*fakePoolSession
	pool := &rpcSessionPool{
		cfg: testOutputConfig(),
		sem: make(chan struct{}, 2),
		newSession: func(context.Context, *outputConfig) (tableSession, error) {
			session := &fakePoolSession{precision: 3}
			created = append(created, session)
			return session, nil
		},
	}

	first, err := pool.GetSession(t.Context())
	require.NoError(t, err)
	pool.PutSession(first, true)

	second, err := pool.GetSession(t.Context())
	require.NoError(t, err)
	require.Same(t, first, second)
	require.Len(t, created, 1)

	pool.PutSession(second, true)
	pool.Close()
	require.True(t, created[0].closed)
}

func TestRPCSessionPoolClosesUnhealthySession(t *testing.T) {
	t.Parallel()

	var created []*fakePoolSession
	pool := &rpcSessionPool{
		cfg: testOutputConfig(),
		sem: make(chan struct{}, 2),
		newSession: func(context.Context, *outputConfig) (tableSession, error) {
			session := &fakePoolSession{precision: 3}
			created = append(created, session)
			return session, nil
		},
	}

	first, err := pool.GetSession(t.Context())
	require.NoError(t, err)
	pool.PutSession(first, false)
	require.True(t, created[0].closed)

	second, err := pool.GetSession(t.Context())
	require.NoError(t, err)
	require.NotSame(t, first, second)
	require.Len(t, created, 2)

	pool.PutSession(second, true)
	pool.Close()
}

func TestRPCSessionPoolCloseWithActiveSession(t *testing.T) {
	t.Parallel()

	created := &fakePoolSession{precision: 3}
	pool := &rpcSessionPool{
		cfg: testOutputConfig(),
		sem: make(chan struct{}, 1),
		newSession: func(context.Context, *outputConfig) (tableSession, error) {
			return created, nil
		},
	}

	session, err := pool.GetSession(t.Context())
	require.NoError(t, err)
	pool.Close()

	pool.PutSession(session, true)
	require.True(t, created.closed)

	_, err = pool.GetSession(t.Context())
	require.Error(t, err)
	require.True(t, isConnectionError(err))
}

func TestRPCSessionPoolGetSessionError(t *testing.T) {
	t.Parallel()

	pool := &rpcSessionPool{
		cfg: testOutputConfig(),
		sem: make(chan struct{}, 1),
		newSession: func(context.Context, *outputConfig) (tableSession, error) {
			return nil, errors.New("dial failed")
		},
	}

	_, err := pool.GetSession(t.Context())
	require.Error(t, err)
}

func TestRPCSessionPoolClosesSessionReturnedWithError(t *testing.T) {
	t.Parallel()

	session := &fakePoolSession{}
	pool := &rpcSessionPool{
		cfg: testOutputConfig(),
		sem: make(chan struct{}, 1),
		newSession: func(context.Context, *outputConfig) (tableSession, error) {
			return session, errors.New("dial failed")
		},
	}

	_, err := pool.GetSession(t.Context())
	require.Error(t, err)
	require.True(t, session.closed)
}

func TestRPCSessionPoolGetSessionNil(t *testing.T) {
	t.Parallel()

	pool := &rpcSessionPool{
		cfg: testOutputConfig(),
		sem: make(chan struct{}, 1),
		newSession: func(context.Context, *outputConfig) (tableSession, error) {
			return nil, nil
		},
	}

	_, err := pool.GetSession(t.Context())
	require.Error(t, err)
	require.True(t, isConnectionError(err))
}

func TestRPCSessionPoolGetSessionContextCanceled(t *testing.T) {
	t.Parallel()

	pool := &rpcSessionPool{
		cfg: testOutputConfig(),
		sem: make(chan struct{}, 1),
		newSession: func(context.Context, *outputConfig) (tableSession, error) {
			return &fakePoolSession{precision: 3}, nil
		},
	}
	session, err := pool.GetSession(t.Context())
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = pool.GetSession(ctx)
	require.ErrorIs(t, err, context.Canceled)

	pool.PutSession(session, true)
	pool.Close()
}

func startHangingRPCServer(t *testing.T) (string, <-chan struct{}) {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = listener.Close()
	})

	closed := make(chan struct{})
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			close(closed)
			return
		}
		buf := make([]byte, 1024)
		for {
			if _, err := conn.Read(buf); err != nil {
				_ = conn.Close()
				close(closed)
				return
			}
		}
	}()

	return listener.Addr().String(), closed
}

func testOpenSessionConfig(t *testing.T, address string, connectTimeout, requestTimeout time.Duration) *outputConfig {
	t.Helper()
	host, port, err := net.SplitHostPort(address)
	require.NoError(t, err)
	return &outputConfig{
		address:        address,
		host:           host,
		port:           port,
		database:       "iotdb",
		username:       "root",
		password:       "root",
		connectTimeout: connectTimeout,
		requestTimeout: requestTimeout,
	}
}

func TestOpenRPCSessionTimeoutAndCleanup(t *testing.T) {
	t.Parallel()

	t.Run("request timeout", func(t *testing.T) {
		t.Parallel()
		address, closed := startHangingRPCServer(t)
		cfg := testOpenSessionConfig(t, address, 200*time.Millisecond, 100*time.Millisecond)

		start := time.Now()
		_, err := openRPCSession(context.Background(), cfg)
		elapsed := time.Since(start)

		require.Error(t, err)
		require.True(t, isConnectionError(err))
		require.Less(t, elapsed, 2*time.Second)
		select {
		case <-closed:
		case <-time.After(2 * time.Second):
			t.Fatal("connection was not closed after handshake timeout")
		}
	})

	t.Run("context cancellation", func(t *testing.T) {
		t.Parallel()
		address, closed := startHangingRPCServer(t)
		cfg := testOpenSessionConfig(t, address, time.Second, 30*time.Second)

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		start := time.Now()
		_, err := openRPCSession(ctx, cfg)
		elapsed := time.Since(start)

		require.Error(t, err)
		require.True(t, isConnectionError(err))
		require.Less(t, elapsed, 2*time.Second)
		select {
		case <-closed:
		case <-time.After(2 * time.Second):
			t.Fatal("connection was not closed after context cancellation")
		}
	})
}
