package iotdb

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	iotdbclient "github.com/apache/iotdb-client-go/v2/client"
	"github.com/apache/iotdb-client-go/v2/common"
	"github.com/apache/iotdb-client-go/v2/rpc"
	"github.com/apache/thrift/lib/go/thrift"
)

// The generated RPC client is used directly so session setup, inserts and close
// calls carry explicit context and socket deadlines.

var (
	errSessionClosed = errors.New("IoTDB session is closed")
	errPoolClosed    = errors.New("IoTDB session pool is closed")
)

type connectionError struct {
	err error
}

func (e *connectionError) Error() string {
	return e.err.Error()
}

func (e *connectionError) Unwrap() error {
	return e.err
}

func newConnectionError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := errors.AsType[*connectionError](err); ok {
		return err
	}
	return &connectionError{err: err}
}

func isConnectionError(err error) bool {
	_, ok := errors.AsType[*connectionError](err)
	return ok
}

type rpcSocket interface {
	thrift.TTransport
	SetSocketTimeout(time.Duration) error
}

type rpcService interface {
	OpenSession(context.Context, *rpc.TSOpenSessionReq) (*rpc.TSOpenSessionResp, error)
	RequestStatementId(context.Context, int64) (int64, error)
	InsertTablet(context.Context, *rpc.TSInsertTabletReq) (*common.TSStatus, error)
	CloseSession(context.Context, *rpc.TSCloseSessionReq) (*common.TSStatus, error)
}

type rpcSession struct {
	cfg       *outputConfig
	svc       rpcService
	transport thrift.TTransport
	socket    rpcSocket
	sessionID int64
	precision int

	mu     sync.Mutex
	dead   bool
	closed bool

	closeOnce sync.Once
	closeErr  error
}

func openRPCSession(ctx context.Context, cfg *outputConfig) (tableSession, error) {
	conf := &thrift.TConfiguration{
		ConnectTimeout: cfg.connectTimeout,
		SocketTimeout:  cfg.requestTimeout,
		MaxFrameSize:   thrift.DEFAULT_MAX_FRAME_SIZE,
	}

	hostPort := net.JoinHostPort(cfg.host, cfg.port)
	var socket rpcSocket
	if cfg.tlsEnabled {
		conf.TLSConfig = cfg.tlsConfig
		socket = thrift.NewTSSLSocketConf(hostPort, conf)
	} else {
		socket = thrift.NewTSocketConf(hostPort, conf)
	}

	trans := thrift.NewTFramedTransportConf(socket, conf)
	success := false
	defer func() {
		if !success {
			_ = trans.Close()
		}
	}()

	openCtx, cancel := context.WithTimeout(ctx, cfg.connectTimeout+cfg.requestTimeout)
	defer cancel()
	stop := context.AfterFunc(openCtx, func() {
		_ = trans.Close()
	})
	defer stop()

	if err := trans.Open(); err != nil {
		return nil, newConnectionError(withContextError(openCtx, fmt.Errorf("open IoTDB connection: %w", err)))
	}

	protocolFactory := thrift.NewTBinaryProtocolFactoryConf(&thrift.TConfiguration{})
	iprot := protocolFactory.GetProtocol(trans)
	oprot := protocolFactory.GetProtocol(trans)
	svc := rpc.NewIClientRPCServiceClient(thrift.NewTStandardClient(iprot, oprot))

	req := rpc.NewTSOpenSessionReq()
	req.ClientProtocol = rpc.TSProtocolVersion_IOTDB_SERVICE_PROTOCOL_V3
	req.ZoneId = "UTC"
	req.Username = cfg.username
	password := cfg.password
	req.Password = &password
	req.Configuration = map[string]string{
		"sql_dialect": "table",
		"version":     "V_1_0",
	}
	if cfg.database != "" {
		req.Configuration["db"] = cfg.database
	}

	resp, err := svc.OpenSession(openCtx, req)
	if err != nil {
		return nil, newConnectionError(withContextError(openCtx, fmt.Errorf("open IoTDB session: %w", err)))
	}
	if err := openCtx.Err(); err != nil {
		return nil, newConnectionError(fmt.Errorf("open IoTDB session: %w", err))
	}
	if resp == nil {
		return nil, newConnectionError(errors.New("IoTDB returned a nil open session response"))
	}
	if resp.Status == nil {
		return nil, newConnectionError(errors.New("IoTDB returned a nil open session status"))
	}
	if err := iotdbclient.VerifySuccess(resp.Status); err != nil {
		return nil, err
	}
	if !resp.IsSetSessionId() {
		return nil, newConnectionError(errors.New("IoTDB open session response is missing a session id"))
	}

	sessionID := resp.GetSessionId()
	if _, err := svc.RequestStatementId(openCtx, sessionID); err != nil {
		return nil, newConnectionError(withContextError(openCtx, fmt.Errorf("request IoTDB statement id: %w", err)))
	}

	precision, err := timestampPrecisionFromConfiguration(resp.Configuration)
	if err != nil {
		return nil, newConnectionError(err)
	}

	success = true
	return &rpcSession{
		cfg:       cfg,
		svc:       svc,
		transport: trans,
		socket:    socket,
		sessionID: sessionID,
		precision: precision,
	}, nil
}

func withContextError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("%w: %v", ctxErr, err)
	}
	return err
}

func timestampPrecisionFromConfiguration(config map[string]string) (int, error) {
	precision, ok := config["timestamp_precision"]
	if !ok || precision == "" {
		return 3, nil
	}
	switch precision {
	case "ms":
		return 3, nil
	case "us":
		return 6, nil
	case "ns":
		return 9, nil
	default:
		return 0, fmt.Errorf("unsupported IoTDB timestamp precision %q", precision)
	}
}

func (s *rpcSession) Precision() int {
	return s.precision
}

func (s *rpcSession) Insert(ctx context.Context, tablet *iotdbclient.Tablet) error {
	s.mu.Lock()
	if s.closed || s.dead {
		s.mu.Unlock()
		return newConnectionError(errSessionClosed)
	}
	s.mu.Unlock()

	req, err := buildInsertTabletRequest(tablet, s.cfg, s.sessionID)
	if err != nil {
		return err
	}

	var status *common.TSStatus
	if err := s.call(ctx, func(callCtx context.Context) error {
		var err error
		status, err = s.svc.InsertTablet(callCtx, req)
		return err
	}); err != nil {
		return newConnectionError(err)
	}
	if status == nil {
		s.markDead()
		return newConnectionError(errors.New("IoTDB returned a nil status"))
	}
	return iotdbclient.VerifySuccess(status)
}

func (s *rpcSession) call(ctx context.Context, fn func(context.Context) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	timeout := s.cfg.requestTimeout
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return context.DeadlineExceeded
		}
		if remaining < timeout {
			timeout = remaining
		}
	}

	if err := s.socket.SetSocketTimeout(timeout); err != nil {
		s.markDead()
		return fmt.Errorf("failed to set IoTDB socket timeout: %w", err)
	}

	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	stop := context.AfterFunc(callCtx, func() {
		_ = s.transport.Close()
	})
	err := fn(callCtx)
	stopped := stop()
	if !stopped {
		s.markDead()
	}
	if err == nil && callCtx.Err() != nil {
		s.markDead()
		return callCtx.Err()
	}
	if err != nil {
		s.markDead()
		if ctxErr := callCtx.Err(); ctxErr != nil {
			return ctxErr
		}
		return err
	}
	return nil
}

func (s *rpcSession) markDead() {
	s.mu.Lock()
	alreadyDead := s.dead
	s.dead = true
	s.mu.Unlock()
	if !alreadyDead {
		_ = s.closeTransport()
	}
}

func (s *rpcSession) closeTransport() error {
	s.closeOnce.Do(func() {
		if s.transport != nil {
			s.closeErr = s.transport.Close()
		}
	})
	return s.closeErr
}

func (s *rpcSession) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	dead := s.dead
	s.mu.Unlock()

	var rpcErr error
	if !dead {
		timeout := s.cfg.closeTimeout()
		if err := s.socket.SetSocketTimeout(timeout); err != nil {
			rpcErr = err
		} else {
			closeCtx, cancel := context.WithTimeout(context.Background(), timeout)
			stop := context.AfterFunc(closeCtx, func() {
				_ = s.transport.Close()
			})
			req := rpc.NewTSCloseSessionReq()
			req.SessionId = s.sessionID
			_, rpcErr = s.svc.CloseSession(closeCtx, req)
			stop()
			cancel()
		}
	}

	closeErr := s.closeTransport()
	if rpcErr != nil {
		return rpcErr
	}
	return closeErr
}

type rpcSessionPool struct {
	cfg        *outputConfig
	sem        chan struct{}
	newSession func(context.Context, *outputConfig) (tableSession, error)

	mu     sync.Mutex
	idle   []tableSession
	closed bool
}

func newRPCSessionPool(cfg *outputConfig, maxInFlight int) *rpcSessionPool {
	if maxInFlight < 1 {
		maxInFlight = 1
	}
	return &rpcSessionPool{
		cfg:        cfg,
		sem:        make(chan struct{}, maxInFlight),
		newSession: openRPCSession,
	}
}

func (p *rpcSessionPool) GetSession(ctx context.Context) (tableSession, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	select {
	case p.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		<-p.sem
		return nil, err
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		<-p.sem
		return nil, newConnectionError(errPoolClosed)
	}
	if idleCount := len(p.idle); idleCount > 0 {
		session := p.idle[idleCount-1]
		p.idle = p.idle[:idleCount-1]
		p.mu.Unlock()
		return session, nil
	}
	p.mu.Unlock()

	session, err := p.newSession(ctx, p.cfg)
	if err != nil {
		if session != nil {
			_ = session.Close()
		}
		<-p.sem
		return nil, err
	}
	if session == nil {
		<-p.sem
		return nil, newConnectionError(errors.New("IoTDB session factory returned a nil session"))
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		_ = session.Close()
		<-p.sem
		return nil, newConnectionError(errPoolClosed)
	}
	p.mu.Unlock()
	return session, nil
}

func (p *rpcSessionPool) PutSession(session tableSession, healthy bool) {
	if !healthy {
		_ = session.Close()
		<-p.sem
		return
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		_ = session.Close()
		<-p.sem
		return
	}
	p.idle = append(p.idle, session)
	p.mu.Unlock()
	<-p.sem
}

func (p *rpcSessionPool) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	idle := p.idle
	p.idle = nil
	p.mu.Unlock()

	var wg sync.WaitGroup
	for _, session := range idle {
		wg.Add(1)
		go func(s tableSession) {
			defer wg.Done()
			_ = s.Close()
		}(session)
	}
	wg.Wait()
}
