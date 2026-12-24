package nats

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
	"github.com/warpstreamlabs/bento/public/service/integration"
)

func startInboxPrefixServer(t *testing.T, jetStream bool, users ...*natsserver.User) *natsserver.Server {
	t.Helper()

	opts := &natsserver.Options{
		Host:      "127.0.0.1",
		Port:      -1,
		NoLog:     true,
		NoSigs:    true,
		JetStream: jetStream,
		StoreDir:  t.TempDir(),
		Users:     users,
	}
	srv, err := natsserver.NewServer(opts)
	require.NoError(t, err)
	go srv.Start()
	require.True(t, srv.ReadyForConnections(10*time.Second))
	t.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
	})
	return srv
}

func inboxPrefixTestURL(srv *natsserver.Server, username, password string) string {
	return fmt.Sprintf("nats://%s:%s@%s", username, password, srv.Addr().String())
}

func connectInboxPrefixTestNATS(t *testing.T, srv *natsserver.Server, username, password string, opts ...nats.Option) *nats.Conn {
	t.Helper()

	opts = append([]nats.Option{nats.UserInfo(username, password)}, opts...)
	nc, err := nats.Connect(srv.ClientURL(), opts...)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	return nc
}

func requireInboxPrefixSubscriptionDenied(t *testing.T, srv *natsserver.Server, username, password, subject string) {
	t.Helper()

	errCh := make(chan error, 1)
	nc := connectInboxPrefixTestNATS(t, srv, username, password, nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
		select {
		case errCh <- err:
		default:
		}
	}))
	_, err := nc.Subscribe(subject, func(*nats.Msg) {})
	require.NoError(t, err)
	require.NoError(t, nc.Flush())

	select {
	case err := <-errCh:
		require.ErrorContains(t, err, "Permissions Violation")
	case <-time.After(5 * time.Second):
		t.Fatalf("expected a permissions error for subscription to %q", subject)
	}
}

func newInboxPrefixRequestReply(t *testing.T, url, subject, inboxPrefix string) *requestReplyProcessor {
	t.Helper()

	config := fmt.Sprintf(`
urls: [ %s ]
subject: %s
timeout: 3s
`, url, subject)
	if inboxPrefix != "" {
		config += "inbox_prefix: " + inboxPrefix + "\n"
	}
	parsed, err := natsRequestReplyConfig().ParseYAML(config, nil)
	require.NoError(t, err)
	processor, err := newRequestReplyProcessor(parsed, service.MockResources())
	require.NoError(t, err)
	r := processor.(*requestReplyProcessor)
	t.Cleanup(func() {
		require.NoError(t, r.Close(context.Background()))
	})
	return r
}

func processInboxPrefixRequest(t *testing.T, r *requestReplyProcessor, payload string) []byte {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	batch, err := r.Process(ctx, service.NewMessage([]byte(payload)))
	require.NoError(t, err)
	require.Len(t, batch, 1)
	response, err := batch[0].AsBytes()
	require.NoError(t, err)
	return response
}

func requireNATSReconnect(t *testing.T, nc *nats.Conn) {
	t.Helper()

	reconnects := nc.Stats().Reconnects
	require.NoError(t, nc.ForceReconnect())
	require.Eventually(t, func() bool {
		return nc.IsConnected() && nc.Stats().Reconnects > reconnects
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, nc.Flush())
}

func TestIntegrationNatsInboxPrefixRequestReply(t *testing.T) {
	integration.CheckSkip(t)

	const (
		scopedPrefix = "_INBOX.hydraulics.flow.alpha"
		subject      = "service.echo"
	)
	srv := startInboxPrefixServer(t, false,
		&natsserver.User{Username: "admin", Password: "admin-password"},
		&natsserver.User{
			Username: "alpha",
			Password: "alpha-password",
			Permissions: &natsserver.Permissions{
				Publish:   &natsserver.SubjectPermission{Allow: []string{subject}},
				Subscribe: &natsserver.SubjectPermission{Allow: []string{scopedPrefix + ".>"}},
			},
		},
		&natsserver.User{
			Username: "responder",
			Password: "responder-password",
			Permissions: &natsserver.Permissions{
				Publish:   &natsserver.SubjectPermission{Allow: []string{scopedPrefix + ".>"}},
				Subscribe: &natsserver.SubjectPermission{Allow: []string{subject}},
			},
		},
	)

	// There is deliberately no _INBOX.> subscribe permission, nor permission to
	// subscribe to another principal's scoped prefix.
	requireInboxPrefixSubscriptionDenied(t, srv, "alpha", "alpha-password", "_INBOX.>")
	requireInboxPrefixSubscriptionDenied(t, srv, "alpha", "alpha-password", "_INBOX.hydraulics.flow.beta.>")

	t.Run("scoped and reconnect", func(t *testing.T) {
		responder := connectInboxPrefixTestNATS(t, srv, "responder", "responder-password")
		replySubjects := make(chan string, 2)
		_, err := responder.Subscribe(subject, func(msg *nats.Msg) {
			replySubjects <- msg.Reply
			_ = msg.Respond(append([]byte("re: "), msg.Data...))
		})
		require.NoError(t, err)
		require.NoError(t, responder.Flush())

		r := newInboxPrefixRequestReply(t, inboxPrefixTestURL(srv, "alpha", "alpha-password"), subject, scopedPrefix)
		assert.Equal(t, []byte("re: first"), processInboxPrefixRequest(t, r, "first"))
		assert.True(t, strings.HasPrefix(<-replySubjects, scopedPrefix+"."))

		requireNATSReconnect(t, r.natsConn)
		assert.Equal(t, []byte("re: second"), processInboxPrefixRequest(t, r, "second"))
		assert.True(t, strings.HasPrefix(<-replySubjects, scopedPrefix+"."))
	})

	t.Run("default", func(t *testing.T) {
		const defaultSubject = "service.default"
		responder := connectInboxPrefixTestNATS(t, srv, "admin", "admin-password")
		replySubjects := make(chan string, 1)
		_, err := responder.Subscribe(defaultSubject, func(msg *nats.Msg) {
			replySubjects <- msg.Reply
			_ = msg.Respond(msg.Data)
		})
		require.NoError(t, err)
		require.NoError(t, responder.Flush())

		r := newInboxPrefixRequestReply(t, inboxPrefixTestURL(srv, "admin", "admin-password"), defaultSubject, "")
		assert.Equal(t, []byte("default"), processInboxPrefixRequest(t, r, "default"))
		assert.Empty(t, r.connDetails.inboxPrefix)
		assert.True(t, strings.HasPrefix(<-replySubjects, nats.InboxPrefix))
	})
}

func newInboxPrefixJetStreamReader(t *testing.T, url, inboxPrefix, fields string) *jetStreamReader {
	t.Helper()

	parsed, err := natsJetStreamInputConfig().ParseYAML(fmt.Sprintf(`
urls: [ %s ]
inbox_prefix: %s
%s
`, url, inboxPrefix, fields), nil)
	require.NoError(t, err)
	r, err := newJetStreamReaderFromConfig(parsed, service.MockResources())
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, r.Close(ctx))
	})
	return r
}

func readInboxPrefixJetStreamMessage(t *testing.T, r *jetStreamReader) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	msg, ack, err := r.Read(ctx)
	require.NoError(t, err)
	require.NotNil(t, msg)
	require.NoError(t, ack(ctx, nil))
}

func TestIntegrationNatsInboxPrefixJetStream(t *testing.T) {
	integration.CheckSkip(t)

	const (
		streamName   = "EVENTS"
		alphaPrefix  = "_INBOX.hydraulics.flow.alpha"
		betaPrefix   = "_INBOX.hydraulics.flow.beta"
		alphaDeliver = "delivery.hydraulics.flow.alpha"
		betaDeliver  = "delivery.hydraulics.flow.beta"
	)
	consumerPermissions := func(prefix, deliverSubject string) *natsserver.Permissions {
		return &natsserver.Permissions{
			Publish: &natsserver.SubjectPermission{Allow: []string{
				"events.publish",
				"$JS.API.CONSUMER.>",
				"$JS.API.MSG.NEXT.>",
				"$JS.ACK.>",
			}},
			Subscribe: &natsserver.SubjectPermission{Allow: []string{prefix + ".>", deliverSubject}},
		}
	}
	srv := startInboxPrefixServer(t, true,
		&natsserver.User{Username: "admin", Password: "admin-password"},
		&natsserver.User{Username: "alpha", Password: "alpha-password", Permissions: consumerPermissions(alphaPrefix, alphaDeliver)},
		&natsserver.User{Username: "beta", Password: "beta-password", Permissions: consumerPermissions(betaPrefix, betaDeliver)},
	)
	adminConn := connectInboxPrefixTestNATS(t, srv, "admin", "admin-password")
	adminJS, err := adminConn.JetStream()
	require.NoError(t, err)
	_, err = adminJS.AddStream(&nats.StreamConfig{Name: streamName, Subjects: []string{"events.>"}})
	require.NoError(t, err)

	requireInboxPrefixSubscriptionDenied(t, srv, "alpha", "alpha-password", "_INBOX.>")
	requireInboxPrefixSubscriptionDenied(t, srv, "alpha", "alpha-password", betaPrefix+".>")
	requireInboxPrefixSubscriptionDenied(t, srv, "beta", "beta-password", alphaPrefix+".>")

	t.Run("publish response", func(t *testing.T) {
		parsed, err := natsJetStreamOutputConfig().ParseYAML(fmt.Sprintf(`
urls: [ %s ]
inbox_prefix: %s
subject: events.publish
`, inboxPrefixTestURL(srv, "alpha", "alpha-password"), alphaPrefix), nil)
		require.NoError(t, err)
		w, err := newJetStreamWriterFromConfig(parsed, service.MockResources())
		require.NoError(t, err)
		require.NoError(t, w.Connect(context.Background()))
		t.Cleanup(func() {
			require.NoError(t, w.Close(context.Background()))
		})
		require.NoError(t, w.Write(context.Background(), service.NewMessage([]byte("published"))))

		info, err := adminJS.StreamInfo(streamName)
		require.NoError(t, err)
		assert.Equal(t, uint64(1), info.State.Msgs)
	})

	t.Run("dynamic push queues and reconnect", func(t *testing.T) {
		alpha := newInboxPrefixJetStreamReader(t, inboxPrefixTestURL(srv, "alpha", "alpha-password"), alphaPrefix, fmt.Sprintf(`
subject: events.dynamic
stream: %s
durable: dynamic-alpha
queue: dynamic-alpha-queue
`, streamName))
		beta := newInboxPrefixJetStreamReader(t, inboxPrefixTestURL(srv, "beta", "beta-password"), betaPrefix, fmt.Sprintf(`
subject: events.dynamic
stream: %s
durable: dynamic-beta
queue: dynamic-beta-queue
`, streamName))
		require.NoError(t, alpha.Connect(context.Background()))
		require.NoError(t, beta.Connect(context.Background()))
		assert.True(t, strings.HasPrefix(alpha.natsSub.Subject, alphaPrefix+"."))
		assert.True(t, strings.HasPrefix(beta.natsSub.Subject, betaPrefix+"."))

		_, err = adminJS.Publish("events.dynamic", []byte("first"))
		require.NoError(t, err)
		readInboxPrefixJetStreamMessage(t, alpha)
		readInboxPrefixJetStreamMessage(t, beta)

		requireNATSReconnect(t, alpha.natsConn)
		_, err = adminJS.Publish("events.dynamic", []byte("second"))
		require.NoError(t, err)
		readInboxPrefixJetStreamMessage(t, alpha)
		readInboxPrefixJetStreamMessage(t, beta)
	})

	t.Run("bound push consumers use exact delivery subjects", func(t *testing.T) {
		for _, test := range []struct {
			name           string
			username       string
			password       string
			prefix         string
			deliverSubject string
			subjectField   string
		}{
			{
				name:           "explicit delivery subject",
				username:       "alpha",
				password:       "alpha-password",
				prefix:         alphaPrefix,
				deliverSubject: alphaDeliver,
				subjectField:   "subject: " + alphaDeliver,
			},
			{
				name:           "discovered delivery subject",
				username:       "beta",
				password:       "beta-password",
				prefix:         betaPrefix,
				deliverSubject: betaDeliver,
			},
		} {
			t.Run(test.name, func(t *testing.T) {
				durable := "bound-" + test.username
				_, err := adminJS.AddConsumer(streamName, &nats.ConsumerConfig{
					Durable:        durable,
					FilterSubject:  "events.bound",
					DeliverSubject: test.deliverSubject,
					DeliverGroup:   durable + "-queue",
					DeliverPolicy:  nats.DeliverNewPolicy,
					AckPolicy:      nats.AckExplicitPolicy,
					AckWait:        42 * time.Second,
					MaxAckPending:  17,
				})
				require.NoError(t, err)

				r := newInboxPrefixJetStreamReader(t, inboxPrefixTestURL(srv, test.username, test.password), test.prefix, fmt.Sprintf(`
%s
stream: %s
durable: %s
queue: %s-queue
bind: true
`, test.subjectField, streamName, durable, durable))
				require.NoError(t, r.Connect(context.Background()))
				assert.Equal(t, test.deliverSubject, r.natsSub.Subject)

				_, err = adminJS.Publish("events.bound", []byte(test.username))
				require.NoError(t, err)
				readInboxPrefixJetStreamMessage(t, r)
			})
		}
	})

	t.Run("bound pull consumer", func(t *testing.T) {
		_, err := adminJS.AddConsumer(streamName, &nats.ConsumerConfig{
			Durable:       "pull-alpha",
			FilterSubject: "events.pull",
			AckPolicy:     nats.AckExplicitPolicy,
		})
		require.NoError(t, err)

		r := newInboxPrefixJetStreamReader(t, inboxPrefixTestURL(srv, "alpha", "alpha-password"), alphaPrefix, fmt.Sprintf(`
stream: %s
durable: pull-alpha
bind: true
`, streamName))
		require.NoError(t, r.Connect(context.Background()))
		assert.True(t, strings.HasPrefix(r.natsSub.Subject, alphaPrefix+"."))

		_, err = adminJS.Publish("events.pull", []byte("pulled"))
		require.NoError(t, err)
		readInboxPrefixJetStreamMessage(t, r)
	})
}
