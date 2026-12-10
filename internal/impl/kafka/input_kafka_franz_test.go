package kafka

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dockernetwork "github.com/moby/moby/api/types/network"
	"github.com/ory/dockertest/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/warpstreamlabs/bento/public/service"
	"github.com/warpstreamlabs/bento/public/service/integration"
)

func TestInputKafkaFranzConfig(t *testing.T) {
	testCases := []struct {
		name        string
		conf        string
		errContains string
	}{
		{
			name: "single broker",
			conf: `
seed_brokers: [ broker_1 ]
topics: [ test ]
consumer_group: test
`,
		},
		{
			name: "multiple brokers",
			conf: `
seed_brokers: [ broker_1, broker_2 ]
topics: [ test ]
consumer_group: test
`,
		},
		{
			name: "multiple nested brokers",
			conf: `
seed_brokers: [ "broker_1,broker_2", "broker_3" ]
topics: [ test ]
consumer_group: test
`,
		},
		{
			name: "fail no brokers",
			conf: `
seed_brokers: [ ]
topics: [ test ]
consumer_group: test
`,
			errContains: "you must provide at least one address in 'seed_brokers'",
		},
		{
			name: "no seed broker should be empty string",
			conf: `
seed_brokers: [ "", "broker_1" ]
topic: foo
`,
			errContains: "seed broker address cannot be empty",
		},
	}

	for _, test := range testCases {
		t.Run(test.name, func(t *testing.T) {
			conf, err := franzKafkaInputConfig().ParseYAML(test.conf, nil)
			require.NoError(t, err)

			_, err = newFranzKafkaReaderFromConfig(conf, service.MockResources())
			if test.errContains == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				assert.Contains(t, err.Error(), test.errContains)
			}
		})
	}
}

func TestInputKafkaFranzRetriableError(t *testing.T) {
	conf, err := franzKafkaInputConfig().ParseYAML(`
seed_brokers: [ localhost:9092 ]
topics: [ foo ]
consumer_group: test-group
reconnect_on_unknown_topic_or_partition: true
batching:
  count: 10
`, nil)
	require.NoError(t, err)

	reconnectReader, err := newFranzKafkaReaderFromConfig(conf, service.MockResources())
	require.NoError(t, err)

	conf, err = franzKafkaInputConfig().ParseYAML(`
seed_brokers: [ localhost:9092 ]
topics: [ foo ]
consumer_group: test-group
checkpoint_limit: 100
batching:
  count: 10
`, nil)
	require.NoError(t, err)
	defaultReader, err := newFranzKafkaReaderFromConfig(conf, service.MockResources())
	require.NoError(t, err)

	testCases := []struct {
		description                    string
		err                            error
		reconnectReaderExpected        bool
		disableReconnectReaderExpected bool
	}{
		{
			description:                    "context canceled error",
			err:                            context.Canceled,
			reconnectReaderExpected:        true,
			disableReconnectReaderExpected: true,
		},
		{
			description:                    "not kerr",
			err:                            errors.New("foo"),
			reconnectReaderExpected:        false,
			disableReconnectReaderExpected: false,
		},
		{
			description:                    "unknown topic or partition error",
			err:                            kerr.UnknownTopicOrPartition,
			reconnectReaderExpected:        false,
			disableReconnectReaderExpected: true,
		},
		{
			description:                    "unknown topic ID error",
			err:                            kerr.UnknownTopicID,
			reconnectReaderExpected:        false,
			disableReconnectReaderExpected: true,
		},
		{
			description: "retriable error",
			// This is a retriable error.
			err:                            kerr.UnstableOffsetCommit,
			reconnectReaderExpected:        true,
			disableReconnectReaderExpected: true,
		},
		{
			description: "not retriable error",
			// This is not a retriable error.
			err:                            kerr.ResourceNotFound,
			reconnectReaderExpected:        false,
			disableReconnectReaderExpected: false,
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.description, func(t *testing.T) {
			require.Equal(t, testCase.reconnectReaderExpected, reconnectReader.isRetriableError(testCase.err))
			require.Equal(t, testCase.disableReconnectReaderExpected, defaultReader.isRetriableError(testCase.err))
		})
	}
}

// A non-retriable fetch error (here TOPIC_AUTHORIZATION_FAILED, as with a missing ACL) must not make the
// input reconnect in a tight loop: every reconnect is a new client (DNS, TLS handshake, metadata request),
// and Connect always succeeds, so Bento's connect backoff never applies. The input must back off instead,
// and pick the topic up once the error is gone.
func TestInputKafkaFranzBacksOffOnNonRetriableError(t *testing.T) {
	ctx := t.Context()

	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "foo"))
	require.NoError(t, err)
	t.Cleanup(cluster.Close)
	seed := cluster.ListenAddrs()[0]

	producer, err := kgo.NewClient(kgo.SeedBrokers(seed), kgo.DefaultProduceTopic("foo"))
	require.NoError(t, err)
	t.Cleanup(producer.Close)
	meta, err := kadm.NewClient(producer).BrokerMetadata(ctx)
	require.NoError(t, err)

	// While denied, answer every metadata request for a topic like a broker whose ACLs don't allow it.
	var denied atomic.Bool
	denied.Store(true)
	var metadataRequests atomic.Int64
	cluster.ControlKey(int16(kmsg.Metadata), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		req := kreq.(*kmsg.MetadataRequest)
		if !denied.Load() || len(req.Topics) == 0 {
			return nil, nil, false
		}
		metadataRequests.Add(1)
		resp := req.ResponseKind().(*kmsg.MetadataResponse)
		for _, b := range meta.Brokers {
			rb := kmsg.NewMetadataResponseBroker()
			rb.NodeID, rb.Host, rb.Port, rb.Rack = b.NodeID, b.Host, b.Port, b.Rack
			resp.Brokers = append(resp.Brokers, rb)
		}
		resp.ControllerID = meta.Controller
		for _, rt := range req.Topics {
			st := kmsg.NewMetadataResponseTopic()
			st.Topic = rt.Topic
			st.ErrorCode = kerr.TopicAuthorizationFailed.Code
			resp.Topics = append(resp.Topics, st)
		}
		return resp, nil, true
	})

	builder := service.NewStreamBuilder()
	require.NoError(t, builder.SetLoggerYAML(`level: off`))
	require.NoError(t, builder.AddInputYAML(fmt.Sprintf(`
kafka_franz:
  seed_brokers: [ %s ]
  topics: [ foo ]
  consumer_group: test-group
  start_from_oldest: true
`, seed)))
	received := make(chan string, 10)
	require.NoError(t, builder.AddConsumerFunc(func(_ context.Context, m *service.Message) error {
		b, err := m.AsBytes()
		if err != nil {
			return err
		}
		received <- string(b)
		return nil
	}))
	stream, err := builder.Build()
	require.NoError(t, err)
	go func() {
		if err := stream.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			assert.NoError(t, err)
		}
	}()
	t.Cleanup(func() {
		stopCtx, done := context.WithTimeout(context.Background(), 10*time.Second)
		defer done()
		_ = stream.Stop(stopCtx)
	})

	time.Sleep(time.Second)
	// Without the backoff this is several thousand requests in 1s.
	requests := metadataRequests.Load()
	t.Logf("metadata requests in 1s while the topic is denied: %d", requests)
	require.Positive(t, requests, "the denied topic was never requested")
	assert.Less(t, requests, int64(50), "metadata requests while the topic is denied")

	// The ACL appears: the same input must now consume the topic.
	denied.Store(false)
	require.NoError(t, producer.ProduceSync(ctx, &kgo.Record{Value: []byte("after the ACL")}).FirstErr())
	select {
	case v := <-received:
		assert.Equal(t, "after the ACL", v)
	case <-time.After(30 * time.Second):
		t.Fatal("no record consumed after the topic became accessible")
	}
}

// This test asserts that if reconnect_on_unknown_topic_or_partition is set to true
// and the reader sees an unknown topic error, it will force a reconnect.
func TestIntegrationFranzInputDetectUnknownTopicError(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	ctx, cc := context.WithCancel(context.Background())
	defer cc()

	pool := dockertest.NewPoolT(t, "", dockertest.WithMaxWait(time.Minute))

	kafkaPort, err := integration.GetFreePort()
	require.NoError(t, err)

	kafkaPortStr := strconv.Itoa(kafkaPort)

	_ = pool.RunT(t, "apache/kafka-native",
		dockertest.WithTag("latest"),
		dockertest.WithPortBindings(dockernetwork.PortMap{
			dockernetwork.MustParsePort("9092/tcp"): {{HostPort: kafkaPortStr}},
		}),
		dockertest.WithEnv([]string{
			"KAFKA_NODE_ID=0",
			"KAFKA_PROCESS_ROLES=controller,broker",
			"KAFKA_CONTROLLER_QUORUM_VOTERS=0@localhost:9093",
			"KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
			"KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,CONTROLLER://:9093",
			"KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:" + kafkaPortStr,
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
			"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
		}),
		dockertest.WithoutReuse(),
	)

	brokerAddress := "localhost:" + kafkaPortStr
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokerAddress))
	require.NoError(t, err)
	defer cl.Close()

	kgoClient, err := kgo.NewClient(
		kgo.SeedBrokers(fmt.Sprintf("%s:%d", "localhost", kafkaPort)),
		kgo.RequestRetries(1),
		kgo.DisableIdempotentWrite(),
	)
	require.NoError(t, err)

	admin := kadm.NewClient(kgoClient)
	require.Eventually(t, func() bool {
		_, err := admin.Metadata(ctx)
		return err == nil
	}, 20*time.Second, 100*time.Millisecond)
	_, err = admin.CreateTopic(ctx, 1, 1, nil, "foo")
	require.NoError(t, err)

	conf, err := franzKafkaInputConfig().ParseYAML(fmt.Sprintf(`
seed_brokers: [ localhost:%v ]
topics: [ foo ]
consumer_group: test-group
checkpoint_limit: 100
commit_period: 1s
metadata_max_age: 5s
batching:
  count: 10
reconnect_on_unknown_topic_or_partition: true
`, kafkaPortStr), nil)
	require.NoError(t, err)

	reader, err := newFranzKafkaReaderFromConfig(conf, service.MockResources())
	require.NoError(t, err)

	err = reader.Connect(ctx)
	require.NoError(t, err)

	time.Sleep(2 * time.Second)
	_, err = admin.DeleteTopic(ctx, "foo")
	require.NoError(t, err)

	timeoutCtx, cc := context.WithTimeout(ctx, time.Second*10)
	defer cc()

	timer := time.NewTicker(time.Second)
	defer timer.Stop()

	for {
		select {
		case <-timer.C:
			if reader.getBatchChan() == nil {
				// The connect goroutine will set batch chan to nil before it terminates.
				// If the reader was able to terminate the connect loop before the timeout,
				// this means that Connect successfully terminated after
				// seeing the unknown topic partition error.
				return
			}
		case <-timeoutCtx.Done():
			t.Fatalf("connect should've stopped before timeout due to unknown topic error")
		}
	}
}

// This test asserts that if reconnect_on_unknown_topic_or_partition is set to true,
// the input reader can handle recreated topics.
func TestIntegrationFranzInputReconnectUnknownTopicError(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	ctx := t.Context()

	pool := dockertest.NewPoolT(t, "", dockertest.WithMaxWait(time.Minute))

	kafkaPort, err := integration.GetFreePort()
	require.NoError(t, err)

	kafkaPortStr := strconv.Itoa(kafkaPort)

	_ = pool.RunT(t, "apache/kafka-native",
		dockertest.WithTag("latest"),
		dockertest.WithPortBindings(dockernetwork.PortMap{
			dockernetwork.MustParsePort("9092/tcp"): {{HostPort: kafkaPortStr}},
		}),
		dockertest.WithEnv([]string{
			"KAFKA_NODE_ID=0",
			"KAFKA_PROCESS_ROLES=controller,broker",
			"KAFKA_CONTROLLER_QUORUM_VOTERS=0@localhost:9093",
			"KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
			"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
			"KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,CONTROLLER://:9093",
			"KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:" + kafkaPortStr,
			"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
			"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
		}),
		dockertest.WithoutReuse(),
	)

	brokerAddress := "localhost:" + kafkaPortStr

	kgoClient, err := kgo.NewClient(
		kgo.SeedBrokers(brokerAddress),
		kgo.RequestRetries(1),
		kgo.DisableIdempotentWrite(),
	)
	require.NoError(t, err)
	t.Cleanup(kgoClient.Close)

	admin := kadm.NewClient(kgoClient)
	require.Eventually(t, func() bool {
		_, err := admin.Metadata(ctx)
		return err == nil
	}, 20*time.Second, 100*time.Millisecond)

	_, err = admin.CreateTopic(ctx, 1, 1, nil, "foo")
	require.NoError(t, err)

	r := kgoClient.ProduceSync(ctx,
		&kgo.Record{
			Value:     []byte("before_recreate_topic"),
			Timestamp: time.Now(),
			Topic:     "foo",
			Partition: 0,
		},
	)
	require.NoError(t, r.FirstErr())

	inBuilder := service.NewStreamBuilder()
	err = inBuilder.AddInputYAML(fmt.Sprintf(`
kafka_franz:
  seed_brokers: [ localhost:%v ]
  topics: [ foo ]
  consumer_group: test-group
  checkpoint_limit: 100
  reconnect_on_unknown_topic_or_partition: true
  start_from_oldest: true
  metadata_max_age: 5s
`, kafkaPortStr))
	require.NoError(t, err)

	var messageCountMut sync.Mutex
	var messageCount int
	require.NoError(t, inBuilder.AddConsumerFunc(func(ctx context.Context, m *service.Message) error {
		recordBytes, err := m.AsBytes()
		require.NoError(t, err)
		switch messageCount {
		case 0:
			require.Equal(t, "before_recreate_topic", string(recordBytes))
		case 1:
			require.Equal(t, "after_recreate_topic", string(recordBytes))
		}

		messageCountMut.Lock()
		messageCount++
		messageCountMut.Unlock()

		return nil
	}))

	inStrm, err := inBuilder.Build()
	require.NoError(t, err)
	go func() {
		if err := inStrm.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			assert.NoError(t, err)
		}
	}()

	require.Eventually(t, inStrm.IsReady, time.Second*5, time.Millisecond*500)

	// Make sure it was able to read from the old topic
	require.Eventually(t, func() bool {
		messageCountMut.Lock()
		defer messageCountMut.Unlock()
		return messageCount == 1
	}, time.Second*20, time.Millisecond*500)

	time.Sleep(3 * time.Second)
	_, err = admin.DeleteTopic(ctx, "foo")
	require.NoError(t, err)
	// Recreate topic
	_, err = admin.CreateTopic(ctx, 1, 1, nil, "foo")
	require.NoError(t, err)

	// NOTE: We cannot use the same client since topic IDs are cached by producers,
	// so we should create a new one to ensure the Create -> Delete -> Re-create flow
	// can execute against Kafka.
	producer, err := kgo.NewClient(
		kgo.SeedBrokers(brokerAddress),
		kgo.RequestRetries(1),
		kgo.DisableIdempotentWrite(),
	)
	require.NoError(t, err)
	t.Cleanup(producer.Close)

	r = producer.ProduceSync(ctx,
		&kgo.Record{
			Value:     []byte("after_recreate_topic"),
			Timestamp: time.Now(),
			Topic:     "foo",
			Partition: 0,
		},
	)
	require.NoError(t, r.FirstErr())

	require.Eventually(t, func() bool {
		messageCountMut.Lock()
		defer messageCountMut.Unlock()
		return messageCount == 2
	}, time.Second*20, time.Millisecond*500)
}

func TestRecordToMessageKafkaKeyMeta(t *testing.T) {
	conf, err := franzKafkaInputConfig().ParseYAML(`
seed_brokers: [localhost:9092]
topics: [foo]
consumer_group: bar
`, nil)
	require.NoError(t, err)

	input, err := newFranzKafkaReaderFromConfig(conf, service.MockResources())
	require.NoError(t, err)

	tests := []struct {
		name       string
		key        []byte
		wantExists bool
		wantKey    string
	}{
		{
			name:       "nil key omits metadata",
			key:        nil,
			wantExists: false,
		},
		{
			name:       "empty key sets empty metadata",
			key:        []byte{},
			wantExists: true,
			wantKey:    "",
		},
		{
			name:       "populated key sets metadata",
			key:        []byte("foobar"),
			wantExists: true,
			wantKey:    "foobar",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			msg := input.recordToMessage(&kgo.Record{Key: test.key}).msg

			key, exists := msg.MetaGet("kafka_key")
			assert.Equal(t, test.wantExists, exists)
			assert.Equal(t, test.wantKey, key)
		})
	}
}
