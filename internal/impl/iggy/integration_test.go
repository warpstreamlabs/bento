package iggy

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	dockercontainer "github.com/moby/moby/api/types/container"
	dockernetwork "github.com/moby/moby/api/types/network"
	"github.com/ory/dockertest/v4"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
	"github.com/warpstreamlabs/bento/public/service/integration"

	_ "github.com/warpstreamlabs/bento/internal/impl/pure"
)

const (
	login = "username: iggy\npassword: iggy\n"
	soon  = 30 * time.Second
)

// startIggy returns the port and the container ID of a new server. Iggy tells
// clients its own port, so that must be the same inside and outside the container.
func startIggy(t *testing.T, env ...string) (port, id string) {
	t.Helper()
	free, err := integration.GetFreePort()
	require.NoError(t, err)
	port = strconv.Itoa(free)
	inside := dockernetwork.MustParsePort(port + "/tcp")

	pool := dockertest.NewPoolT(t, "", dockertest.WithMaxWait(time.Minute))
	resource := pool.RunT(t, "apache/iggy",
		dockertest.WithTag("0.10.0"),
		dockertest.WithEnv(append([]string{
			"IGGY_ROOT_USERNAME=iggy",
			"IGGY_ROOT_PASSWORD=iggy",
			"IGGY_TCP_ADDRESS=0.0.0.0:" + port,
			"IGGY_NODE_ADVERTISED_ADDRESS=localhost",
			"IGGY_SHARDING_CPU_ALLOCATION=2",
		}, env...)),
		dockertest.WithContainerConfig(func(c *dockercontainer.Config) {
			c.ExposedPorts = dockernetwork.PortSet{inside: {}}
		}),
		dockertest.WithHostConfig(func(hc *dockercontainer.HostConfig) {
			// Iggy uses io_uring, which Docker's default seccomp profile blocks.
			hc.SecurityOpt = []string{"seccomp=unconfined"}
			hc.CapAdd = []string{"SYS_NICE"}
			hc.Ulimits = []*dockercontainer.Ulimit{{Name: "memlock", Soft: -1, Hard: -1}}
		}),
		dockertest.WithPortBindings(dockernetwork.PortMap{inside: {{HostPort: port}}}),
		dockertest.WithoutReuse(),
	)
	yaml := "address: localhost:" + port + "\nstream: ready\n" + login
	if len(env) > 0 {
		yaml += "tls: {enabled: true, skip_cert_verify: true}\n"
	}
	conf, err := service.NewConfigSpec().Fields(connectionFields()...).ParseYAML(yaml, nil)
	require.NoError(t, err)
	conn, err := parseConnection(conf)
	require.NoError(t, err)
	require.NoError(t, pool.Retry(t.Context(), 0, func() error {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		cli, err := connect(ctx, conn)
		if err != nil {
			return err
		}
		return cli.Close()
	}))
	return port, resource.ID()
}

func TestIntegrationIggy(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()
	port, _ := startIggy(t)
	address := "localhost:" + port

	t.Run("streams", func(t *testing.T) { testStreams(t, port) })
	t.Run("the position waits for the first message in flight", func(t *testing.T) { testPosition(t, address) })
	t.Run("bad messages fail alone", func(t *testing.T) { testBadMessages(t, address) })
	t.Run("partition key and group", func(t *testing.T) { testPartitionKeyAndGroup(t, address) })
	t.Run("a deleted topic is made again", func(t *testing.T) { testDeletedTopic(t, address) })
}

func testStreams(t *testing.T, port string) {
	t.Parallel()
	template := `
output:
  iggy:
    address: localhost:$PORT
    username: iggy
    password: iggy
    stream: bento-$ID
    topic: topic
    max_in_flight: $MAX_IN_FLIGHT
    metadata:
      include_patterns: [ .* ]
    batching:
      count: $OUTPUT_BATCH_COUNT

input:
  iggy:
    address: localhost:$PORT
    username: iggy
    password: iggy
    stream: bento-$ID
    topic: topic
    consumer_group: group
`
	suite := integration.StreamTests(
		integration.StreamTestOpenClose(),
		integration.StreamTestMetadata(),
		integration.StreamTestSendBatch(10),
		integration.StreamTestSendBatchCount(10),
		integration.StreamTestStreamSequential(1000),
		integration.StreamTestStreamParallel(1000),
		integration.StreamTestStreamParallelLossy(1000),
		integration.StreamTestStreamParallelLossyThroughReconnect(1000),
		integration.StreamTestStreamSaturatedUnacked(200),
		integration.StreamTestCheckpointCapture(),
	)
	suite.Run(t, template, integration.StreamTestOptPort(port))
	t.Run("with max in flight", func(t *testing.T) {
		t.Parallel()
		suite.Run(t, template, integration.StreamTestOptPort(port), integration.StreamTestOptMaxInFlight(10))
	})
}

func uniqueStream() string { return fmt.Sprintf("it-%d", time.Now().UnixNano()) }

func openOutput(t *testing.T, yaml string) *output {
	t.Helper()
	conf, err := outputSpec().ParseYAML(yaml, nil)
	require.NoError(t, err)
	o, err := newOutput(conf)
	require.NoError(t, err)
	require.NoError(t, o.Connect(t.Context()))
	t.Cleanup(func() { _ = o.Close(context.Background()) })
	return o
}

func openInput(t *testing.T, yaml string) *input {
	t.Helper()
	conf, err := inputSpec().ParseYAML(yaml, nil)
	require.NoError(t, err)
	i, err := newInput(conf, service.MockResources())
	require.NoError(t, err)
	require.NoError(t, i.Connect(t.Context()))
	t.Cleanup(func() { _ = i.Close(context.Background()) })
	return i
}

func settings(address, stream, auth, extra string) string {
	return fmt.Sprintf("address: %s\nstream: %s\ntopic: orders\n%s%s", address, stream, auth, extra)
}

func numbers(from, to int) (batch service.MessageBatch) {
	for n := from; n < to; n++ {
		batch = append(batch, service.NewMessage([]byte(strconv.Itoa(n))))
	}
	return batch
}

func read(t *testing.T, i *input) (*service.Message, service.AckFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), soon)
	defer cancel()
	m, ack, err := i.Read(ctx)
	require.NoError(t, err)
	return m, ack
}

func text(t *testing.T, m *service.Message) string {
	t.Helper()
	b, err := m.AsBytes()
	require.NoError(t, err)
	return string(b)
}

func TestIntegrationIggyTLSAndToken(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()
	port, _ := startIggy(t, "IGGY_TCP_TLS_ENABLED=true", "IGGY_TCP_TLS_SELF_SIGNED=true")
	address := "localhost:" + port
	stream, tls := uniqueStream(), "tls: {enabled: true, skip_cert_verify: true}\n"
	admin := openOutput(t, settings(address, stream, login, tls))
	token, err := admin.client.CreatePersonalAccessToken(t.Context(), fmt.Sprintf("t%d", time.Now().UnixNano()), 0)
	require.NoError(t, err)
	auth := "token: " + token.Token + "\n"
	o := openOutput(t, settings(address, stream, auth, tls))
	i := openInput(t, settings(address, stream, auth, tls+"consumer_group: g"))
	require.NoError(t, o.WriteBatch(t.Context(), numbers(0, 1)))
	m, _ := read(t, i)
	require.Equal(t, "0", text(t, m))

	conf, err := outputSpec().ParseYAML(settings(address, stream, login, "tls: {enabled: true}"), nil)
	require.NoError(t, err)
	refused, err := newOutput(conf)
	require.NoError(t, err)
	require.ErrorContains(t, refused.Connect(t.Context()), "certificate")
}

// A message in flight holds the position, so the next input reads it and
// everything after it again.
func testPosition(t *testing.T, address string) {
	t.Parallel()
	stream := uniqueStream()
	o := openOutput(t, settings(address, stream, login, ""))
	require.NoError(t, o.WriteBatch(t.Context(), numbers(0, 5)))
	in := settings(address, stream, login, "consumer_group: g")
	first := openInput(t, in)
	for n := range 5 {
		m, ack := read(t, first)
		require.Equal(t, strconv.Itoa(n), text(t, m))
		if n != 2 {
			require.NoError(t, ack(t.Context(), nil))
		}
	}
	require.NoError(t, first.Close(t.Context()))
	second := openInput(t, in)
	for n := 2; n < 5; n++ {
		m, _ := read(t, second)
		require.Equal(t, strconv.Itoa(n), text(t, m))
	}
}

func testBadMessages(t *testing.T, address string) {
	t.Parallel()
	stream := uniqueStream()
	o := openOutput(t, settings(address, stream, login, "metadata: {include_patterns: [.*]}\n"))
	batch := service.MessageBatch{service.NewMessage([]byte("good")), service.NewMessage(nil), service.NewMessage([]byte("long")), service.NewMessage([]byte("empty"))}
	batch[2].MetaSetMut("a", strings.Repeat("x", 256))
	batch[3].MetaSetMut("a", "")
	var failed *service.BatchError
	require.ErrorAs(t, o.WriteBatch(t.Context(), batch), &failed)
	require.Equal(t, 2, failed.IndexedErrors())
	i := openInput(t, settings(address, stream, login, "consumer_group: g"))
	for _, want := range []string{"good", "empty"} {
		m, _ := read(t, i)
		require.Equal(t, want, text(t, m))
		topic, _ := m.MetaGet("iggy_topic")
		require.Equal(t, "orders", topic)
	}
}

func testPartitionKeyAndGroup(t *testing.T, address string) {
	t.Parallel()
	stream := uniqueStream()
	o := openOutput(t, settings(address, stream, login, "partitions: 4\npartition_key: ${! content().number() % 8 }\n"))
	in := settings(address, stream, login, "partitions: 4\nconsumer_group: g")
	inputs := []*input{openInput(t, in), openInput(t, in)}
	require.NoError(t, o.WriteBatch(t.Context(), numbers(0, 400)))

	type got struct {
		number    int
		partition string
		input     int
	}
	messages := make(chan got)
	ctx, cancel := context.WithTimeout(t.Context(), soon)
	defer cancel()
	for n, i := range inputs {
		go func() {
			for {
				m, ack, err := i.Read(ctx)
				if err != nil {
					return
				}
				b, _ := m.AsBytes()
				number, _ := strconv.Atoi(string(b))
				partition, _ := m.MetaGet("iggy_partition")
				_ = ack(ctx, nil)
				select {
				case messages <- got{number, partition, n}:
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	last, partition, seen := map[int]int{}, map[int]string{}, map[int]bool{}
	for len(seen) < 400 {
		select {
		case m := <-messages:
			if seen[m.number] {
				continue
			}
			seen[m.number] = true
			key := m.number % 8
			if p, known := partition[key]; known {
				require.Equal(t, p, m.partition, "key %d", key)
				require.Greater(t, m.number, last[key])
			}
			partition[key], last[key] = m.partition, m.number
		case <-ctx.Done():
			t.Fatalf("got %d of 400 messages", len(seen))
		}
	}
}

func testDeletedTopic(t *testing.T, address string) {
	t.Parallel()
	o := openOutput(t, settings(address, uniqueStream(), login, ""))
	require.NoError(t, o.WriteBatch(t.Context(), numbers(0, 1)))
	ids := o.topics["orders"]
	require.NoError(t, o.client.DeleteTopic(t.Context(), ids.stream, ids.topic))
	require.Error(t, o.WriteBatch(t.Context(), numbers(1, 2)))
	require.NoError(t, o.WriteBatch(t.Context(), numbers(1, 2)))
}

func TestIntegrationIggyServerRestart(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()
	port, id := startIggy(t)
	address := "localhost:" + port
	docker := func(args ...string) {
		out, err := exec.Command("docker", args...).CombinedOutput() //nolint:gosec // The arguments come from this test.
		require.NoError(t, err, string(out))
	}
	stream := uniqueStream()
	const total = 300
	builder := service.NewStreamBuilder()
	require.NoError(t, builder.SetLoggerYAML("level: none"))
	send, err := builder.AddProducerFunc()
	require.NoError(t, err)
	require.NoError(t, builder.AddOutputYAML("iggy:\n  timeout: 2s\n  "+strings.ReplaceAll(strings.TrimSpace(settings(address, stream, login, "")), "\n", "\n  ")))
	received := make(chan string, 10*total)
	reading := service.NewStreamBuilder()
	require.NoError(t, reading.SetLoggerYAML("level: none"))
	require.NoError(t, reading.AddInputYAML("iggy:\n  "+strings.ReplaceAll(settings(address, stream, login, "consumer_group: g"), "\n", "\n  ")))
	require.NoError(t, reading.AddConsumerFunc(func(_ context.Context, m *service.Message) error {
		b, err := m.AsBytes()
		received <- string(b)
		return err
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	for _, b := range []*service.StreamBuilder{builder, reading} {
		s, err := b.Build()
		require.NoError(t, err)
		go func() { _ = s.Run(ctx) }()
	}
	deliver := func(from, to int) {
		for n := from; n < to; n++ {
			for send(ctx, service.NewMessage([]byte(strconv.Itoa(n)))) != nil {
				require.NoError(t, ctx.Err())
				time.Sleep(50 * time.Millisecond)
			}
		}
	}
	deliver(0, 200)
	docker("stop", id)
	done := make(chan struct{})
	go func() { defer close(done); deliver(200, total) }()
	select {
	case <-done:
		t.Fatal("messages were accepted while the server was down")
	case <-time.After(4 * time.Second):
	}
	docker("start", id)
	seen, deliveries := map[string]bool{}, 0
	for len(seen) < total {
		select {
		case m := <-received:
			seen[m] = true
			deliveries++
		case <-ctx.Done():
			t.Fatal(errors.Join(ctx.Err(), fmt.Errorf("got %d of %d messages", len(seen), total)))
		}
	}
	<-done
	t.Logf("%d messages sent, %d deliveries", total, deliveries)
}
