package iggy

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"

	"github.com/warpstreamlabs/bento/public/service"
)

func init() {
	err := service.RegisterBatchOutput("iggy", outputSpec(), func(conf *service.ParsedConfig, _ *service.Resources) (out service.BatchOutput, policy service.BatchPolicy, inFlight int, err error) {
		if inFlight, err = conf.FieldMaxInFlight(); err != nil {
			return
		}
		if policy, err = conf.FieldBatchPolicy("batching"); err != nil {
			return
		}
		out, err = newOutput(conf)
		return
	})
	if err != nil {
		panic(err)
	}
}

func outputSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Categories("Services").
		Summary("Sends messages to an Apache Iggy topic.").
		Description(`
The messages of a batch that have the same topic and partition key are sent together. When a reply from the server is lost, the retry can write the same messages twice.

Iggy does not accept an empty message, so sending one fails.
`).
		Fields(connectionFields()...).
		Field(service.NewInterpolatedStringField("topic").
			Description("The topic to send to.")).
		Field(service.NewInterpolatedStringField("partition_key").
			Description("Messages with the same key go to the same partition. The server chooses the partition when the key is empty. Set `max_in_flight` to 1 to keep the order of the messages across batches.").
			Example(`${! json("customer_id") }`).
			Default("")).
		Field(service.NewMetadataFilterField("metadata").
			Description("Which metadata to send as user headers. Iggy limits a value to 255 bytes, and a longer one fails the message. Empty values are left out.").
			Optional()).
		Field(service.NewDurationField("timeout").
			Description("How long to wait for the server before a send fails and is retried.").
			Default("10s").Advanced()).
		Field(service.NewOutputMaxInFlightField()).
		Field(service.NewBatchPolicyField("batching"))
}

type output struct {
	conn       *connection
	topic, key *service.InterpolatedString
	metadata   *service.MetadataFilter
	timeout    time.Duration

	mu     sync.RWMutex
	client iggcon.Client
	topics map[string]topicIDs
}

func newOutput(conf *service.ParsedConfig) (*output, error) {
	conn, err := parseConnection(conf)
	if err != nil {
		return nil, err
	}
	o := &output{conn: conn, topics: map[string]topicIDs{}}
	if o.topic, err = conf.FieldInterpolatedString("topic"); err != nil {
		return nil, err
	}
	if o.key, err = conf.FieldInterpolatedString("partition_key"); err != nil {
		return nil, err
	}
	if conf.Contains("metadata") {
		if o.metadata, err = conf.FieldMetadataFilter("metadata"); err != nil {
			return nil, err
		}
	}
	if o.timeout, err = conf.FieldDuration("timeout"); err != nil {
		return nil, err
	}
	if o.timeout <= 0 {
		return nil, errors.New("timeout must be positive")
	}
	return o, nil
}

func (o *output) Connect(ctx context.Context) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.client != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	cli, err := connect(ctx, o.conn)
	if err != nil {
		return err
	}
	o.client = cli
	return nil
}

type target struct{ topic, key string }

type group struct {
	indexes  []int
	messages []iggcon.IggyMessage
}

func (o *output) WriteBatch(ctx context.Context, batch service.MessageBatch) error {
	o.mu.RLock()
	cli := o.client
	o.mu.RUnlock()
	if cli == nil {
		return service.ErrNotConnected
	}
	var (
		order  []target
		groups = map[target]*group{}
		failed *service.BatchError
	)
	fail := func(err error, indexes ...int) {
		if failed == nil {
			failed = service.NewBatchError(batch, err)
		}
		for _, n := range indexes {
			failed = failed.Failed(n, err)
		}
	}
	topics, keys := batch.InterpolationExecutor(o.topic), batch.InterpolationExecutor(o.key)
	for n, m := range batch {
		var to target
		var err error
		if to.topic, err = topics.TryString(n); err != nil {
			fail(fmt.Errorf("cannot make the topic: %w", err), n)
			continue
		}
		if to.key, err = keys.TryString(n); err != nil {
			fail(fmt.Errorf("cannot make the partition key: %w", err), n)
			continue
		}
		message, err := o.message(m)
		if err != nil {
			fail(err, n)
			continue
		}
		g := groups[to]
		if g == nil {
			g = &group{}
			groups[to] = g
			order = append(order, to)
		}
		g.indexes = append(g.indexes, n)
		g.messages = append(g.messages, message)
	}
	for _, to := range order {
		g := groups[to]
		if err := o.send(ctx, cli, to, g.messages); err != nil {
			fail(err, g.indexes...)
		}
	}
	if failed != nil {
		return failed
	}
	return nil
}

func (o *output) message(m *service.Message) (iggcon.IggyMessage, error) {
	payload, err := m.AsBytes()
	if err != nil {
		return iggcon.IggyMessage{}, err
	}
	var headers []iggcon.HeaderEntry
	err = o.metadata.Walk(m, func(name, value string) error {
		if value == "" {
			return nil
		}
		key, err := iggcon.NewHeaderKeyString(name)
		if err != nil {
			return fmt.Errorf("cannot send the metadata %q: %w", name, err)
		}
		if len(value) > 255 {
			return fmt.Errorf("cannot send the metadata %q: its value has %d bytes and Iggy allows 255", name, len(value))
		}
		headers = append(headers, iggcon.HeaderEntry{Key: key, Value: iggcon.HeaderValue{Kind: iggcon.String, Value: []byte(value)}})
		return nil
	})
	if err != nil {
		return iggcon.IggyMessage{}, err
	}
	message, err := iggcon.NewIggyMessage(payload, iggcon.WithUserHeaders(headers))
	if err != nil {
		return iggcon.IggyMessage{}, fmt.Errorf("cannot make an Iggy message of %d bytes: %w", len(payload), err)
	}
	return message, nil
}

func (o *output) send(ctx context.Context, cli iggcon.Client, to target, messages []iggcon.IggyMessage) error {
	ctx, cancel := context.WithTimeout(ctx, o.timeout)
	defer cancel()
	partitioning := iggcon.None()
	if to.key != "" {
		var err error
		if partitioning, err = iggcon.EntityIdString(to.key); err != nil {
			return fmt.Errorf("invalid partition key: %w", err)
		}
	}
	o.mu.RLock()
	ids, known := o.topics[to.topic]
	o.mu.RUnlock()
	if !known {
		var err error
		if ids, err = ensureTopic(ctx, cli, o.conn, to.topic); err != nil {
			return err
		}
		o.mu.Lock()
		o.topics[to.topic] = ids
		o.mu.Unlock()
	}
	_, err := cli.SendMessages(ctx, ids.stream, ids.topic, partitioning, messages)
	if err = settle(cli, err); err != nil {
		if isNotFound(err) {
			// The topic was deleted. The retry makes it again.
			o.mu.Lock()
			delete(o.topics, to.topic)
			o.mu.Unlock()
		}
		return fmt.Errorf("cannot send to topic %q: %w", to.topic, err)
	}
	return nil
}

func (o *output) Close(context.Context) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.client == nil {
		return nil
	}
	cli := o.client
	o.client = nil
	return cli.Close()
}
