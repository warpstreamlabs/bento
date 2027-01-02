package iggy

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/Jeffail/checkpoint"
	"github.com/apache/iggy/foreign/go/client/reader"
	iggcon "github.com/apache/iggy/foreign/go/contracts"

	"github.com/warpstreamlabs/bento/public/service"
)

const (
	pollWait       = time.Second
	commitInterval = time.Second
	setupTimeout   = 30 * time.Second
	closeTimeout   = 5 * time.Second
)

func init() {
	err := service.RegisterInput("iggy", inputSpec(), func(conf *service.ParsedConfig, mgr *service.Resources) (service.Input, error) {
		in, err := newInput(conf, mgr)
		if err != nil {
			return nil, err
		}
		limit, err := conf.FieldInt("max_in_flight")
		if err != nil {
			return nil, err
		}
		return service.AutoRetryNacksToggled(conf, service.InputWithMaxInFlight(limit, in))
	})
	if err != nil {
		panic(err)
	}
}

func inputSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Categories("Services").
		Summary("Reads messages from an Apache Iggy topic as a member of a consumer group.").
		Description(`
A new consumer group starts at the first message of the topic. The position of the group moves past a message only when that message and all earlier ones in its partition were delivered, so a restart can deliver messages again but loses none.

### Metadata

This input adds the following metadata fields to each message:

` + "```text" + `
- iggy_stream
- iggy_topic
- iggy_partition
- iggy_offset
- iggy_timestamp_unix_micro
- All user headers of the message with a text key
` + "```" + `

The value of a user header that is neither text nor a boolean is encoded as base64.
`).
		Fields(connectionFields()...).
		Field(service.NewStringField("topic").
			Description("The topic to read.")).
		Field(service.NewStringField("consumer_group").
			Description("The consumer group to join. It is created when it is missing. Inputs of the same group share the partitions of the topic.")).
		Field(service.NewInputMaxInFlightField()).
		Field(service.NewAutoRetryNacksToggleField())
}

type input struct {
	conn         *connection
	topic, group string
	log          *service.Logger

	mu      sync.RWMutex
	session *session
}

func newInput(conf *service.ParsedConfig, mgr *service.Resources) (*input, error) {
	conn, err := parseConnection(conf)
	if err != nil {
		return nil, err
	}
	i := &input{conn: conn, log: mgr.Logger()}
	if i.topic, err = conf.FieldString("topic"); err != nil {
		return nil, err
	}
	if i.group, err = conf.FieldString("consumer_group"); err != nil {
		return nil, err
	}
	if i.topic == "" || i.group == "" {
		return nil, errors.New("topic and consumer_group must not be empty")
	}
	return i, nil
}

// session is one membership of the consumer group. An acknowledgement belongs to
// the session that read its message.
type session struct {
	client   iggcon.Client
	consumer *reader.IggyConsumer

	mu         sync.Mutex
	partitions map[uint32]*checkpoint.Uncapped[iggcon.Checkpoint]
}

func (i *input) Connect(ctx context.Context) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.session != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	cli, err := connect(ctx, i.conn)
	if err != nil {
		return err
	}
	consumer, err := i.join(ctx, cli)
	if err != nil {
		_ = cli.Close()
		return err
	}
	i.session = &session{client: cli, consumer: consumer, partitions: map[uint32]*checkpoint.Uncapped[iggcon.Checkpoint]{}}
	return nil
}

func (i *input) join(ctx context.Context, cli iggcon.Client) (*reader.IggyConsumer, error) {
	ids, err := ensureTopic(ctx, cli, i.conn, i.topic)
	if err != nil {
		return nil, err
	}
	group, err := ensureGroup(ctx, cli, ids, i.group)
	if err != nil {
		return nil, err
	}
	options := iggcon.WaitPollOptions(pollWait)
	options.Commit = iggcon.AutoCommitPolicy(iggcon.AutoCommit{Interval: commitInterval, After: iggcon.CommitAfterMarked})
	consumer, err := reader.NewIggyConsumer(ctx, cli, ids.stream, ids.topic, iggcon.NewGroupConsumer(group), reader.WithPollOptions(options))
	if err != nil {
		return nil, fmt.Errorf("cannot join the consumer group %q: %w", i.group, err)
	}
	return consumer, nil
}

func (i *input) Read(ctx context.Context) (*service.Message, service.AckFunc, error) {
	i.mu.RLock()
	s := i.session
	i.mu.RUnlock()
	if s == nil {
		return nil, nil, service.ErrNotConnected
	}
	for {
		received, err := s.consumer.Next(ctx)
		if err == nil {
			release := s.track(received)
			// auto_replay_nacks repeats a rejected message, and without it Bento
			// drops the message, so either way it is done here.
			return i.message(received), func(context.Context, error) error {
				release()
				return nil
			}, nil
		}
		if ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		if readError, ok := errors.AsType[*reader.ReadError](err); ok {
			if readError.PartitionID == nil {
				i.log.Warnf("Read from topic %s failed, the client tries again: %v", i.topic, err)
				continue
			}
			if readError.Skip != nil {
				i.log.Errorf("A message of topic %s does not decode, dropping it: %v", i.topic, err)
				if err = s.skip(ctx, *readError.PartitionID, *readError.Skip); err == nil {
					continue
				}
			}
		}
		i.log.Errorf("Lost the subscription to topic %s: %v", i.topic, err)
		i.disconnect(s)
		return nil, nil, service.ErrNotConnected
	}
}

// track returns the function that releases a message. The position moves to the
// last message before the first one that is still in flight.
func (s *session) track(received reader.ReceivedMessage) func() {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.partitions[received.PartitionID]
	if p == nil {
		p = checkpoint.NewUncapped[iggcon.Checkpoint]()
		s.partitions[received.PartitionID] = p
	}
	release := p.Track(received.Checkpoint, 1)
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if done := release(); done != nil {
			// Mark fails when the partition moved to another member, which then
			// reads the message again.
			_ = s.consumer.Mark(*done)
		}
	}
}

// skip moves past a message that does not decode. Seek stores the new position,
// so the earlier messages of the partition must be done first.
func (s *session) skip(ctx context.Context, partition uint32, to iggcon.PollingStrategy) error {
	for {
		s.mu.Lock()
		p := s.partitions[partition]
		busy := p != nil && p.Pending() > 0
		s.mu.Unlock()
		if !busy {
			return s.consumer.Seek(ctx, partition, to)
		}
		select {
		case <-time.After(50 * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (i *input) message(received reader.ReceivedMessage) *service.Message {
	m := service.NewMessage(received.Message.Payload)
	if len(received.Message.UserHeaders) > 0 {
		headers, err := iggcon.DeserializeHeaders(received.Message.UserHeaders)
		if err != nil {
			i.log.Warnf("Cannot read the user headers of message %d in partition %d: %v", received.Message.Header.Offset, received.PartitionID, err)
		}
		for _, h := range headers {
			if h.Key.Kind == iggcon.String {
				m.MetaSetMut(string(h.Key.Value), headerValue(h.Value))
			}
		}
	}
	m.MetaSetMut("iggy_stream", i.conn.stream)
	m.MetaSetMut("iggy_topic", i.topic)
	m.MetaSetMut("iggy_partition", strconv.FormatUint(uint64(received.PartitionID), 10))
	m.MetaSetMut("iggy_offset", strconv.FormatUint(received.Message.Header.Offset, 10))
	m.MetaSetMut("iggy_timestamp_unix_micro", strconv.FormatUint(received.Message.Header.Timestamp, 10))
	return m
}

func headerValue(v iggcon.HeaderValue) any {
	switch {
	case v.Kind == iggcon.String:
		return string(v.Value)
	case v.Kind == iggcon.Bool && len(v.Value) == 1:
		return v.Value[0] != 0
	}
	return base64.StdEncoding.EncodeToString(v.Value)
}

func (i *input) disconnect(s *session) {
	i.mu.Lock()
	if i.session == s {
		i.session = nil
	}
	i.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
	defer cancel()
	if err := s.consumer.Shutdown(ctx); err != nil {
		i.log.Warnf("Cannot store the last position in topic %s, some messages may come again: %v", i.topic, err)
	}
	_ = s.client.Close()
}

func (i *input) Close(context.Context) error {
	i.mu.RLock()
	s := i.session
	i.mu.RUnlock()
	if s != nil {
		i.disconnect(s)
	}
	return nil
}
