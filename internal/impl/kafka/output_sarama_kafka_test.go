package kafka

import (
	"context"
	"testing"

	"github.com/IBM/sarama"
	"github.com/cenkalti/backoff/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
)

type recordingSyncProducer struct {
	sarama.SyncProducer
	sent [][]*sarama.ProducerMessage
}

func (p *recordingSyncProducer) SendMessages(msgs []*sarama.ProducerMessage) error {
	p.sent = append(p.sent, append([]*sarama.ProducerMessage(nil), msgs...))
	return nil
}

func TestSaramaWriteBatchInterpolatesPerMessage(t *testing.T) {
	interp := func(t *testing.T, expr string) *service.InterpolatedString {
		t.Helper()
		s, err := service.NewInterpolatedString(expr)
		require.NoError(t, err)
		return s
	}

	newWriter := func(t *testing.T, producer *recordingSyncProducer) *kafkaWriter {
		t.Helper()
		return &kafkaWriter{
			saramConf:     sarama.NewConfig(),
			key:           interp(t, `${! meta("key").not_null() }`),
			topic:         interp(t, `topic-${! meta("n") }`),
			partition:     interp(t, `${! meta("n") }`),
			staticHeaders: map[string]string{},
			mgr:           service.MockResources(),
			backoffCtor:   func() backoff.BackOff { return &backoff.StopBackOff{} },
			producer:      producer,
		}
	}

	newMsg := func(body string, n int, key any) *service.Message {
		m := service.NewMessage([]byte(body))
		m.MetaSetMut("n", n)
		if key != nil {
			m.MetaSetMut("key", key)
		}
		return m
	}

	t.Run("each message resolves its own key, topic and partition in order", func(t *testing.T) {
		producer := &recordingSyncProducer{}
		w := newWriter(t, producer)

		require.NoError(t, w.WriteBatch(context.Background(), service.MessageBatch{
			newMsg("first", 1, "k-a"),
			newMsg("second", 2, "k-b"),
			newMsg("third", 3, "k-c"),
		}))

		require.Len(t, producer.sent, 1)
		require.Len(t, producer.sent[0], 3)
		for i, exp := range []struct {
			body, key, topic string
			partition        int32
		}{
			{"first", "k-a", "topic-1", 1},
			{"second", "k-b", "topic-2", 2},
			{"third", "k-c", "topic-3", 3},
		} {
			msg := producer.sent[0][i]
			value, err := msg.Value.Encode()
			require.NoError(t, err)
			key, err := msg.Key.Encode()
			require.NoError(t, err)

			assert.Equal(t, exp.body, string(value))
			assert.Equal(t, exp.key, string(key))
			assert.Equal(t, exp.topic, msg.Topic)
			assert.Equal(t, exp.partition, msg.Partition)
		}
	})

	t.Run("a failing interpolation fails the batch before sending", func(t *testing.T) {
		producer := &recordingSyncProducer{}
		w := newWriter(t, producer)

		require.Error(t, w.WriteBatch(context.Background(), service.MessageBatch{
			newMsg("first", 1, "k-a"),
			newMsg("second", 2, nil),
			newMsg("third", 3, "k-c"),
		}))
		assert.Empty(t, producer.sent)
	})
}
