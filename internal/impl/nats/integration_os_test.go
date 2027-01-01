package nats

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/ory/dockertest/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
	"github.com/warpstreamlabs/bento/public/service/integration"
)

func TestIntegrationNatsObjectStore(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	pool := dockertest.NewPoolT(t, "", dockertest.WithMaxWait(time.Minute))

	resource := pool.RunT(t, "nats",
		dockertest.WithTag("latest"),
		dockertest.WithCmd([]string{"--js", "--trace"}),
		dockertest.WithoutReuse(),
	)

	var natsConn *nats.Conn
	var err error
	require.NoError(t, pool.Retry(t.Context(), 0, func() error {
		natsConn, err = nats.Connect(fmt.Sprintf("tcp://localhost:%v", resource.GetPort("4222/tcp")))
		return err
	}))
	t.Cleanup(func() {
		natsConn.Close()
	})

	template := `
output:
  label: object_store_output
  nats_object_store:
    urls: 
      - tcp://localhost:$PORT 
    bucket: bucket-$ID
    object_name: ${! ksuid() }

input:
  label: object_store_input
  nats_object_store:
    urls:
      - tcp://localhost:$PORT
    bucket: bucket-$ID
`

	suite := integration.StreamTests(
		integration.StreamTestOpenClose(),
		integration.StreamTestSendBatch(10),
		integration.StreamTestStreamParallel(1000),
		integration.StreamTestStreamSequential(1000),
		integration.StreamTestStreamParallelLossy(1000),
		integration.StreamTestStreamParallelLossyThroughReconnect(1000),
	)
	suite.Run(
		t, template,
		integration.StreamTestOptPreTest(func(t testing.TB, _ context.Context, vars *integration.StreamTestConfigVars) {
			js, err := jetstream.New(natsConn)
			require.NoError(t, err)

			bucketName := "bucket-" + vars.ID

			_, err = js.CreateObjectStore(context.Background(), jetstream.ObjectStoreConfig{
				Bucket: bucketName,
			})
			require.NoError(t, err)
		}),
		integration.StreamTestOptSleepAfterInput(100*time.Millisecond),
		integration.StreamTestOptSleepAfterOutput(100*time.Millisecond),
		integration.StreamTestOptPort(resource.GetPort("4222/tcp")),
	)

	t.Run("input", func(t *testing.T) {
		url := fmt.Sprintf("tcp://localhost:%v", resource.GetPort("4222/tcp"))

		createBucket := func(t *testing.T) (jetstream.ObjectStore, string) {
			js, err := jetstream.New(natsConn)
			require.NoError(t, err)

			bucketName := "input-bucket-" + nats.NewInbox()[len(nats.InboxPrefix):]
			bucket, err := js.CreateObjectStore(t.Context(), jetstream.ObjectStoreConfig{
				Bucket: bucketName,
			})
			require.NoError(t, err)
			return bucket, bucketName
		}

		// readAll reads messages until no message arrives for a second.
		readAll := func(t *testing.T, bucketName, extraYAML string) []*service.Message {
			spec := natsOSInputConfig()
			parsed, err := spec.ParseYAML(fmt.Sprintf(`
bucket: %s
urls: [%s]
%s`, bucketName, url, extraYAML), nil)
			require.NoError(t, err)

			input, err := newOSInput(parsed, service.MockResources())
			require.NoError(t, err)
			require.NoError(t, input.Connect(t.Context()))
			t.Cleanup(func() {
				_ = input.Close(context.Background())
			})

			var msgs []*service.Message
			for {
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				msg, ackFn, err := input.Read(ctx)
				cancel()
				if errors.Is(err, context.DeadlineExceeded) {
					return msgs
				}
				require.NoError(t, err)
				require.NoError(t, ackFn(t.Context(), nil))
				msgs = append(msgs, msg)
			}
		}

		type result struct {
			name    string
			body    string
			deleted bool
		}

		summarise := func(t *testing.T, msgs []*service.Message) []result {
			var results []result
			for _, msg := range msgs {
				body, err := msg.AsBytes()
				require.NoError(t, err)
				name, _ := msg.MetaGetMut("nats_object_store_name")
				deleted, _ := msg.MetaGetMut("nats_object_store_deleted")
				results = append(results, result{
					name:    name.(string),
					body:    string(body),
					deleted: deleted.(bool),
				})
			}
			return results
		}

		putAndDelete := func(t *testing.T, bucket jetstream.ObjectStore) {
			_, err := bucket.PutString(t.Context(), "kept", "kept content")
			require.NoError(t, err)
			_, err = bucket.PutString(t.Context(), "removed", "removed content")
			require.NoError(t, err)
			require.NoError(t, bucket.Delete(t.Context(), "removed"))
		}

		t.Run("deleted objects", func(t *testing.T) {
			bucket, bucketName := createBucket(t)
			putAndDelete(t, bucket)

			assert.Equal(t, []result{
				{name: "kept", body: "kept content"},
				{name: "removed", body: "", deleted: true},
			}, summarise(t, readAll(t, bucketName, "")))
		})

		t.Run("ignore deletes", func(t *testing.T) {
			bucket, bucketName := createBucket(t)
			putAndDelete(t, bucket)

			assert.Equal(t, []result{
				{name: "kept", body: "kept content"},
			}, summarise(t, readAll(t, bucketName, "ignore_deletes: true")))
		})

		t.Run("meta only", func(t *testing.T) {
			bucket, bucketName := createBucket(t)
			putAndDelete(t, bucket)

			msgs := readAll(t, bucketName, "meta_only: true")
			assert.Equal(t, []result{
				{name: "kept", body: ""},
				{name: "removed", body: "", deleted: true},
			}, summarise(t, msgs))

			size, _ := msgs[0].MetaGetMut("nats_object_store_size")
			assert.Equal(t, uint64(len("kept content")), size)
		})
	})

	t.Run("processor", func(t *testing.T) {
		createBucket := func(t *testing.T) (jetstream.ObjectStore, string) {

			js, err := jetstream.New(natsConn)
			require.NoError(t, err)

			bucketName := "object-store-bucket"

			bucket, err := js.CreateObjectStore(context.Background(), jetstream.ObjectStoreConfig{
				Bucket: bucketName,
			})
			require.NoError(t, err)

			url := fmt.Sprintf("tcp://localhost:%v", resource.GetPort("4222/tcp"))

			return bucket, url
		}

		process := func(yaml string) (service.MessageBatch, error) {
			spec := natsOSProcessorConfig()
			parsed, err := spec.ParseYAML(yaml, nil)
			require.NoError(t, err)

			p, err := newOSProcessor(parsed, service.MockResources())
			require.NoError(t, err)

			m := service.NewMessage([]byte("hello"))
			return p.Process(context.Background(), m)
		}

		t.Run("get operation", func(t *testing.T) {
			bucket, url := createBucket(t)
			_, err := bucket.PutString(context.Background(), "blob", "lawblog")
			require.NoError(t, err)

			yaml := fmt.Sprintf(`
            bucket: object-store-bucket
            operation: get
            object_name: blob
            urls: [%s]`, url)

			result, err := process(yaml)
			require.NoError(t, err)

			m := result[0]
			bytes, err := m.AsBytes()
			require.NoError(t, err)
			assert.Equal(t, []byte("lawblog"), bytes)
		})

		t.Run("put operation", func(t *testing.T) {
			_, url := createBucket(t)

			yaml := fmt.Sprintf(`
            bucket: object-store-bucket
            operation: put
            object_name: ting
            urls: [%s]`, url)

			result, err := process(yaml)
			require.NoError(t, err)

			m := result[0]
			bytes, err := m.AsBytes()
			require.NoError(t, err)
			assert.Equal(t, []byte("hello"), bytes)

		})

	})
}
