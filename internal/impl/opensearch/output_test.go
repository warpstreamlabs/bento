package opensearch_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/warpstreamlabs/bento/public/service"
)

func TestWriteBatchInvalidActionDoesNotLeakBulkIndexer(t *testing.T) {
	output := outputFromConf(t, `
urls: [http://localhost:9200]
index: documents
id: ${! @id }
action: ${! @action }
`)
	ctx := t.Context()
	require.NoError(t, output.Connect(ctx))

	first := service.NewMessage([]byte(`{"message":"first"}`))
	first.MetaSetMut("action", "index")
	second := service.NewMessage([]byte(`{"message":"second"}`))
	second.MetaSetMut("action", "invalid")
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	require.EqualError(t, output.WriteBatch(ctx, service.MessageBatch{first, second}),
		"opensearch action 'invalid' is not allowed")

}
