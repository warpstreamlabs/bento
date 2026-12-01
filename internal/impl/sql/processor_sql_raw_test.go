package sql

import (
	"context"
	"database/sql"
	"testing"

	"github.com/Jeffail/shutdown"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	_ "modernc.org/sqlite"

	"github.com/warpstreamlabs/bento/public/service"
)

func TestSQLRawProcessorDynamicQueryPerMessage(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })

	query, err := service.NewInterpolatedString(`SELECT '${! json("v").not_null() }' AS v, ${! json("n") } AS n`)
	require.NoError(t, err)

	proc := &sqlRawProcessor{
		db:       db,
		queryDyn: query,
		logger:   service.MockResources().Logger(),
		shutSig:  shutdown.NewSignaller(),
	}

	batches, err := proc.ProcessBatch(context.Background(), service.MessageBatch{
		service.NewMessage([]byte(`{"v":"a","n":1}`)),
		service.NewMessage([]byte(`{"n":2}`)),
		service.NewMessage([]byte(`{"v":"c","n":3}`)),
	})
	require.NoError(t, err)
	require.Len(t, batches, 1)
	require.Len(t, batches[0], 3)

	for i, exp := range []string{`[{"n":1,"v":"a"}]`, "", `[{"n":3,"v":"c"}]`} {
		msg := batches[0][i]
		if exp == "" {
			assert.Error(t, msg.GetError())
			continue
		}
		require.NoError(t, msg.GetError())
		b, err := msg.AsBytes()
		require.NoError(t, err)
		assert.JSONEq(t, exp, string(b))
	}
}
