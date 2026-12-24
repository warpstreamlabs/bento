package iotdb

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/iotdb-client-go/v2/client"
	"github.com/ory/dockertest/v4"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
	"github.com/warpstreamlabs/bento/public/service/integration"
)

const (
	itIoTDBVersion    = "2.0.12-standalone"
	itIoTDBDatabase   = "bento_iotdb_it"
	itIoTDBUsername   = "root"
	itIoTDBPassword   = "root"
	itIoTDBTypesTable = "types_table"
)

func itIoTDBTableName(testID string) string {
	return "tbl_" + strings.ReplaceAll(testID, "-", "")
}

func itIoTDBClientConfig(address, database string) (*client.Config, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	return &client.Config{
		Host:     host,
		Port:     port,
		UserName: itIoTDBUsername,
		Password: itIoTDBPassword,
		Database: database,
		TimeZone: "UTC",
	}, nil
}

func itIoTDBOpenSession(address, database string) (client.ITableSession, error) {
	cfg, err := itIoTDBClientConfig(address, database)
	if err != nil {
		return nil, err
	}
	return client.NewTableSession(cfg, false, 10000)
}

func itIoTDBExec(address, database, statement string) error {
	session, err := itIoTDBOpenSession(address, database)
	if err != nil {
		return err
	}
	defer func() {
		_ = session.Close()
	}()
	return session.ExecuteNonQueryStatement(statement)
}

func itIoTDBReady(address string) error {
	session, err := itIoTDBOpenSession(address, "")
	if err != nil {
		return err
	}
	defer func() {
		_ = session.Close()
	}()

	timeout := int64(5000)
	result, err := session.ExecuteQueryStatement("SHOW CURRENT_TIMESTAMP", &timeout)
	if err != nil {
		return err
	}
	defer func() {
		_ = result.Close()
	}()

	_, err = result.Next()
	return err
}

func itIoTDBQueryRows(address, database, table string) (map[string]string, error) {
	session, err := itIoTDBOpenSession(address, database)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = session.Close()
	}()

	timeout := int64(5000)
	result, err := session.ExecuteQueryStatement(fmt.Sprintf(`SELECT "id", "content" FROM %q`, table), &timeout)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = result.Close()
	}()

	rows := make(map[string]string)
	for {
		ok, err := result.Next()
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		id, err := result.GetString("id")
		if err != nil {
			return nil, err
		}
		content, err := result.GetString("content")
		if err != nil {
			return nil, err
		}
		rows[id] = content
	}
	return rows, nil
}

func itIoTDBOutputFromYAML(t *testing.T, yaml string) *output {
	t.Helper()
	parsed, err := iotdbOutputConfig().ParseYAML(yaml, nil)
	require.NoError(t, err)
	out, err := newOutputFromParsed(parsed, service.MockResources(), 4)
	require.NoError(t, err)
	return out
}

func itIoTDBTypesTableSQL() string {
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %q (
		"id" STRING TAG,
		"model" STRING ATTRIBUTE,
		"b" BOOLEAN FIELD,
		"i32" INT32 FIELD,
		"i64" INT64 FIELD,
		"f32" FLOAT FIELD,
		"f64" DOUBLE FIELD,
		"s" STRING FIELD,
		"t" TEXT FIELD,
		"blob" BLOB FIELD,
		"d" DATE FIELD,
		"ts_field" TIMESTAMP FIELD
	)`, itIoTDBTypesTable)
}

func itIoTDBTypesConfig(address string) string {
	return fmt.Sprintf(`
address: %q
database: %q
username: %s
password: %s
table: %s
timestamp_field: ts
timestamp_unit: ms
columns:
  - name: id
    type: string
    category: tag
  - name: model
    type: string
    category: attribute
  - name: b
    type: boolean
    category: field
  - name: i32
    type: int32
    category: field
  - name: i64
    type: int64
    category: field
  - name: f32
    type: float
    category: field
  - name: f64
    type: double
    category: field
  - name: s
    type: string
    category: field
  - name: t
    type: text
    category: field
  - name: blob
    type: blob
    category: field
  - name: d
    type: date
    category: field
  - name: ts_field
    type: timestamp
    category: field
`, address, itIoTDBDatabase, itIoTDBUsername, itIoTDBPassword, itIoTDBTypesTable)
}

func TestIntegrationIoTDB(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	pool := dockertest.NewPoolT(t, "", dockertest.WithMaxWait(3*time.Minute))
	resource := pool.RunT(t, "apache/iotdb",
		dockertest.WithTag(itIoTDBVersion),
		dockertest.WithEnv([]string{"dn_rpc_address=0.0.0.0"}),
		dockertest.WithoutReuse(),
	)
	address := "localhost:" + resource.GetPort("6667/tcp")

	if err := pool.Retry(t.Context(), 0, func() error {
		return itIoTDBReady(address)
	}); err != nil {
		t.Fatalf("IoTDB did not become ready: %v", err)
	}
	if err := itIoTDBExec(address, "", fmt.Sprintf("CREATE DATABASE IF NOT EXISTS %q", itIoTDBDatabase)); err != nil {
		t.Fatalf("create IoTDB database: %v", err)
	}
	if err := itIoTDBExec(address, itIoTDBDatabase, itIoTDBTypesTableSQL()); err != nil {
		t.Fatalf("create IoTDB types table: %v", err)
	}

	testIoTDBTypes(t, address)

	template := `
output:
  iotdb:
    address: localhost:$PORT
    database: bento_iotdb_it
    username: root
    password: root
    table: $TABLE
    max_in_flight: $MAX_IN_FLIGHT
    columns:
      - name: id
        type: string
        category: tag
      - name: content
        type: text
        category: field
`
	queryGetFn := func(ctx context.Context, testID, messageID string) (string, []string, error) {
		rows, err := itIoTDBQueryRows(address, itIoTDBDatabase, itIoTDBTableName(testID))
		if err != nil {
			return "", nil, err
		}
		content, ok := rows[messageID]
		if !ok {
			return "", nil, fmt.Errorf("row %q not found in table %s", messageID, itIoTDBTableName(testID))
		}
		id, err := strconv.Atoi(messageID)
		if err != nil {
			return "", nil, err
		}
		payload, err := json.Marshal(map[string]any{
			"content": content,
			"id":      id,
		})
		if err != nil {
			return "", nil, err
		}
		return string(payload), nil, nil
	}

	suite := integration.StreamTests(
		integration.StreamTestOutputOnlySendSequential(10, queryGetFn),
		integration.StreamTestOutputOnlySendBatch(10, queryGetFn),
	)
	suite.Run(t, template,
		integration.StreamTestOptPort(resource.GetPort("6667/tcp")),
		integration.StreamTestOptTimeout(2*time.Minute),
		integration.StreamTestOptPreTest(func(tb testing.TB, ctx context.Context, vars *integration.StreamTestConfigVars) {
			table := itIoTDBTableName(vars.ID)
			vars.General["TABLE"] = table
			statement := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %q ("id" STRING TAG, "content" TEXT FIELD)`, table)
			if err := itIoTDBExec(address, itIoTDBDatabase, statement); err != nil {
				tb.Fatalf("create IoTDB table %s: %v", table, err)
			}
		}),
	)
}

func testIoTDBTypes(t *testing.T, address string) {
	t.Helper()

	out := itIoTDBOutputFromYAML(t, itIoTDBTypesConfig(address))
	require.NoError(t, out.Connect(t.Context()))
	defer func() {
		_ = out.Close(t.Context())
	}()

	batch := service.MessageBatch{
		service.NewMessage([]byte(`{
			"ts": 1765940645123,
			"id": "device-1",
			"model": "model-1",
			"b": true,
			"i32": 12,
			"i64": 1234567890123,
			"f32": 1.5,
			"f64": 2.5,
			"s": 42,
			"t": "text",
			"blob": "AQID",
			"d": "2026-12-17",
			"ts_field": 1765940645123
		}`)),
		service.NewMessage([]byte(`{
			"ts": 1765940645124,
			"id": "device-2"
		}`)),
	}
	require.NoError(t, out.WriteBatch(t.Context(), batch))

	session, err := itIoTDBOpenSession(address, itIoTDBDatabase)
	require.NoError(t, err)
	defer func() {
		_ = session.Close()
	}()

	timeout := int64(5000)
	result, err := session.ExecuteQueryStatement(fmt.Sprintf(`SELECT * FROM %q`, itIoTDBTypesTable), &timeout)
	require.NoError(t, err)
	defer func() {
		_ = result.Close()
	}()

	seen := 0
	for {
		ok, err := result.Next()
		require.NoError(t, err)
		if !ok {
			break
		}

		id, err := result.GetString("id")
		require.NoError(t, err)

		switch id {
		case "device-1":
			seen++

			storedAt, err := result.GetTimestamp("time")
			require.NoError(t, err)
			require.Equal(t, int64(1765940645123), storedAt.UnixMilli())

			model, err := result.GetString("model")
			require.NoError(t, err)
			require.Equal(t, "model-1", model)

			valueBool, err := result.GetBoolean("b")
			require.NoError(t, err)
			require.True(t, valueBool)

			valueInt32, err := result.GetInt("i32")
			require.NoError(t, err)
			require.Equal(t, int32(12), valueInt32)

			valueInt64, err := result.GetLong("i64")
			require.NoError(t, err)
			require.Equal(t, int64(1234567890123), valueInt64)

			valueFloat, err := result.GetFloat("f32")
			require.NoError(t, err)
			require.Equal(t, float32(1.5), valueFloat)

			valueDouble, err := result.GetDouble("f64")
			require.NoError(t, err)
			require.Equal(t, float64(2.5), valueDouble)

			valueString, err := result.GetString("s")
			require.NoError(t, err)
			require.Equal(t, "42", valueString)

			valueText, err := result.GetString("t")
			require.NoError(t, err)
			require.Equal(t, "text", valueText)

			valueBlob, err := result.GetBlob("blob")
			require.NoError(t, err)
			require.Equal(t, string([]byte{1, 2, 3}), valueBlob.GetStringValue())

			valueDate, err := result.GetDate("d")
			require.NoError(t, err)
			require.Equal(t, time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC), valueDate)

			valueTimestamp, err := result.GetTimestamp("ts_field")
			require.NoError(t, err)
			require.Equal(t, int64(1765940645123), valueTimestamp.UnixMilli())

		case "device-2":
			seen++

			for _, column := range []string{"model", "b", "i32", "i64", "f32", "f64", "s", "t", "blob", "d", "ts_field"} {
				isNull, err := result.IsNull(column)
				require.NoError(t, err)
				require.Truef(t, isNull, "column %s should be null", column)
			}

		default:
			t.Fatalf("unexpected row id %q", id)
		}
	}
	require.Equal(t, 2, seen)
}
