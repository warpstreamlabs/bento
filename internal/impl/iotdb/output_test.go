package iotdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/apache/iotdb-client-go/v2/client"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
)

const validTestConfigYAML = `
address: localhost:6667
database: iotdb
username: root
password: root
table: sensor_data
timestamp_field: ts
timestamp_unit: ms
connect_timeout: 5s
request_timeout: 7s
columns:
  - name: device_id
    type: string
    category: tag
  - name: temperature
    type: double
    category: field
`

func testColumnsYAML(columns string) string {
	return fmt.Sprintf(`
address: localhost:6667
database: iotdb
username: root
table: sensor_data
timestamp_field: ts
timestamp_unit: ms
connect_timeout: 5s
columns:
%s
`, columns)
}

func parseOutputConfigFromYAML(yaml string) (*outputConfig, error) {
	parsed, err := iotdbOutputConfig().ParseYAML(yaml, nil)
	if err != nil {
		return nil, err
	}
	out, err := newOutputFromParsed(parsed, service.MockResources(), 1)
	if err != nil {
		return nil, err
	}
	return out.cfg, nil
}

func TestParseOutputConfig(t *testing.T) {
	t.Parallel()

	cfg, err := parseOutputConfigFromYAML(validTestConfigYAML)
	require.NoError(t, err)

	require.Equal(t, "localhost", cfg.host)
	require.Equal(t, "6667", cfg.port)
	require.Equal(t, "iotdb", cfg.database)
	require.Equal(t, "root", cfg.username)
	require.Equal(t, "root", cfg.password)
	require.Equal(t, "sensor_data", cfg.table)
	require.Equal(t, "ts", cfg.timestampField)
	require.Equal(t, timestampUnitMilliseconds, cfg.timestampUnit)
	require.Equal(t, 5*time.Second, cfg.connectTimeout)
	require.Equal(t, 7*time.Second, cfg.requestTimeout)
	require.False(t, cfg.tlsEnabled)
	require.Len(t, cfg.columns, 2)
	require.Equal(t, "device_id", cfg.columns[0].name)
	require.Equal(t, client.STRING, cfg.columns[0].dataType)
	require.Equal(t, client.ColumnCategory(client.TAG), cfg.columns[0].category)
	require.Equal(t, "temperature", cfg.columns[1].name)
	require.Equal(t, client.DOUBLE, cfg.columns[1].dataType)
	require.Equal(t, client.ColumnCategory(client.FIELD), cfg.columns[1].category)
}

func TestParseOutputConfigTLS(t *testing.T) {
	t.Parallel()

	cfg, err := parseOutputConfigFromYAML(validTestConfigYAML + `
tls:
  enabled: true
`)
	require.NoError(t, err)
	require.True(t, cfg.tlsEnabled)
	require.NotNil(t, cfg.tlsConfig)
}

func TestParseOutputConfigDefaults(t *testing.T) {
	t.Parallel()

	cfg, err := parseOutputConfigFromYAML(`
address: localhost:6667
database: iotdb
username: root
table: sensor_data
columns:
  - name: value
    type: double
    category: field
`)
	require.NoError(t, err)
	require.Empty(t, cfg.password)
	require.Empty(t, cfg.timestampField)
	require.Equal(t, timestampUnitMilliseconds, cfg.timestampUnit)
	require.Equal(t, 10*time.Second, cfg.connectTimeout)
	require.Equal(t, 30*time.Second, cfg.requestTimeout)
	require.False(t, cfg.tlsEnabled)
	require.Nil(t, cfg.tlsConfig)
}

func TestParseOutputConfigErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		yaml string
	}{
		{
			name: "duplicate column names after case folding",
			yaml: testColumnsYAML(`
  - name: Device
    type: string
    category: tag
  - name: device
    type: double
    category: field
`),
		},
		{
			name: "tag must be a string",
			yaml: testColumnsYAML(`
  - name: id
    type: int64
    category: tag
  - name: value
    type: double
    category: field
`),
		},
		{
			name: "attribute must be a string",
			yaml: testColumnsYAML(`
  - name: id
    type: int64
    category: attribute
  - name: value
    type: double
    category: field
`),
		},
		{
			name: "at least one field column",
			yaml: testColumnsYAML(`
  - name: id
    type: string
    category: tag
`),
		},
		{
			name: "at least one column",
			yaml: `
address: localhost:6667
database: iotdb
username: root
table: sensor_data
columns: []
`,
		},
		{
			name: "column name cannot be empty",
			yaml: testColumnsYAML(`
  - name: ""
    type: string
    category: field
`),
		},
		{
			name: "address requires a port",
			yaml: `
address: localhost
database: iotdb
username: root
table: sensor_data
columns:
  - name: value
    type: double
    category: field
`,
		},
		{
			name: "port must be in range",
			yaml: `
address: localhost:70000
database: iotdb
username: root
table: sensor_data
columns:
  - name: value
    type: double
    category: field
`,
		},
		{
			name: "table cannot be empty",
			yaml: `
address: localhost:6667
database: iotdb
username: root
table: ""
columns:
  - name: value
    type: double
    category: field
`,
		},
		{
			name: "database cannot be empty",
			yaml: `
address: localhost:6667
database: ""
username: root
table: sensor_data
columns:
  - name: value
    type: double
    category: field
`,
		},
		{
			name: "connect timeout must be positive",
			yaml: `
address: localhost:6667
database: iotdb
username: root
table: sensor_data
connect_timeout: 0s
columns:
  - name: value
    type: double
    category: field
`,
		},
		{
			name: "request timeout must be positive",
			yaml: `
address: localhost:6667
database: iotdb
username: root
table: sensor_data
request_timeout: 0s
columns:
  - name: value
    type: double
    category: field
`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			_, err := parseOutputConfigFromYAML(test.yaml)
			require.Error(t, err)
		})
	}
}

func TestCloseTimeout(t *testing.T) {
	t.Parallel()

	require.Equal(t, 5*time.Second, (&outputConfig{requestTimeout: 30 * time.Second}).closeTimeout())
	require.Equal(t, 2*time.Second, (&outputConfig{requestTimeout: 2 * time.Second}).closeTimeout())
	require.Equal(t, 5*time.Second, (&outputConfig{}).closeTimeout())
}

func TestParseAddress(t *testing.T) {
	t.Parallel()

	tests := []struct {
		address string
		host    string
		port    string
		err     bool
	}{
		{address: "localhost:6667", host: "localhost", port: "6667"},
		{address: "[::1]:6667", host: "::1", port: "6667"},
		{address: "localhost", err: true},
		{address: "localhost:0", err: true},
		{address: "localhost:70000", err: true},
	}

	for _, test := range tests {
		t.Run(test.address, func(t *testing.T) {
			t.Parallel()
			host, port, err := parseAddress(test.address)
			if test.err {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.host, host)
			require.Equal(t, test.port, port)
		})
	}
}

func TestTimestampPrecisionFromConfiguration(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		config   map[string]string
		expected int
		err      bool
	}{
		{name: "milliseconds", config: map[string]string{"timestamp_precision": "ms"}, expected: 3},
		{name: "microseconds", config: map[string]string{"timestamp_precision": "us"}, expected: 6},
		{name: "nanoseconds", config: map[string]string{"timestamp_precision": "ns"}, expected: 9},
		{name: "missing", config: map[string]string{}, expected: 3},
		{name: "unsupported", config: map[string]string{"timestamp_precision": "s"}, err: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			precision, err := timestampPrecisionFromConfiguration(test.config)
			if test.err {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.expected, precision)
		})
	}
}

func TestTimestampAtPrecision(t *testing.T) {
	t.Parallel()

	ts := time.Date(2026, 12, 17, 3, 4, 5, 123456789, time.UTC)

	tests := []struct {
		name      string
		precision int
		expected  int64
		err       bool
	}{
		{name: "milliseconds", precision: 3, expected: ts.UnixMilli()},
		{name: "microseconds", precision: 6, expected: ts.UnixMicro()},
		{name: "nanoseconds", precision: 9, expected: ts.UnixNano()},
		{name: "unsupported", precision: 4, err: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got, err := timestampAtPrecision(ts, test.precision)
			if test.err {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.expected, got)
		})
	}
}

func TestParseTimestampValue(t *testing.T) {
	t.Parallel()

	ts := time.Date(2026, 12, 17, 3, 4, 5, 123456789, time.UTC)

	tests := []struct {
		name      string
		value     any
		unit      timestampUnit
		precision int
		expected  int64
		err       bool
	}{
		{
			name:      "RFC 3339 at millisecond precision",
			value:     ts.Format(time.RFC3339Nano),
			unit:      timestampUnitMilliseconds,
			precision: 3,
			expected:  ts.UnixMilli(),
		},
		{
			name:      "RFC 3339 at nanosecond precision",
			value:     ts.Format(time.RFC3339Nano),
			unit:      timestampUnitMilliseconds,
			precision: 9,
			expected:  ts.UnixNano(),
		},
		{
			name:      "seconds",
			value:     json.Number(strconv.FormatInt(ts.Unix(), 10)),
			unit:      timestampUnitSeconds,
			precision: 3,
			expected:  time.Unix(ts.Unix(), 0).UnixMilli(),
		},
		{
			name:      "milliseconds",
			value:     json.Number(strconv.FormatInt(ts.UnixMilli(), 10)),
			unit:      timestampUnitMilliseconds,
			precision: 3,
			expected:  ts.UnixMilli(),
		},
		{
			name:      "microseconds",
			value:     json.Number(strconv.FormatInt(ts.UnixMicro(), 10)),
			unit:      timestampUnitMicroseconds,
			precision: 6,
			expected:  ts.UnixMicro(),
		},
		{
			name:      "nanoseconds",
			value:     json.Number(strconv.FormatInt(ts.UnixNano(), 10)),
			unit:      timestampUnitNanoseconds,
			precision: 9,
			expected:  ts.UnixNano(),
		},
		{
			name:      "nanoseconds outside exact float range",
			value:     float64(ts.UnixNano()),
			unit:      timestampUnitNanoseconds,
			precision: 9,
			err:       true,
		},
		{
			name:      "exponent JSON timestamp",
			value:     json.Number("1e3"),
			unit:      timestampUnitMilliseconds,
			precision: 3,
			expected:  1000,
		},
		{
			name:      "JSON integer overflow",
			value:     json.Number("-9223372036854775809"),
			unit:      timestampUnitMilliseconds,
			precision: 3,
			err:       true,
		},
		{
			name:      "time value",
			value:     ts,
			unit:      timestampUnitMilliseconds,
			precision: 3,
			expected:  ts.UnixMilli(),
		},
		{
			name:      "invalid string",
			value:     "yesterday",
			unit:      timestampUnitMilliseconds,
			precision: 3,
			err:       true,
		},
		{
			name:      "fractional numeric timestamp",
			value:     json.Number("1.5"),
			unit:      timestampUnitMilliseconds,
			precision: 3,
			err:       true,
		},
		{
			name:      "unsupported precision",
			value:     ts.Format(time.RFC3339Nano),
			unit:      timestampUnitMilliseconds,
			precision: 4,
			err:       true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got, err := parseTimestampValue(test.value, test.unit, test.precision)
			if test.err {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.expected, got)
		})
	}
}

func TestInt64Value(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		value    any
		expected int64
		err      bool
	}{
		{name: "json max", value: json.Number("9223372036854775807"), expected: math.MaxInt64},
		{name: "json min", value: json.Number("-9223372036854775808"), expected: math.MinInt64},
		{name: "json positive overflow", value: json.Number("9223372036854775808"), err: true},
		{name: "json negative overflow", value: json.Number("-9223372036854775809"), err: true},
		{name: "json exponent", value: json.Number("1e3"), expected: 1000},
		{name: "json fractional", value: json.Number("1.5"), err: true},
		{name: "float exact limit", value: float64(1 << 53), expected: 1 << 53},
		{name: "float above exact limit", value: float64(1<<53 + 2), err: true},
		{name: "float fractional", value: 1.5, err: true},
		{name: "uint64 overflow", value: ^uint64(0), err: true},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got, err := int64Value(test.value)
			if test.err {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.expected, got)
		})
	}
}

func testOutputConfig(columns ...columnDef) *outputConfig {
	return &outputConfig{
		address:        "localhost:6667",
		host:           "localhost",
		port:           "6667",
		database:       "iotdb",
		username:       "root",
		table:          "sensor_data",
		timestampField: "ts",
		timestampUnit:  timestampUnitMilliseconds,
		connectTimeout: 10 * time.Second,
		requestTimeout: 30 * time.Second,
		columns:        columns,
	}
}

func testColumn(name string, dataType client.TSDataType, category client.ColumnCategory) columnDef {
	return columnDef{
		name:     name,
		dataType: dataType,
		category: category,
	}
}

func tabletTimestamps(t *testing.T, tablet *client.Tablet) []int64 {
	t.Helper()
	raw := tablet.GetTimestampBytes()
	require.Len(t, raw, tablet.RowSize*8)
	values := make([]int64, tablet.RowSize)
	require.NoError(t, binary.Read(bytes.NewReader(raw), binary.BigEndian, values))
	return values
}

func TestBuildTabletAllTypes(t *testing.T) {
	t.Parallel()

	cfg := testOutputConfig(
		testColumn("tag", client.STRING, client.TAG),
		testColumn("attr", client.STRING, client.ATTRIBUTE),
		testColumn("b", client.BOOLEAN, client.FIELD),
		testColumn("i32", client.INT32, client.FIELD),
		testColumn("i64", client.INT64, client.FIELD),
		testColumn("f32", client.FLOAT, client.FIELD),
		testColumn("f64", client.DOUBLE, client.FIELD),
		testColumn("s", client.STRING, client.FIELD),
		testColumn("t", client.TEXT, client.FIELD),
		testColumn("blob", client.BLOB, client.FIELD),
		testColumn("d", client.DATE, client.FIELD),
		testColumn("timestamp_value", client.TIMESTAMP, client.FIELD),
	)

	msg := service.NewMessage([]byte(`{
		"ts": "2026-12-17T03:04:05.123456789Z",
		"tag": "device-1",
		"attr": "model-1",
		"b": true,
		"i32": 12,
		"i64": 1234567890123,
		"f32": 1.5,
		"f64": 2.5,
		"s": 42,
		"t": "text",
		"blob": "AQID",
		"d": "2026-12-17",
		"timestamp_value": 1765940645123
	}`))

	tablet, fails, err := buildTablet(service.MessageBatch{msg}, cfg, 3)
	require.NoError(t, err)
	require.Empty(t, fails)
	require.NotNil(t, tablet)
	require.Equal(t, 1, tablet.RowSize)

	require.Equal(t, []string{
		"tag", "attr", "b", "i32", "i64", "f32", "f64", "s", "t", "blob", "d", "timestamp_value",
	}, tablet.GetMeasurements())

	timestamps := tabletTimestamps(t, tablet)
	require.Equal(t, []int64{time.Date(2026, 12, 17, 3, 4, 5, 123000000, time.UTC).UnixMilli()}, timestamps)

	expected := []any{
		"device-1",
		"model-1",
		true,
		int32(12),
		int64(1234567890123),
		float32(1.5),
		float64(2.5),
		"42",
		"text",
		[]byte{1, 2, 3},
		time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC),
		int64(1765940645123),
	}
	for i, expectedValue := range expected {
		got, err := tablet.GetValueAt(i, 0)
		require.NoError(t, err)
		require.Equal(t, expectedValue, got)
	}
}

func TestBuildTabletNullsAndSorting(t *testing.T) {
	t.Parallel()

	cfg := testOutputConfig(
		testColumn("id", client.INT64, client.FIELD),
		testColumn("value", client.DOUBLE, client.FIELD),
	)
	cfg.timestampField = "ts"

	batch := service.MessageBatch{
		service.NewMessage([]byte(`{"ts": 2000, "id": 1}`)),
		service.NewMessage([]byte(`{"ts": 1000, "id": 2, "value": 2.5}`)),
	}

	tablet, fails, err := buildTablet(batch, cfg, 3)
	require.NoError(t, err)
	require.Empty(t, fails)
	require.NotNil(t, tablet)
	require.Equal(t, 2, tablet.RowSize)
	require.Equal(t, []int64{1000, 2000}, tabletTimestamps(t, tablet))

	value, err := tablet.GetValueAt(1, 0)
	require.NoError(t, err)
	require.Equal(t, float64(2.5), value)

	value, err = tablet.GetValueAt(1, 1)
	require.NoError(t, err)
	require.Nil(t, value)
}

func TestBuildTabletNumericTagIsConvertedToString(t *testing.T) {
	t.Parallel()

	cfg := testOutputConfig(
		testColumn("id", client.STRING, client.TAG),
		testColumn("value", client.DOUBLE, client.FIELD),
	)
	msg := service.NewMessage([]byte(`{"ts": 1000, "id": 7, "value": 1.5}`))

	tablet, fails, err := buildTablet(service.MessageBatch{msg}, cfg, 3)
	require.NoError(t, err)
	require.Empty(t, fails)
	require.NotNil(t, tablet)

	value, err := tablet.GetValueAt(0, 0)
	require.NoError(t, err)
	require.Equal(t, "7", value)
}

func TestBuildTabletMessageErrors(t *testing.T) {
	t.Parallel()

	cfg := testOutputConfig(
		testColumn("id", client.STRING, client.TAG),
		testColumn("value", client.DOUBLE, client.FIELD),
	)

	tests := []struct {
		name    string
		payload string
	}{
		{name: "missing tag", payload: `{"ts": 1000, "value": 1.5}`},
		{name: "null tag", payload: `{"ts": 1000, "id": null, "value": 1.5}`},
		{name: "missing timestamp", payload: `{"id": "a", "value": 1.5}`},
		{name: "invalid timestamp", payload: `{"ts": "yesterday", "id": "a", "value": 1.5}`},
		{name: "wrong field type", payload: `{"ts": 1000, "id": "a", "value": "hot"}`},
		{name: "non-object", payload: `"not an object"`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			msg := service.NewMessage([]byte(test.payload))
			tablet, fails, err := buildTablet(service.MessageBatch{msg}, cfg, 3)
			require.NoError(t, err)
			require.NotNil(t, fails)
			require.Len(t, fails, 1)
			require.Equal(t, 0, fails[0].index)
			require.Error(t, fails[0].err)
			require.Nil(t, tablet)
		})
	}
}

func TestBuildTabletDefaultTimestamp(t *testing.T) {
	t.Parallel()

	cfg := testOutputConfig(
		testColumn("value", client.DOUBLE, client.FIELD),
	)
	cfg.timestampField = ""

	before := time.Now().UnixMilli()
	msg := service.NewMessage([]byte(`{"value": 1.5}`))
	tablet, fails, err := buildTablet(service.MessageBatch{msg}, cfg, 3)
	after := time.Now().UnixMilli()

	require.NoError(t, err)
	require.Empty(t, fails)
	require.NotNil(t, tablet)
	timestamps := tabletTimestamps(t, tablet)
	require.Len(t, timestamps, 1)
	require.GreaterOrEqual(t, timestamps[0], before)
	require.LessOrEqual(t, timestamps[0], after)
}

func TestConvertValueErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		value    any
		dataType client.TSDataType
	}{
		{name: "boolean", value: "true", dataType: client.BOOLEAN},
		{name: "int32 overflow", value: int64(math.MaxInt32) + 1, dataType: client.INT32},
		{name: "float overflow", value: 1e39, dataType: client.FLOAT},
		{name: "invalid string", value: map[string]any{}, dataType: client.STRING},
		{name: "invalid blob", value: "not base64!", dataType: client.BLOB},
		{name: "invalid date", value: "yesterday", dataType: client.DATE},
		{name: "invalid timestamp", value: "yesterday", dataType: client.TIMESTAMP},
		{name: "unsupported type", value: 1, dataType: client.OBJECT},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			_, err := convertValue(test.value, test.dataType, timestampUnitMilliseconds, 3)
			require.Error(t, err)
		})
	}
}

func TestBlobValueEmptyStringIsNotNull(t *testing.T) {
	t.Parallel()

	value, err := blobValue("")
	require.NoError(t, err)
	require.NotNil(t, value)
	require.Empty(t, value)
}

type fakeWriteSession struct {
	insertErr     error
	insertBlock   bool
	insertStarted chan struct{}
	startOnce     sync.Once
	inserted      []*client.Tablet
	closed        bool
	precision     int
}

func (s *fakeWriteSession) Insert(ctx context.Context, tablet *client.Tablet) error {
	if s.insertStarted != nil {
		s.startOnce.Do(func() {
			close(s.insertStarted)
		})
	}
	if s.insertBlock {
		<-ctx.Done()
		return newConnectionError(ctx.Err())
	}
	if s.insertErr != nil {
		return s.insertErr
	}
	s.inserted = append(s.inserted, tablet)
	return nil
}

func (s *fakeWriteSession) Precision() int {
	if s.precision == 0 {
		return 3
	}
	return s.precision
}

func (s *fakeWriteSession) Close() error {
	s.closed = true
	return nil
}

type fakeSessionPool struct {
	session    tableSession
	getErr     error
	getCalls   int
	putCalls   int
	putHealthy []bool
	closed     bool
}

func (p *fakeSessionPool) GetSession(context.Context) (tableSession, error) {
	p.getCalls++
	if p.getErr != nil {
		return nil, p.getErr
	}
	return p.session, nil
}

func (p *fakeSessionPool) PutSession(session tableSession, healthy bool) {
	p.putCalls++
	p.putHealthy = append(p.putHealthy, healthy)
	if !healthy {
		_ = session.Close()
	}
}

func (p *fakeSessionPool) Close() {
	p.closed = true
}

func testOutputWithPool(cfg *outputConfig, pool sessionPool) *output {
	return &output{
		log:       service.MockResources().Logger(),
		cfg:       cfg,
		pool:      pool,
		precision: 3,
	}
}

func TestOutputWriteBatch(t *testing.T) {
	t.Parallel()

	cfg := testOutputConfig(
		testColumn("id", client.STRING, client.TAG),
		testColumn("value", client.DOUBLE, client.FIELD),
	)
	session := &fakeWriteSession{}
	pool := &fakeSessionPool{session: session}
	out := testOutputWithPool(cfg, pool)

	batch := service.MessageBatch{
		service.NewMessage([]byte(`{"ts": 2000, "id": "a", "value": 1.5}`)),
		service.NewMessage([]byte(`{"ts": 1000, "id": "b", "value": 2.5}`)),
	}

	require.NoError(t, out.WriteBatch(t.Context(), batch))
	require.Equal(t, 1, pool.getCalls)
	require.Equal(t, []bool{true}, pool.putHealthy)
	require.Len(t, session.inserted, 1)
	require.Equal(t, 2, session.inserted[0].RowSize)
	require.False(t, session.closed)
}

func TestOutputWriteBatchPartialFailure(t *testing.T) {
	t.Parallel()

	cfg := testOutputConfig(
		testColumn("id", client.STRING, client.TAG),
		testColumn("value", client.DOUBLE, client.FIELD),
	)
	session := &fakeWriteSession{}
	pool := &fakeSessionPool{session: session}
	out := testOutputWithPool(cfg, pool)

	batch := service.MessageBatch{
		service.NewMessage([]byte(`{"ts": 2000, "id": "a", "value": 1.5}`)),
		service.NewMessage([]byte(`{"ts": 1000, "value": 2.5}`)),
	}

	err := out.WriteBatch(t.Context(), batch)
	require.Error(t, err)

	var batchErr *service.BatchError
	require.ErrorAs(t, err, &batchErr)
	require.Equal(t, 1, batchErr.IndexedErrors())
	require.Equal(t, []bool{true}, pool.putHealthy)
	require.Len(t, session.inserted, 1)
	require.Equal(t, 1, session.inserted[0].RowSize)
}

func TestOutputWriteBatchAllInvalid(t *testing.T) {
	t.Parallel()

	cfg := testOutputConfig(
		testColumn("id", client.STRING, client.TAG),
		testColumn("value", client.DOUBLE, client.FIELD),
	)
	session := &fakeWriteSession{}
	pool := &fakeSessionPool{session: session}
	out := testOutputWithPool(cfg, pool)

	batch := service.MessageBatch{
		service.NewMessage([]byte(`{"ts": 2000, "value": 1.5}`)),
	}

	err := out.WriteBatch(t.Context(), batch)
	require.Error(t, err)
	var batchErr *service.BatchError
	require.ErrorAs(t, err, &batchErr)
	require.Equal(t, 1, batchErr.IndexedErrors())
	require.Equal(t, 0, pool.getCalls)
	require.Equal(t, 0, pool.putCalls)
	require.Empty(t, session.inserted)
}

func TestOutputWriteBatchInsertError(t *testing.T) {
	t.Parallel()

	cfg := testOutputConfig(
		testColumn("id", client.STRING, client.TAG),
		testColumn("value", client.DOUBLE, client.FIELD),
	)
	session := &fakeWriteSession{insertErr: errors.New("boom")}
	pool := &fakeSessionPool{session: session}
	out := testOutputWithPool(cfg, pool)

	batch := service.MessageBatch{
		service.NewMessage([]byte(`{"ts": 2000, "id": "a", "value": 1.5}`)),
	}

	err := out.WriteBatch(t.Context(), batch)
	require.Error(t, err)
	require.NotErrorIs(t, err, service.ErrNotConnected)
	var batchErr *service.BatchError
	require.NotErrorAs(t, err, &batchErr)
	require.Equal(t, 1, pool.getCalls)
	require.Equal(t, []bool{true}, pool.putHealthy)
	require.False(t, session.closed)
}

func TestOutputWriteBatchInsertConnectionError(t *testing.T) {
	t.Parallel()

	cfg := testOutputConfig(
		testColumn("id", client.STRING, client.TAG),
		testColumn("value", client.DOUBLE, client.FIELD),
	)
	session := &fakeWriteSession{insertErr: newConnectionError(errors.New("connection lost"))}
	pool := &fakeSessionPool{session: session}
	out := testOutputWithPool(cfg, pool)

	batch := service.MessageBatch{
		service.NewMessage([]byte(`{"ts": 2000, "id": "a", "value": 1.5}`)),
	}

	err := out.WriteBatch(t.Context(), batch)
	require.Error(t, err)
	require.ErrorIs(t, err, service.ErrNotConnected)
	require.Equal(t, []bool{false}, pool.putHealthy)
	require.True(t, session.closed)
}

func TestOutputWriteBatchSessionError(t *testing.T) {
	t.Parallel()

	cfg := testOutputConfig(
		testColumn("id", client.STRING, client.TAG),
		testColumn("value", client.DOUBLE, client.FIELD),
	)
	pool := &fakeSessionPool{getErr: errors.New("no session")}
	out := testOutputWithPool(cfg, pool)

	batch := service.MessageBatch{
		service.NewMessage([]byte(`{"ts": 2000, "id": "a", "value": 1.5}`)),
	}

	err := out.WriteBatch(t.Context(), batch)
	require.Error(t, err)
	require.NotErrorIs(t, err, service.ErrNotConnected)
	require.Equal(t, 1, pool.getCalls)
	require.Equal(t, 0, pool.putCalls)
}

func TestOutputWriteBatchSessionConnectionError(t *testing.T) {
	t.Parallel()

	cfg := testOutputConfig(
		testColumn("id", client.STRING, client.TAG),
		testColumn("value", client.DOUBLE, client.FIELD),
	)
	pool := &fakeSessionPool{getErr: newConnectionError(errors.New("connection refused"))}
	out := testOutputWithPool(cfg, pool)

	batch := service.MessageBatch{
		service.NewMessage([]byte(`{"ts": 2000, "id": "a", "value": 1.5}`)),
	}

	err := out.WriteBatch(t.Context(), batch)
	require.ErrorIs(t, err, service.ErrNotConnected)
	require.Equal(t, 1, pool.getCalls)
	require.Equal(t, 0, pool.putCalls)
}

func TestOutputWriteBatchNotConnected(t *testing.T) {
	t.Parallel()

	out := &output{cfg: testOutputConfig()}
	batch := service.MessageBatch{service.NewMessage([]byte(`{"value": 1}`))}
	require.ErrorIs(t, out.WriteBatch(t.Context(), batch), service.ErrNotConnected)
}

func TestOutputWriteBatchContextCanceled(t *testing.T) {
	t.Parallel()

	out := &output{cfg: testOutputConfig(testColumn("value", client.DOUBLE, client.FIELD))}
	pool := &fakeSessionPool{session: &fakeWriteSession{}}
	out.pool = pool

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	batch := service.MessageBatch{service.NewMessage([]byte(`{"value": 1.5}`))}
	require.ErrorIs(t, out.WriteBatch(ctx, batch), context.Canceled)
	require.Equal(t, 0, pool.getCalls)
}

func TestOutputWriteBatchEmpty(t *testing.T) {
	t.Parallel()

	out := &output{cfg: testOutputConfig(testColumn("value", client.DOUBLE, client.FIELD))}
	require.NoError(t, out.WriteBatch(t.Context(), nil))
}

func TestOutputCloseCancelsInFlightWrite(t *testing.T) {
	t.Parallel()

	cfg := testOutputConfig(
		testColumn("id", client.STRING, client.TAG),
		testColumn("value", client.DOUBLE, client.FIELD),
	)
	session := &fakeWriteSession{
		insertBlock:   true,
		insertStarted: make(chan struct{}),
	}
	pool := &fakeSessionPool{session: session}
	shutdownCtx, shutdownCancel := context.WithCancel(context.Background())
	out := &output{
		log:            service.MockResources().Logger(),
		cfg:            cfg,
		pool:           pool,
		precision:      3,
		shutdownCtx:    shutdownCtx,
		shutdownCancel: shutdownCancel,
	}

	batch := service.MessageBatch{
		service.NewMessage([]byte(`{"ts": 2000, "id": "a", "value": 1.5}`)),
	}
	writeErr := make(chan error, 1)
	go func() {
		writeErr <- out.WriteBatch(context.Background(), batch)
	}()

	select {
	case <-session.insertStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("write did not reach the IoTDB insert")
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- out.Close(context.Background())
	}()

	select {
	case err := <-closeDone:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not cancel the in-flight write")
	}

	select {
	case err := <-writeErr:
		require.Error(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight write did not return after Close")
	}
}

func TestOutputConnectContextCanceled(t *testing.T) {
	t.Parallel()

	out := &output{
		log:         service.MockResources().Logger(),
		cfg:         testOutputConfig(testColumn("value", client.DOUBLE, client.FIELD)),
		maxInFlight: 1,
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.ErrorIs(t, out.Connect(ctx), context.Canceled)
	require.Nil(t, out.pool)
}

func TestOutputClose(t *testing.T) {
	t.Parallel()

	pool := &fakeSessionPool{}
	out := &output{cfg: testOutputConfig(), pool: pool}
	require.NoError(t, out.Close(t.Context()))
	require.True(t, pool.closed)
	require.Nil(t, out.pool)

	require.NoError(t, out.Close(t.Context()))
}
