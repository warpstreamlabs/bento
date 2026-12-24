package iotdb

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/apache/iotdb-client-go/v2/client"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
)

func TestBuildInsertTabletRequestAndEncoding(t *testing.T) {
	t.Parallel()

	cfg := testOutputConfig(
		testColumn("tag", client.STRING, client.TAG),
		testColumn("value", client.DOUBLE, client.FIELD),
		testColumn("note", client.STRING, client.FIELD),
	)
	batch := service.MessageBatch{
		service.NewMessage([]byte(`{"ts": 1000, "tag": "a", "value": 1.5, "note": "x"}`)),
		service.NewMessage([]byte(`{"ts": 2000, "tag": "b", "value": 2.5}`)),
	}
	tablet, fails, err := buildTablet(batch, cfg, 3)
	require.NoError(t, err)
	require.Empty(t, fails)
	require.NotNil(t, tablet)

	req, err := buildInsertTabletRequest(tablet, cfg, 7)
	require.NoError(t, err)
	require.Equal(t, int64(7), req.SessionId)
	require.Equal(t, "sensor_data", req.PrefixPath)
	require.Equal(t, []string{"tag", "value", "note"}, req.Measurements)
	require.Equal(t, []int32{int32(client.STRING), int32(client.DOUBLE), int32(client.STRING)}, req.Types)
	require.Equal(t, []int8{int8(client.TAG), int8(client.FIELD), int8(client.FIELD)}, req.ColumnCategories)
	require.Equal(t, int32(2), req.Size)
	require.True(t, *req.IsAligned)
	require.True(t, *req.WriteToTable)
	require.Equal(t, tablet.GetTimestampBytes(), req.Timestamps)

	var expected bytes.Buffer
	require.NoError(t, binary.Write(&expected, binary.BigEndian, uint32(1)))
	expected.WriteString("a")
	require.NoError(t, binary.Write(&expected, binary.BigEndian, uint32(1)))
	expected.WriteString("b")
	require.NoError(t, binary.Write(&expected, binary.BigEndian, float64(1.5)))
	require.NoError(t, binary.Write(&expected, binary.BigEndian, float64(2.5)))
	require.NoError(t, binary.Write(&expected, binary.BigEndian, uint32(1)))
	expected.WriteString("x")
	require.NoError(t, binary.Write(&expected, binary.BigEndian, uint32(0)))
	expected.Write([]byte{0, 0, 1, 0x02})

	require.Equal(t, expected.Bytes(), req.Values)
}

func TestEncodeTabletValuesAllTypes(t *testing.T) {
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
		testColumn("ts_field", client.TIMESTAMP, client.FIELD),
	)

	batch := service.MessageBatch{
		service.NewMessage([]byte(`{
			"ts": 1000,
			"tag": "a",
			"attr": "m",
			"b": true,
			"i32": 12,
			"i64": 1234567890123,
			"f32": 1.5,
			"f64": 2.5,
			"s": 42,
			"t": "text",
			"blob": "AQID",
			"d": "2026-12-17",
			"ts_field": 1000
		}`)),
		service.NewMessage([]byte(`{"ts": 2000, "tag": "b"}`)),
	}
	tablet, fails, err := buildTablet(batch, cfg, 3)
	require.NoError(t, err)
	require.Empty(t, fails)
	require.NotNil(t, tablet)

	values, err := encodeTabletValues(tablet, cfg.columns)
	require.NoError(t, err)
	require.NotEmpty(t, values)
}

func TestBuildInsertTabletRequestEmptyTablet(t *testing.T) {
	t.Parallel()

	tablet, err := client.NewRelationalTablet("sensor_data", nil, nil, 0)
	require.NoError(t, err)

	_, err = buildInsertTabletRequest(tablet, testOutputConfig(), 1)
	require.Error(t, err)
}
