package iotdb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/apache/iotdb-client-go/v2/client"
	"github.com/apache/iotdb-client-go/v2/rpc"
)

func buildInsertTabletRequest(tablet *client.Tablet, cfg *outputConfig, sessionID int64) (*rpc.TSInsertTabletReq, error) {
	if tablet.RowSize == 0 {
		return nil, errors.New("cannot write an empty IoTDB tablet")
	}
	measurements := tablet.GetMeasurements()
	if len(measurements) != len(cfg.columns) {
		return nil, fmt.Errorf("tablet has %d columns but %d were configured", len(measurements), len(cfg.columns))
	}

	values, err := encodeTabletValues(tablet, cfg.columns)
	if err != nil {
		return nil, err
	}

	types := make([]int32, len(cfg.columns))
	categories := make([]int8, len(cfg.columns))
	for i, column := range cfg.columns {
		types[i] = int32(column.dataType)
		categories[i] = int8(column.category)
	}

	req := rpc.NewTSInsertTabletReq()
	req.SessionId = sessionID
	req.PrefixPath = cfg.table
	req.Measurements = measurements
	req.Values = values
	req.Timestamps = tablet.GetTimestampBytes()
	req.Types = types
	req.Size = int32(tablet.RowSize)
	isAligned := true
	writeToTable := true
	req.IsAligned = &isAligned
	req.WriteToTable = &writeToTable
	req.ColumnCategories = categories
	return req, nil
}

func encodeTabletValues(tablet *client.Tablet, columns []columnDef) ([]byte, error) {
	rowCount := tablet.RowSize
	if rowCount == 0 {
		return nil, errors.New("cannot encode an empty IoTDB tablet")
	}

	var values bytes.Buffer
	bitmaps := make([][]byte, len(columns))
	columnHasNull := make([]bool, len(columns))
	anyNull := false

	for columnIndex, column := range columns {
		bitmap := make([]byte, rowCount/8+1)
		for rowIndex := range rowCount {
			value, err := tablet.GetValueAt(columnIndex, rowIndex)
			if err != nil {
				return nil, fmt.Errorf("failed to read column %q row %d: %w", column.name, rowIndex, err)
			}
			if value == nil {
				bitmap[rowIndex/8] |= 1 << (rowIndex % 8)
				columnHasNull[columnIndex] = true
				anyNull = true
				if err := writeZeroValue(&values, column.dataType); err != nil {
					return nil, fmt.Errorf("failed to encode null column %q row %d: %w", column.name, rowIndex, err)
				}
				continue
			}
			if err := writeValue(&values, column.dataType, value); err != nil {
				return nil, fmt.Errorf("failed to encode column %q row %d: %w", column.name, rowIndex, err)
			}
		}
		bitmaps[columnIndex] = bitmap
	}

	if anyNull {
		for columnIndex := range columns {
			if err := binary.Write(&values, binary.BigEndian, columnHasNull[columnIndex]); err != nil {
				return nil, err
			}
			if columnHasNull[columnIndex] {
				if _, err := values.Write(bitmaps[columnIndex]); err != nil {
					return nil, err
				}
			}
		}
	}

	return values.Bytes(), nil
}

func writeValue(buf *bytes.Buffer, dataType client.TSDataType, value any) error {
	switch dataType {
	case client.BOOLEAN:
		v, ok := value.(bool)
		if !ok {
			return fmt.Errorf("expected bool, got %T", value)
		}
		return binary.Write(buf, binary.BigEndian, v)

	case client.INT32:
		v, ok := value.(int32)
		if !ok {
			return fmt.Errorf("expected int32, got %T", value)
		}
		return binary.Write(buf, binary.BigEndian, v)

	case client.DATE:
		v, ok := value.(time.Time)
		if !ok {
			return fmt.Errorf("expected time.Time, got %T", value)
		}
		date, err := client.DateToInt32(v)
		if err != nil {
			return err
		}
		return binary.Write(buf, binary.BigEndian, date)

	case client.INT64, client.TIMESTAMP:
		v, ok := value.(int64)
		if !ok {
			return fmt.Errorf("expected int64, got %T", value)
		}
		return binary.Write(buf, binary.BigEndian, v)

	case client.FLOAT:
		v, ok := value.(float32)
		if !ok {
			return fmt.Errorf("expected float32, got %T", value)
		}
		return binary.Write(buf, binary.BigEndian, v)

	case client.DOUBLE:
		v, ok := value.(float64)
		if !ok {
			return fmt.Errorf("expected float64, got %T", value)
		}
		return binary.Write(buf, binary.BigEndian, v)

	case client.STRING, client.TEXT:
		v, ok := value.(string)
		if !ok {
			return fmt.Errorf("expected string, got %T", value)
		}
		if err := binary.Write(buf, binary.BigEndian, int32(len(v))); err != nil {
			return err
		}
		_, err := buf.WriteString(v)
		return err

	case client.BLOB:
		v, ok := value.([]byte)
		if !ok {
			return fmt.Errorf("expected []byte, got %T", value)
		}
		if err := binary.Write(buf, binary.BigEndian, int32(len(v))); err != nil {
			return err
		}
		_, err := buf.Write(v)
		return err

	default:
		return fmt.Errorf("unsupported IoTDB data type %v", dataType)
	}
}

func writeZeroValue(buf *bytes.Buffer, dataType client.TSDataType) error {
	switch dataType {
	case client.BOOLEAN:
		return binary.Write(buf, binary.BigEndian, false)
	case client.INT32, client.DATE:
		return binary.Write(buf, binary.BigEndian, int32(0))
	case client.INT64, client.TIMESTAMP:
		return binary.Write(buf, binary.BigEndian, int64(0))
	case client.FLOAT:
		return binary.Write(buf, binary.BigEndian, float32(0))
	case client.DOUBLE:
		return binary.Write(buf, binary.BigEndian, float64(0))
	case client.STRING, client.TEXT, client.BLOB:
		return binary.Write(buf, binary.BigEndian, int32(0))
	default:
		return fmt.Errorf("unsupported IoTDB data type %v", dataType)
	}
}
