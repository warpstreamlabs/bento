package iotdb

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/apache/iotdb-client-go/v2/client"

	"github.com/warpstreamlabs/bento/public/service"
)

type rowError struct {
	index int
	err   error
}

func buildTablet(batch service.MessageBatch, cfg *outputConfig, precision int) (*client.Tablet, []rowError, error) {
	schemas := make([]*client.MeasurementSchema, len(cfg.columns))
	categories := make([]client.ColumnCategory, len(cfg.columns))
	for i, column := range cfg.columns {
		schemas[i] = &client.MeasurementSchema{
			Measurement: column.name,
			DataType:    column.dataType,
		}
		categories[i] = column.category
	}

	tablet, err := client.NewRelationalTablet(cfg.table, schemas, categories, len(batch))
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create IoTDB tablet: %w", err)
	}

	var fails []rowError
	rowCount := 0
	for i, msg := range batch {
		timestamp, values, err := parseMessageRow(msg, cfg, precision)
		if err != nil {
			fails = append(fails, rowError{index: i, err: err})
			continue
		}

		if err := tablet.SetTimestampAt(timestamp, rowCount); err != nil {
			return nil, nil, fmt.Errorf("failed to set row timestamp: %w", err)
		}
		for j, value := range values {
			if err := tablet.SetValueAt(value, j, rowCount); err != nil {
				return nil, nil, fmt.Errorf("failed to set column %q: %w", cfg.columns[j].name, err)
			}
		}
		rowCount++
	}

	if rowCount == 0 {
		return nil, fails, nil
	}
	tablet.RowSize = rowCount
	if err := tablet.Sort(); err != nil {
		return nil, nil, err
	}
	return tablet, fails, nil
}

func parseMessageRow(msg *service.Message, cfg *outputConfig, precision int) (int64, []any, error) {
	structured, err := msg.AsStructured()
	if err != nil {
		return 0, nil, fmt.Errorf("failed to parse message as structured: %w", err)
	}
	object, ok := structured.(map[string]any)
	if !ok {
		return 0, nil, fmt.Errorf("expected a JSON object, got %T", structured)
	}

	var timestamp int64
	if cfg.timestampField == "" {
		if timestamp, err = timestampAtPrecision(time.Now(), precision); err != nil {
			return 0, nil, err
		}
	} else {
		value, exists := object[cfg.timestampField]
		if !exists || value == nil {
			return 0, nil, fmt.Errorf("timestamp field %q is missing or null", cfg.timestampField)
		}
		if timestamp, err = parseTimestampValue(value, cfg.timestampUnit, precision); err != nil {
			return 0, nil, fmt.Errorf("invalid timestamp field %q: %w", cfg.timestampField, err)
		}
	}

	values := make([]any, len(cfg.columns))
	for i, column := range cfg.columns {
		value, exists := object[column.name]
		if !exists || value == nil {
			if column.category == client.TAG {
				return 0, nil, fmt.Errorf("tag column %q is missing or null", column.name)
			}
			// Explicitly mark missing columns as null, otherwise the client
			// encodes zero values for rows that were never assigned.
			values[i] = nil
			continue
		}

		converted, err := convertValue(value, column.dataType, cfg.timestampUnit, precision)
		if err != nil {
			return 0, nil, fmt.Errorf("column %q: %w", column.name, err)
		}
		values[i] = converted
	}

	return timestamp, values, nil
}

func detectTimestampPrecision(session tableSession, timeout time.Duration) (int, error) {
	result, err := session.Query("SHOW CURRENT_TIMESTAMP", timeout)
	if err != nil {
		return 0, fmt.Errorf("query SHOW CURRENT_TIMESTAMP: %w", err)
	}
	defer func() {
		_ = result.Close()
	}()

	columns := result.GetColumnNames()
	if len(columns) == 0 {
		return 0, errors.New("SHOW CURRENT_TIMESTAMP returned no columns")
	}

	column := columns[0]
	for _, name := range columns {
		if strings.EqualFold(name, "CurrentTimestamp") {
			column = name
			break
		}
	}

	ok, err := result.Next()
	if err != nil {
		return 0, fmt.Errorf("read SHOW CURRENT_TIMESTAMP: %w", err)
	}
	if !ok {
		return 0, errors.New("SHOW CURRENT_TIMESTAMP returned no rows")
	}

	text, err := result.GetString(column)
	if err != nil {
		return 0, fmt.Errorf("read CurrentTimestamp: %w", err)
	}
	return parseTimestampPrecision(text)
}

func parseTimestampPrecision(text string) (int, error) {
	text = strings.TrimSpace(text)
	dot := strings.IndexByte(text, '.')
	if dot < 0 {
		return 0, fmt.Errorf("cannot determine IoTDB timestamp precision from %q: no fractional seconds", text)
	}

	end := dot + 1
	for end < len(text) && text[end] >= '0' && text[end] <= '9' {
		end++
	}

	switch digits := end - dot - 1; digits {
	case 3, 6, 9:
		return digits, nil
	default:
		return 0, fmt.Errorf("unsupported IoTDB timestamp precision in %q: %d fractional second digits (expected 3, 6 or 9)", text, digits)
	}
}

func parseTimestampValue(value any, unit timestampUnit, precision int) (int64, error) {
	switch v := value.(type) {
	case string:
		parsed, err := time.Parse(time.RFC3339Nano, v)
		if err != nil {
			return 0, fmt.Errorf("expected an RFC 3339 timestamp, got %q", v)
		}
		return timestampAtPrecision(parsed, precision)
	case time.Time:
		return timestampAtPrecision(v, precision)
	default:
		i, err := int64Value(v)
		if err != nil {
			return 0, fmt.Errorf("expected an RFC 3339 string or integer timestamp, got %T: %w", value, err)
		}
		parsed, err := unit.timeFromUnix(i)
		if err != nil {
			return 0, err
		}
		return timestampAtPrecision(parsed, precision)
	}
}

func (u timestampUnit) timeFromUnix(value int64) (time.Time, error) {
	switch u {
	case timestampUnitSeconds:
		return time.Unix(value, 0), nil
	case timestampUnitMilliseconds:
		return time.UnixMilli(value), nil
	case timestampUnitMicroseconds:
		return time.UnixMicro(value), nil
	case timestampUnitNanoseconds:
		return time.Unix(0, value), nil
	default:
		return time.Time{}, fmt.Errorf("unsupported timestamp unit %q", u)
	}
}

func timestampAtPrecision(t time.Time, precision int) (int64, error) {
	switch precision {
	case 3:
		return t.UnixMilli(), nil
	case 6:
		return t.UnixMicro(), nil
	case 9:
		return t.UnixNano(), nil
	default:
		return 0, fmt.Errorf("unsupported IoTDB timestamp precision %d", precision)
	}
}

func convertValue(value any, dataType client.TSDataType, unit timestampUnit, precision int) (any, error) {
	switch dataType {
	case client.BOOLEAN:
		v, ok := value.(bool)
		if !ok {
			return nil, fmt.Errorf("expected boolean, got %T", value)
		}
		return v, nil

	case client.INT32:
		v, err := int64Value(value)
		if err != nil {
			return nil, err
		}
		if v < math.MinInt32 || v > math.MaxInt32 {
			return nil, fmt.Errorf("integer %d overflows int32", v)
		}
		return int32(v), nil

	case client.INT64:
		return int64Value(value)

	case client.FLOAT:
		v, err := float64Value(value)
		if err != nil {
			return nil, err
		}
		if math.IsNaN(v) || math.IsInf(v, 0) || v > math.MaxFloat32 || v < -math.MaxFloat32 {
			return nil, fmt.Errorf("number %v is out of range for float", v)
		}
		return float32(v), nil

	case client.DOUBLE:
		v, err := float64Value(value)
		if err != nil {
			return nil, err
		}
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, fmt.Errorf("number %v is not finite", v)
		}
		return v, nil

	case client.STRING, client.TEXT:
		return stringValue(value)

	case client.BLOB:
		return blobValue(value)

	case client.DATE:
		return dateValue(value)

	case client.TIMESTAMP:
		return parseTimestampValue(value, unit, precision)

	default:
		return nil, fmt.Errorf("unsupported column type %v", dataType)
	}
}

func int64Value(value any) (int64, error) {
	switch v := value.(type) {
	case json.Number:
		if i, err := v.Int64(); err == nil {
			return i, nil
		}
		f, err := v.Float64()
		if err != nil {
			return 0, fmt.Errorf("expected an integer, got %q", v.String())
		}
		return floatToInt64(f)

	case int:
		return int64(v), nil
	case int8:
		return int64(v), nil
	case int16:
		return int64(v), nil
	case int32:
		return int64(v), nil
	case int64:
		return v, nil
	case uint:
		if uint64(v) > math.MaxInt64 {
			return 0, fmt.Errorf("integer %d overflows int64", v)
		}
		return int64(v), nil
	case uint8:
		return int64(v), nil
	case uint16:
		return int64(v), nil
	case uint32:
		return int64(v), nil
	case uint64:
		if v > math.MaxInt64 {
			return 0, fmt.Errorf("integer %d overflows int64", v)
		}
		return int64(v), nil
	case float32:
		return floatToInt64(float64(v))
	case float64:
		return floatToInt64(v)

	default:
		return 0, fmt.Errorf("expected an integer, got %T", value)
	}
}

func floatToInt64(v float64) (int64, error) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, errors.New("expected an integer, got a non-finite number")
	}
	if math.Trunc(v) != v {
		return 0, fmt.Errorf("expected an integer, got %v", v)
	}
	const maxInt64AsFloat = float64(math.MaxInt64)
	if v >= maxInt64AsFloat || v < -maxInt64AsFloat {
		return 0, fmt.Errorf("integer %v overflows int64", v)
	}
	return int64(v), nil
}

func float64Value(value any) (float64, error) {
	switch v := value.(type) {
	case json.Number:
		f, err := v.Float64()
		if err != nil {
			return 0, fmt.Errorf("expected a number, got %q", v.String())
		}
		return f, nil
	case int:
		return float64(v), nil
	case int8:
		return float64(v), nil
	case int16:
		return float64(v), nil
	case int32:
		return float64(v), nil
	case int64:
		return float64(v), nil
	case uint:
		return float64(v), nil
	case uint8:
		return float64(v), nil
	case uint16:
		return float64(v), nil
	case uint32:
		return float64(v), nil
	case uint64:
		return float64(v), nil
	case float32:
		return float64(v), nil
	case float64:
		return v, nil

	default:
		return 0, fmt.Errorf("expected a number, got %T", value)
	}
}

func stringValue(value any) (string, error) {
	switch v := value.(type) {
	case string:
		return v, nil
	case []byte:
		return string(v), nil
	case json.Number:
		return v.String(), nil
	case bool:
		return strconv.FormatBool(v), nil
	case int:
		return strconv.FormatInt(int64(v), 10), nil
	case int8:
		return strconv.FormatInt(int64(v), 10), nil
	case int16:
		return strconv.FormatInt(int64(v), 10), nil
	case int32:
		return strconv.FormatInt(int64(v), 10), nil
	case int64:
		return strconv.FormatInt(v, 10), nil
	case uint:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint8:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint16:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint32:
		return strconv.FormatUint(uint64(v), 10), nil
	case uint64:
		return strconv.FormatUint(v, 10), nil
	case float32:
		return strconv.FormatFloat(float64(v), 'g', -1, 32), nil
	case float64:
		return strconv.FormatFloat(v, 'g', -1, 64), nil

	default:
		return "", fmt.Errorf("expected a string or scalar value, got %T", value)
	}
}

func blobValue(value any) ([]byte, error) {
	switch v := value.(type) {
	case []byte:
		return v, nil
	case string:
		decoded, err := base64.StdEncoding.DecodeString(v)
		if err != nil {
			return nil, fmt.Errorf("expected a base64 encoded string, got %q", v)
		}
		return decoded, nil

	default:
		return nil, fmt.Errorf("expected a base64 encoded string or bytes, got %T", value)
	}
}

func dateValue(value any) (time.Time, error) {
	switch v := value.(type) {
	case time.Time:
		return v, nil
	case string:
		for _, layout := range []string{"2006-01-02", time.RFC3339Nano} {
			if parsed, err := time.Parse(layout, v); err == nil {
				return parsed, nil
			}
		}
		return time.Time{}, fmt.Errorf("expected a date as YYYY-MM-DD or RFC 3339, got %q", v)

	default:
		return time.Time{}, fmt.Errorf("expected a date string, got %T", value)
	}
}
