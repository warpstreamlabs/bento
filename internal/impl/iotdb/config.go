package iotdb

import (
	"crypto/tls"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/apache/iotdb-client-go/v2/client"

	"github.com/warpstreamlabs/bento/public/service"
)

const (
	iotdbFieldAddress        = "address"
	iotdbFieldDatabase       = "database"
	iotdbFieldUsername       = "username"
	iotdbFieldPassword       = "password"
	iotdbFieldTLS            = "tls"
	iotdbFieldTable          = "table"
	iotdbFieldTimestampField = "timestamp_field"
	iotdbFieldTimestampUnit  = "timestamp_unit"
	iotdbFieldConnectTimeout = "connect_timeout"
	iotdbFieldRequestTimeout = "request_timeout"
	iotdbFieldColumns        = "columns"
	iotdbFieldBatching       = "batching"
)

const (
	iotdbColumnName     = "name"
	iotdbColumnType     = "type"
	iotdbColumnCategory = "category"
)

var (
	iotdbColumnTypes = []string{
		"boolean",
		"int32",
		"int64",
		"float",
		"double",
		"string",
		"text",
		"blob",
		"date",
		"timestamp",
	}
	iotdbColumnCategories = []string{
		"tag",
		"attribute",
		"field",
	}
	iotdbTypeMap = map[string]client.TSDataType{
		"boolean":   client.BOOLEAN,
		"int32":     client.INT32,
		"int64":     client.INT64,
		"float":     client.FLOAT,
		"double":    client.DOUBLE,
		"string":    client.STRING,
		"text":      client.TEXT,
		"blob":      client.BLOB,
		"date":      client.DATE,
		"timestamp": client.TIMESTAMP,
	}
	iotdbCategoryMap = map[string]client.ColumnCategory{
		"tag":       client.TAG,
		"attribute": client.ATTRIBUTE,
		"field":     client.FIELD,
	}
)

type timestampUnit string

const (
	timestampUnitSeconds      timestampUnit = "s"
	timestampUnitMilliseconds timestampUnit = "ms"
	timestampUnitMicroseconds timestampUnit = "us"
	timestampUnitNanoseconds  timestampUnit = "ns"
)

type columnDef struct {
	name     string
	dataType client.TSDataType
	category client.ColumnCategory
}

type outputConfig struct {
	address        string
	host           string
	port           string
	database       string
	username       string
	password       string
	table          string
	timestampField string
	timestampUnit  timestampUnit
	connectTimeout time.Duration
	requestTimeout time.Duration
	columns        []columnDef
	tlsConfig      *tls.Config
	tlsEnabled     bool
}

func parseOutputConfig(conf *service.ParsedConfig) (*outputConfig, error) {
	var cfg outputConfig
	var err error

	if cfg.address, err = conf.FieldString(iotdbFieldAddress); err != nil {
		return nil, err
	}
	if cfg.host, cfg.port, err = parseAddress(cfg.address); err != nil {
		return nil, err
	}

	if cfg.database, err = conf.FieldString(iotdbFieldDatabase); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfg.database) == "" {
		return nil, fmt.Errorf("%s must not be empty", iotdbFieldDatabase)
	}

	if cfg.username, err = conf.FieldString(iotdbFieldUsername); err != nil {
		return nil, err
	}
	if conf.Contains(iotdbFieldPassword) {
		if cfg.password, err = conf.FieldString(iotdbFieldPassword); err != nil {
			return nil, err
		}
	}

	if cfg.table, err = conf.FieldString(iotdbFieldTable); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cfg.table) == "" {
		return nil, fmt.Errorf("%s must not be empty", iotdbFieldTable)
	}

	if conf.Contains(iotdbFieldTimestampField) {
		if cfg.timestampField, err = conf.FieldString(iotdbFieldTimestampField); err != nil {
			return nil, err
		}
	}

	unitStr, err := conf.FieldString(iotdbFieldTimestampUnit)
	if err != nil {
		return nil, err
	}
	cfg.timestampUnit = timestampUnit(unitStr)
	switch cfg.timestampUnit {
	case timestampUnitSeconds, timestampUnitMilliseconds, timestampUnitMicroseconds, timestampUnitNanoseconds:
	default:
		return nil, fmt.Errorf("unsupported %s: %s", iotdbFieldTimestampUnit, unitStr)
	}

	if cfg.connectTimeout, err = conf.FieldDuration(iotdbFieldConnectTimeout); err != nil {
		return nil, err
	}
	if cfg.connectTimeout <= 0 {
		return nil, fmt.Errorf("%s must be greater than zero", iotdbFieldConnectTimeout)
	}

	if cfg.requestTimeout, err = conf.FieldDuration(iotdbFieldRequestTimeout); err != nil {
		return nil, err
	}
	if cfg.requestTimeout <= 0 {
		return nil, fmt.Errorf("%s must be greater than zero", iotdbFieldRequestTimeout)
	}

	if cfg.tlsConfig, cfg.tlsEnabled, err = conf.FieldTLSToggled(iotdbFieldTLS); err != nil {
		return nil, err
	}

	columnConfs, err := conf.FieldObjectList(iotdbFieldColumns)
	if err != nil {
		return nil, err
	}
	if len(columnConfs) == 0 {
		return nil, fmt.Errorf("%s must contain at least one column", iotdbFieldColumns)
	}

	seen := make(map[string]struct{}, len(columnConfs))
	hasField := false
	for _, columnConf := range columnConfs {
		name, err := columnConf.FieldString(iotdbColumnName)
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(name) == "" {
			return nil, fmt.Errorf("%s column %s must not be empty", iotdbFieldColumns, iotdbColumnName)
		}

		lowerName := strings.ToLower(name)
		if _, exists := seen[lowerName]; exists {
			return nil, fmt.Errorf("duplicate column name %q", name)
		}
		seen[lowerName] = struct{}{}

		typeName, err := columnConf.FieldString(iotdbColumnType)
		if err != nil {
			return nil, err
		}
		dataType, exists := iotdbTypeMap[typeName]
		if !exists {
			return nil, fmt.Errorf("unsupported column type %q", typeName)
		}

		categoryName, err := columnConf.FieldString(iotdbColumnCategory)
		if err != nil {
			return nil, err
		}
		category, exists := iotdbCategoryMap[categoryName]
		if !exists {
			return nil, fmt.Errorf("unsupported column category %q", categoryName)
		}

		if (category == client.TAG || category == client.ATTRIBUTE) && dataType != client.STRING {
			return nil, fmt.Errorf("column %q: %s columns must be of type string", name, categoryName)
		}
		if category == client.FIELD {
			hasField = true
		}

		cfg.columns = append(cfg.columns, columnDef{
			name:     name,
			dataType: dataType,
			category: category,
		})
	}

	if !hasField {
		return nil, fmt.Errorf("%s must contain at least one field column", iotdbFieldColumns)
	}

	return &cfg, nil
}

func (c *outputConfig) closeTimeout() time.Duration {
	const maxCloseTimeout = 5 * time.Second
	if c.requestTimeout <= 0 || c.requestTimeout > maxCloseTimeout {
		return maxCloseTimeout
	}
	return c.requestTimeout
}

func parseAddress(address string) (string, string, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return "", "", fmt.Errorf("invalid %s %q: expected host:port: %w", iotdbFieldAddress, address, err)
	}
	if host == "" {
		return "", "", fmt.Errorf("invalid %s %q: host must not be empty", iotdbFieldAddress, address)
	}
	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return "", "", fmt.Errorf("invalid %s %q: port must be between 1 and 65535", iotdbFieldAddress, address)
	}
	return host, port, nil
}
