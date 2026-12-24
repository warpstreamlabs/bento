package iotdb

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/apache/iotdb-client-go/v2/client"

	"github.com/warpstreamlabs/bento/public/service"
)

func init() {
	err := service.RegisterBatchOutput(
		"iotdb",
		iotdbOutputConfig(),
		func(conf *service.ParsedConfig, mgr *service.Resources) (out service.BatchOutput, batchPol service.BatchPolicy, maxInFlight int, err error) {
			if batchPol, err = conf.FieldBatchPolicy(iotdbFieldBatching); err != nil {
				return
			}
			if maxInFlight, err = conf.FieldMaxInFlight(); err != nil {
				return
			}
			out, err = newOutputFromParsed(conf, mgr, maxInFlight)
			return
		})
	if err != nil {
		panic(err)
	}
}

func iotdbOutputConfig() *service.ConfigSpec {
	return service.NewConfigSpec().
		Categories("Services").
		Summary("Writes messages to an Apache IoTDB table.").
		Description(`
Writes each message as one row of an Apache IoTDB 2.x table using the Table model. The target table must already exist.

Columns are configured explicitly with a name, type and category (`+"`tag`"+`, `+"`attribute`"+` or `+"`field`"+`). Values are read from fields of the same name in JSON object messages. Tag and attribute columns must use the `+"`string`"+` type. A missing or null tag fails the message, while missing or null field and attribute values are written as null.

The output converts `+"`blob`"+` values from base64 encoded strings, `+"`date`"+` values from `+"`YYYY-MM-DD`"+` or RFC 3339 strings, and non-string scalar values to text for `+"`string`"+` and `+"`text`"+` columns.

The time column is populated from `+"`timestamp_field`"+`, which accepts an RFC 3339 string or a numeric timestamp in `+"`timestamp_unit`"+`. When `+"`timestamp_field`"+` is unset, the current time is used. The output detects the server timestamp precision when connecting and converts timestamps accordingly.

The target table can be created with a statement such as `+"`CREATE TABLE sensor_data (device_id STRING TAG, temperature DOUBLE FIELD)`"+`.`+
			service.OutputPerformanceDocs(true, true)).
		Fields(
			service.NewStringField(iotdbFieldAddress).
				Description("The host and port of the IoTDB RPC endpoint, in the form `host:port`.").
				Example("localhost:6667"),
			service.NewStringField(iotdbFieldDatabase).
				Description("The IoTDB database to write to.").
				Example("iotdb"),
			service.NewStringField(iotdbFieldUsername).
				Description("The username used to authenticate with IoTDB.").
				Example("root"),
			service.NewStringField(iotdbFieldPassword).
				Description("The password used to authenticate with IoTDB.").
				Secret().
				Optional(),
			service.NewTLSToggledField(iotdbFieldTLS),
			service.NewStringField(iotdbFieldTable).
				Description("The destination table name.").
				Example("sensor_data"),
			service.NewStringField(iotdbFieldTimestampField).
				Description("The name of the message field containing the row timestamp. When unset, the current time is used.").
				Example("ts").
				Optional(),
			service.NewStringEnumField(
				iotdbFieldTimestampUnit,
				string(timestampUnitSeconds),
				string(timestampUnitMilliseconds),
				string(timestampUnitMicroseconds),
				string(timestampUnitNanoseconds),
			).
				Description("The unit of numeric timestamps.").
				Default(string(timestampUnitMilliseconds)).
				Advanced(),
			service.NewDurationField(iotdbFieldConnectTimeout).
				Description("The maximum time to wait for a connection to IoTDB.").
				Default("10s").
				Advanced(),
			service.NewObjectListField(
				iotdbFieldColumns,
				service.NewStringField(iotdbColumnName).
					Description("The name of the column in IoTDB, and the message field to read the value from."),
				service.NewStringEnumField(iotdbColumnType, iotdbColumnTypes...).
					Description("The IoTDB data type of the column. `blob` values are base64 encoded strings, `date` values are `YYYY-MM-DD` or RFC 3339 strings, and `timestamp` values follow `timestamp_unit` or RFC 3339."),
				service.NewStringEnumField(iotdbColumnCategory, iotdbColumnCategories...).
					Description("The IoTDB column category. Tag and attribute columns must use the string type.").
					Default("field"),
			).
				Description("The columns to write. The time column is populated from the message timestamp and should not be included."),
			service.NewBatchPolicyField(iotdbFieldBatching),
			service.NewOutputMaxInFlightField(),
		).
		Example(
			"Write sensor rows",
			"The target table must already exist. Each message is written as one row, and the time column is populated from the configured timestamp field.",
			`
output:
  iotdb:
    address: localhost:6667
    database: iotdb
    username: root
    password: ${IOTDB_PASSWORD}
    table: sensor_data
    timestamp_field: ts
    timestamp_unit: ms
    columns:
      - name: device_id
        type: string
        category: tag
      - name: temperature
        type: double
        category: field
    batching:
      count: 100
      period: 1s
`,
		)
}

type output struct {
	log         *service.Logger
	cfg         *outputConfig
	maxInFlight int

	mu        sync.RWMutex
	pool      sessionPool
	precision int
}

func newOutputFromParsed(conf *service.ParsedConfig, mgr *service.Resources, maxInFlight int) (*output, error) {
	cfg, err := parseOutputConfig(conf)
	if err != nil {
		return nil, err
	}
	return &output{
		log:         mgr.Logger(),
		cfg:         cfg,
		maxInFlight: maxInFlight,
	}, nil
}

func (o *output) Connect(ctx context.Context) error {
	o.mu.Lock()
	defer o.mu.Unlock()

	if o.pool != nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	pool := newClientPool(o.cfg, o.maxInFlight)
	session, err := pool.GetSession()
	if err != nil {
		pool.Close()
		return fmt.Errorf("failed to connect to IoTDB: %w", err)
	}

	precision, err := detectTimestampPrecision(session, o.cfg.connectTimeout)
	_ = session.Close()
	if err != nil {
		pool.Close()
		return fmt.Errorf("failed to determine IoTDB timestamp precision: %w", err)
	}
	if err := ctx.Err(); err != nil {
		pool.Close()
		return err
	}

	o.pool = pool
	o.precision = precision
	o.log.Debugf("Connected to IoTDB at %s with timestamp precision of %d fractional second digits", o.cfg.address, precision)
	return nil
}

func (o *output) WriteBatch(ctx context.Context, batch service.MessageBatch) error {
	if len(batch) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	o.mu.RLock()
	defer o.mu.RUnlock()

	if o.pool == nil {
		return service.ErrNotConnected
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	tablet, fails, err := buildTablet(batch, o.cfg, o.precision)
	if err != nil {
		return err
	}
	if tablet != nil {
		if err := insertTablet(ctx, o.pool, tablet); err != nil {
			return err
		}
	}

	if len(fails) == 0 {
		return nil
	}

	batchErr := service.NewBatchError(batch, fails[0].err)
	for _, fail := range fails {
		batchErr.Failed(fail.index, fail.err)
	}
	return batchErr
}

func (o *output) Close(ctx context.Context) error {
	o.mu.Lock()
	defer o.mu.Unlock()

	if o.pool != nil {
		o.pool.Close()
		o.pool = nil
	}
	return nil
}

func insertTablet(ctx context.Context, pool sessionPool, tablet *client.Tablet) error {
	session, err := pool.GetSession()
	if err != nil {
		return fmt.Errorf("failed to acquire an IoTDB session: %w", err)
	}
	defer func() {
		_ = session.Close()
	}()

	if err := ctx.Err(); err != nil {
		return err
	}
	if err := session.Insert(tablet); err != nil {
		return fmt.Errorf("failed to write to IoTDB: %w", err)
	}
	return nil
}

type queryResult interface {
	Next() (bool, error)
	GetColumnNames() []string
	GetString(columnName string) (string, error)
	Close() error
}

type tableSession interface {
	Insert(tablet *client.Tablet) error
	Query(sql string, timeout time.Duration) (queryResult, error)
	Close() error
}

type sessionPool interface {
	GetSession() (tableSession, error)
	Close()
}

type clientPool struct {
	pool client.TableSessionPool
}

func newClientPool(cfg *outputConfig, maxInFlight int) *clientPool {
	poolConfig := &client.PoolConfig{
		Host:     cfg.host,
		Port:     cfg.port,
		UserName: cfg.username,
		Password: cfg.password,
		Database: cfg.database,
		TimeZone: "UTC",
	}
	if cfg.tlsEnabled {
		poolConfig.TLSConfig = &client.TLSConfig{Config: cfg.tlsConfig}
	}

	connectionTimeoutMs := max(int(cfg.connectTimeout.Milliseconds()), 1)

	return &clientPool{
		pool: client.NewTableSessionPool(
			poolConfig,
			maxInFlight,
			connectionTimeoutMs,
			connectionTimeoutMs,
			false,
		),
	}
}

func (p *clientPool) GetSession() (tableSession, error) {
	session, err := p.pool.GetSession()
	if err != nil {
		return nil, err
	}
	if session == nil {
		return nil, errors.New("IoTDB returned a nil session")
	}
	return &clientSession{session: session}, nil
}

func (p *clientPool) Close() {
	p.pool.Close()
}

type clientSession struct {
	session client.ITableSession
}

func (s *clientSession) Insert(tablet *client.Tablet) error {
	return s.session.Insert(tablet)
}

func (s *clientSession) Query(sql string, timeout time.Duration) (queryResult, error) {
	timeoutMs := max(timeout.Milliseconds(), 1)
	result, err := s.session.ExecuteQueryStatement(sql, &timeoutMs)
	if err != nil {
		return nil, err
	}
	if result == nil {
		return nil, errors.New("IoTDB returned a nil query result")
	}
	return result, nil
}

func (s *clientSession) Close() error {
	return s.session.Close()
}
