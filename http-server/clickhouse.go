package httpserver

import (
	"context"
	"crypto/tls"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

const insertMetricsQuery = `INSERT INTO metrics.realtime_metric
    (namespace, service_name, metric_name, host, env, tag1, tag2, tag3, tag4, tag5,
     sum, count, min, p50, p99, p995, max, histogram_overflow_count, timestamp)`

var (
	errInvalidQuery  = errors.New("invalid query")
	errQueryRowLimit = errors.New("query exceeds the result row limit")
	// Native String parameters are read by ClickHouse in its escaped text format.
	parameterEscapes = strings.NewReplacer("\\", "\\\\", "\t", "\\t", "\n", "\\n", "\r", "\\r", "\x00", "\\0")
)

type ClickHouseConfig struct {
	Address, Username, Password              string
	ReadUsername, ReadPassword               string
	Secure                                   bool
	DialTimeout, WriteTimeout, ReadTimeout   time.Duration
	MaxOpenConns, MaxIdleConns, MaxQueryRows int
}

type ClickHouseStore struct {
	write, read driver.Conn
	cfg         ClickHouseConfig
}

func NewClickHouseStore(cfg ClickHouseConfig) (*ClickHouseStore, error) {
	if cfg.Address == "" || cfg.MaxQueryRows <= 0 || cfg.DialTimeout <= 0 || cfg.WriteTimeout <= 0 || cfg.ReadTimeout <= 0 {
		return nil, errors.New("ClickHouse address, positive timeouts and query row limit are required")
	}
	if cfg.ReadUsername == "" && cfg.ReadPassword != "" {
		return nil, errors.New("CLICKHOUSE_READ_PASSWORD requires CLICKHOUSE_READ_USER")
	}
	options := clickhouse.Options{
		Addr: []string{cfg.Address}, Auth: clickhouse.Auth{Username: cfg.Username, Password: cfg.Password},
		Compression: &clickhouse.Compression{Method: clickhouse.CompressionLZ4},
		DialTimeout: cfg.DialTimeout, ReadTimeout: max(cfg.ReadTimeout, cfg.WriteTimeout),
		MaxOpenConns: cfg.MaxOpenConns, MaxIdleConns: cfg.MaxIdleConns,
	}
	if cfg.Secure {
		options.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	write, err := clickhouse.Open(&options)
	if err != nil {
		return nil, err
	}
	read := write
	if cfg.ReadUsername != "" {
		readOptions := options
		readOptions.Auth = clickhouse.Auth{Username: cfg.ReadUsername, Password: cfg.ReadPassword}
		read, err = clickhouse.Open(&readOptions)
		if err != nil {
			return nil, errors.Join(err, write.Close())
		}
	}
	return &ClickHouseStore{write: write, read: read, cfg: cfg}, nil
}

func (s *ClickHouseStore) Ping(ctx context.Context) error {
	if err := s.write.Ping(ctx); err != nil {
		return err
	}
	if s.read != s.write {
		return s.read.Ping(ctx)
	}
	return nil
}

func (s *ClickHouseStore) Close() error {
	var readErr error
	if s.read != s.write {
		readErr = s.read.Close()
	}
	return errors.Join(readErr, s.write.Close())
}

func (s *ClickHouseStore) WriteBatch(ctx context.Context, b BatchPayload) error {
	ctx, cancel := context.WithTimeout(ctx, s.cfg.WriteTimeout)
	defer cancel()
	ctx = clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{
		"insert_deduplicate": 1, "insert_deduplication_token": b.FlushID,
	}))
	batch, err := s.write.PrepareBatch(ctx, insertMetricsQuery)
	if err != nil {
		return classifyWriteError(err)
	}
	defer batch.Close()
	for _, r := range b.Rows {
		var tags [5]string
		for i, tag := range r.Tags {
			tags[i] = *tag
		}
		err = batch.Append(b.Namespace, b.ServiceName, r.MetricName, b.Host, b.Env,
			tags[0], tags[1], tags[2], tags[3], tags[4], *r.Sum, r.Count, *r.Min, *r.P50, *r.P99, *r.P995, *r.Max,
			*r.HistogramOverflowCount, time.UnixMilli(*r.TimestampMS).UTC())
		if err != nil {
			return classifyWriteError(err)
		}
	}
	return classifyWriteError(batch.Send())
}

func (s *ClickHouseStore) ExecuteQuery(ctx context.Context, q QueryRequest) (QueryResult, error) {
	ctx, cancel := context.WithTimeout(ctx, s.cfg.ReadTimeout)
	defer cancel()
	ctx = clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{
		"readonly": 1, "max_result_rows": s.cfg.MaxQueryRows, "result_overflow_mode": "throw",
		"max_execution_time": int64(math.Ceil(s.cfg.ReadTimeout.Seconds())),
	}))
	args := make([]any, 0, len(q.Params))
	for name, value := range q.Params {
		if s, ok := value.(string); ok {
			value = parameterEscapes.Replace(s)
		}
		args = append(args, clickhouse.Named(name, value))
	}
	rows, err := s.read.Query(ctx, q.SQL, args...)
	if err != nil {
		return QueryResult{}, classifyQueryError(err)
	}
	defer rows.Close()
	types := rows.ColumnTypes()
	result := QueryResult{Columns: make([]Column, len(types)), Rows: make([][]any, 0)}
	for i, c := range types {
		result.Columns[i] = Column{Name: c.Name(), Type: c.DatabaseTypeName()}
	}
	for rows.Next() {
		if len(result.Rows) >= s.cfg.MaxQueryRows {
			return QueryResult{}, errQueryRowLimit
		}
		values := make([]any, len(types))
		for i, c := range types {
			values[i] = reflect.New(c.ScanType()).Interface()
		}
		if err := rows.Scan(values...); err != nil {
			return QueryResult{}, classifyQueryError(err)
		}
		for i, v := range values {
			values[i] = jsonValue(reflect.ValueOf(v).Elem())
		}
		result.Rows = append(result.Rows, values)
	}
	if err := rows.Err(); err != nil {
		return QueryResult{}, classifyQueryError(err)
	}
	result.RowCount = len(result.Rows)
	return result, nil
}

// Preserve types with native JSON representations (decimals, UUIDs, IPs).
// Visit nested values so arrays and nullable values use the same UTC/float rules.
func jsonValue(v reflect.Value) any {
	if !v.IsValid() {
		return nil
	}
	if (v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface) && v.IsNil() {
		return nil
	}
	switch x := v.Interface().(type) {
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	case *time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	case []byte:
		return x
	case json.Marshaler:
		return x
	case encoding.TextMarshaler:
		return x
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		return jsonValue(v.Elem())
	case reflect.Float32, reflect.Float64:
		if math.IsNaN(v.Float()) || math.IsInf(v.Float(), 0) {
			return nil
		}
	case reflect.Array, reflect.Slice:
		a := make([]any, v.Len())
		for i := range a {
			a[i] = jsonValue(v.Index(i))
		}
		return a
	case reflect.Map:
		m := make(map[string]any, v.Len())
		it := v.MapRange()
		for it.Next() {
			m[fmt.Sprint(it.Key().Interface())] = jsonValue(it.Value())
		}
		return m
	}
	return v.Interface()
}

// Classify Native exceptions by stable ClickHouse error code. Only reads
// expose SQL errors to the caller. All INSERT failures remain retryable.
func classifyWriteError(err error) error {
	var ex *clickhouse.Exception
	if errors.As(err, &ex) && (ex.Code == 159 || ex.Code == 209) { // TIMEOUT_EXCEEDED, SOCKET_TIMEOUT
		return fmt.Errorf("%w: %w", context.DeadlineExceeded, err)
	}
	return err
}

func classifyQueryError(err error) error {
	var ex *clickhouse.Exception
	if !errors.As(err, &ex) {
		return err
	}
	switch ex.Code {
	case 159, 209: // TIMEOUT_EXCEEDED, SOCKET_TIMEOUT
		return fmt.Errorf("%w: %w", context.DeadlineExceeded, err)
	case 76, 202, 210, 241, 242, 252, 279, 516: // storage, capacity, network, authentication
		return err
	case 158, 396:
		return fmt.Errorf("%w: %w", errQueryRowLimit, err)
	default:
		return fmt.Errorf("%w: %w", errInvalidQuery, err)
	}
}
