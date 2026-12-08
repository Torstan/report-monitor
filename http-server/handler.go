package httpserver

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"math"
	"mime"
	"net"
	"net/http"
	"strconv"
	"time"
	"unicode/utf8"
)

type MetricsStore interface {
	WriteBatch(context.Context, BatchPayload) error
	ExecuteQuery(context.Context, QueryRequest) (QueryResult, error)
	Ping(context.Context) error
}

type BatchPayload struct {
	FlushID     string      `json:"flush_id"`
	Namespace   string      `json:"namespace"`
	ServiceName string      `json:"service_name"`
	Host        string      `json:"host"`
	Env         string      `json:"env"`
	Rows        []MetricRow `json:"rows"`
}

// Pointers distinguish a missing measurement from an observed zero.
type MetricRow struct {
	MetricName             string    `json:"metric_name"`
	Tags                   []*string `json:"tags"`
	Sum                    *int64    `json:"sum"`
	Count                  int64     `json:"count"`
	Min                    *int64    `json:"min"`
	P50                    *int64    `json:"p50"`
	P99                    *int64    `json:"p99"`
	P995                   *int64    `json:"p995"`
	Max                    *int64    `json:"max"`
	HistogramOverflowCount *int64    `json:"histogram_overflow_count"`
	TimestampMS            *int64    `json:"timestamp_ms_utc"`
}

func (b *BatchPayload) validate(maxRows int) error {
	if b.FlushID == "" || b.Namespace == "" || b.ServiceName == "" {
		return errors.New("flush_id, namespace and service_name are required")
	}
	if len(b.Rows) == 0 || len(b.Rows) > maxRows {
		return errors.New("batch row count outside allowed range")
	}
	for _, r := range b.Rows {
		if r.MetricName == "" || len(r.Tags) > 5 || r.Count <= 0 {
			return errors.New("row requires a metric name, at most five tags and a positive count")
		}
		for _, tag := range r.Tags {
			if tag == nil {
				return errors.New("tags must be strings")
			}
		}
		for _, n := range [...]*int64{r.Sum, r.Min, r.P50, r.P99, r.P995, r.Max, r.HistogramOverflowCount, r.TimestampMS} {
			if n == nil || *n < 0 {
				return errors.New("row measurements and timestamp_ms_utc must be nonnegative integers")
			}
		}
		if *r.TimestampMS > maxTimestampMS {
			return errors.New("timestamp_ms_utc exceeds supported range")
		}
		if *r.Max < *r.Min {
			return errors.New("max must be at least min")
		}
	}
	return nil
}

type QueryRequest struct {
	SQL    string         `json:"sql"`
	Params map[string]any `json:"params"`
}

type Column struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type QueryResult struct {
	Columns  []Column `json:"columns"`
	Rows     [][]any  `json:"rows"`
	RowCount int      `json:"row_count"`
}

type HandlerConfig struct {
	AuthToken    string
	MaxBodyBytes int64
	MaxBatchRows int
}

const DefaultMaxBodyBytes = 16 << 20
const DefaultMaxBatchRows = 10000
const maxQueryBodyBytes = 1 << 20

// Highest whole millisecond representable without int64 UnixNano overflow in ch-go (2262-04-11T23:47:16.854Z).
const maxTimestampMS = math.MaxInt64 / int64(time.Millisecond)

func NewHandler(store MetricsStore, cfg HandlerConfig) http.Handler {
	if cfg.MaxBodyBytes == 0 {
		cfg.MaxBodyBytes = DefaultMaxBodyBytes
	}
	if cfg.MaxBatchRows == 0 {
		cfg.MaxBatchRows = DefaultMaxBatchRows
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/metrics/batches", func(w http.ResponseWriter, r *http.Request) {
		var b BatchPayload
		if !readRequest(w, r, cfg.AuthToken, cfg.MaxBodyBytes, &b) {
			return
		}
		if err := b.validate(cfg.MaxBatchRows); err != nil {
			problem(w, 400, err.Error())
			return
		}
		if err := store.WriteBatch(r.Context(), b); err != nil {
			storeFailure(w, err)
			return
		}
		reply(w, 200, map[string]int{"accepted_rows": len(b.Rows)})
	})
	mux.HandleFunc("/v1/query", func(w http.ResponseWriter, r *http.Request) {
		var q QueryRequest
		if !readRequest(w, r, cfg.AuthToken, maxQueryBodyBytes, &q) {
			return
		}
		if err := q.prepare(); err != nil {
			problem(w, 400, err.Error())
			return
		}
		result, err := store.ExecuteQuery(r.Context(), q)
		if err != nil {
			storeFailure(w, err)
			return
		}
		reply(w, 200, result)
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if allowMethod(w, r, http.MethodGet) {
			reply(w, 200, map[string]string{"status": "ok"})
		}
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if !allowMethod(w, r, http.MethodGet) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := store.Ping(ctx); err != nil {
			problem(w, 503, "database unavailable")
			return
		}
		reply(w, 200, map[string]string{"status": "ok"})
	})
	return mux
}

func allowMethod(w http.ResponseWriter, r *http.Request, want string) bool {
	if r.Method == want {
		return true
	}
	w.Header().Set("Allow", want)
	problem(w, 405, "method not allowed")
	return false
}

func readRequest(w http.ResponseWriter, r *http.Request, token string, limit int64, dest any) bool {
	if !allowMethod(w, r, http.MethodPost) {
		return false
	}
	if token != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
		w.Header().Set("WWW-Authenticate", "Bearer")
		problem(w, 401, "invalid bearer token")
		return false
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		problem(w, 415, "expected application/json")
		return false
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			problem(w, 413, "request body too large")
		} else {
			problem(w, 400, "could not read request body")
		}
		return false
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if !validJSONText(body) || dec.Decode(dest) != nil || dec.Decode(new(json.RawMessage)) != io.EOF {
		problem(w, 400, "expected a single UTF-8 JSON object")
		return false
	}
	return true
}

// encoding/json replaces unpaired surrogate escapes with U+FFFD. Reject them
// before distinct metric names, tokens or query parameters can become equal.
func validJSONText(body []byte) bool {
	if !utf8.Valid(body) {
		return false
	}
	for {
		i := bytes.IndexByte(body, '\\')
		if i < 0 {
			return true
		}
		body = body[i+1:]
		if len(body) == 0 {
			return false
		}
		if body[0] != 'u' {
			body = body[1:]
			continue
		}
		if len(body) < 5 {
			return false
		}
		code, err := strconv.ParseUint(string(body[1:5]), 16, 16)
		if err != nil {
			return false
		}
		body = body[5:]
		switch {
		case code >= 0xdc00 && code <= 0xdfff:
			return false
		case code >= 0xd800 && code < 0xdc00:
			if len(body) < 6 || body[0] != '\\' || body[1] != 'u' {
				return false
			}
			low, err := strconv.ParseUint(string(body[2:6]), 16, 16)
			if err != nil || low < 0xdc00 || low > 0xdfff {
				return false
			}
			body = body[6:]
		}
	}
}

func storeFailure(w http.ResponseWriter, err error) {
	var timeout net.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded) || errors.As(err, &timeout) && timeout.Timeout():
		problem(w, 504, "database request timed out")
	case errors.Is(err, errQueryRowLimit):
		problem(w, 400, errQueryRowLimit.Error())
	case errors.Is(err, errInvalidQuery):
		problem(w, 400, "query rejected by ClickHouse")
	default:
		problem(w, 503, "database unavailable")
	}
}

func problem(w http.ResponseWriter, status int, message string) {
	reply(w, status, map[string]string{"error": message})
}

func reply(w http.ResponseWriter, status int, value any) {
	// Encode before committing 200 so an unsupported result cannot become a partial success.
	body, err := json.Marshal(value)
	if err != nil {
		status = http.StatusServiceUnavailable
		body = []byte(`{"error":"could not encode result"}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
