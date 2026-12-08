package httpserver

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

const validRow = `{"metric_name":"user_req","tags":["succ"],"sum":100,"count":2,"min":0,"p50":40,"p99":90,"p995":95,"max":100,"histogram_overflow_count":0,"timestamp_ms_utc":1756298100250}`
const validBatch = `{"flush_id":"flush","namespace":"ns","service_name":"svc","host":"worker","env":"dev","rows":[` + validRow + `]}`

type stubStore struct {
	batches []BatchPayload
	queries []QueryRequest
	err     error
}

func (s *stubStore) WriteBatch(_ context.Context, b BatchPayload) error {
	s.batches = append(s.batches, b)
	return s.err
}

func (s *stubStore) ExecuteQuery(_ context.Context, q QueryRequest) (QueryResult, error) {
	s.queries = append(s.queries, q)
	return QueryResult{Columns: []Column{{Name: "n", Type: "Int64"}}, Rows: [][]any{{int64(42)}}, RowCount: 1}, s.err
}

func (s *stubStore) Ping(context.Context) error { return s.err }

func request(h http.Handler, method, path, media, token, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Content-Type", media)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestBatchHTTPContract(t *testing.T) {
	store := new(stubStore)
	h := NewHandler(store, HandlerConfig{AuthToken: "key", MaxBodyBytes: 1024, MaxBatchRows: 1})
	write := func(body string) *httptest.ResponseRecorder {
		return request(h, "POST", "/v1/metrics/batches", "application/json; charset=utf-8", "key", body)
	}
	w := write(validBatch)
	if w.Code != 200 || strings.TrimSpace(w.Body.String()) != `{"accepted_rows":1}` || len(store.batches) != 1 {
		t.Fatalf("write = %d %s, batches %d", w.Code, w.Body, len(store.batches))
	}
	if w := write(strings.Replace(validBatch, `"timestamp_ms_utc":1756298100250`, `"timestamp_ms_utc":9223372036854`, 1)); w.Code != 200 {
		t.Fatalf("max supported timestamp got %d %s", w.Code, w.Body)
	}
	for _, edit := range [][2]string{
		{`"flush"`, `""`}, {`"ns"`, `""`}, {`"svc"`, `""`}, {`"user_req"`, `""`},
		{`["succ"]`, `["1","2","3","4","5","6"]`}, {`["succ"]`, `[null]`}, {`"count":2`, `"count":0`},
		{`"min":0`, `"min":101`}, {`"timestamp_ms_utc":1756298100250`, `"timestamp_ms_utc":null`},
		{`"timestamp_ms_utc":1756298100250`, `"timestamp_ms_utc":9223372036855`},
		{validRow, ""}, {validRow, validRow + "," + validRow},
	} {
		if w := write(strings.Replace(validBatch, edit[0], edit[1], 1)); w.Code != 400 {
			t.Errorf("change %q -> %q got %d", edit[0], edit[1], w.Code)
		}
	}
	for _, field := range []string{"sum", "min", "p50", "p99", "p995", "max", "histogram_overflow_count", "timestamp_ms_utc"} {
		var row map[string]any
		if err := json.Unmarshal([]byte(validRow), &row); err != nil {
			t.Fatal(err)
		}
		row[field] = -1
		b, _ := json.Marshal(row)
		if w := write(strings.Replace(validBatch, validRow, string(b), 1)); w.Code != 400 {
			t.Errorf("negative %s got %d", field, w.Code)
		}
	}
	for _, body := range []string{validBatch + " {}", strings.Replace(validBatch, "flush", "\xff", 1), "", "null"} {
		if w := write(body); w.Code != 400 {
			t.Errorf("invalid batch got %d", w.Code)
		}
	}
	if got := len(store.batches); got != 2 {
		t.Fatalf("forwarded %d batches", got)
	}
}

func TestQueryHTTPContract(t *testing.T) {
	store := new(stubStore)
	h := NewHandler(store, HandlerConfig{})
	post := func(body string) *httptest.ResponseRecorder {
		return request(h, "POST", "/v1/query", "application/json", "", body)
	}
	w := post(`{"sql":"SELECT @n, @label, @ok, @f;","params":{"n":9007199254740993,"label":"a'b","ok":true,"f":1.25}}`)
	if w.Code != 200 || len(store.queries) != 1 {
		t.Fatalf("query = %d %s", w.Code, w.Body)
	}
	q := store.queries[0]
	if !reflect.DeepEqual(q.Params, map[string]any{"n": int64(9007199254740993), "label": "a'b", "ok": true, "f": 1.25}) || strings.HasSuffix(q.SQL, ";") {
		t.Fatalf("query forwarded as %+v", q)
	}
	if strings.TrimSpace(w.Body.String()) != `{"columns":[{"name":"n","type":"Int64"}],"rows":[[42]],"row_count":1}` {
		t.Fatal(w.Body)
	}
	for _, body := range []string{`{"sql":""}`, `{"sql":"SELECT 1"}{}`, `{"sql":"CREATE TABLE metrics.example (n UInt8) ENGINE=Memory"}`, `{"sql":"SELECT 1; SELECT 2"}`} {
		if got := post(body).Code; got != 400 {
			t.Errorf("invalid query got %d", got)
		}
	}
	for _, v := range []string{"null", "[]", "{}", "9223372036854775808", "1e999"} {
		if got := post(`{"sql":"SELECT @v","params":{"v":` + v + `}}`).Code; got != 400 {
			t.Errorf("param %s got %d", v, got)
		}
	}
	if len(store.queries) != 1 {
		t.Fatal("invalid query forwarded")
	}
}

func TestJSONStringUnicode(t *testing.T) {
	store := new(stubStore)
	h := NewHandler(store, HandlerConfig{})
	for _, tc := range []struct {
		raw, want string
		status    int
	}{
		{`"\ud800"`, "", 400}, {`"\udc00"`, "", 400},
		{`"\ud83d\ude42"`, "🙂", 200}, {`"�"`, "�", 200}, {`"\\uD800"`, `\uD800`, 200},
	} {
		body := `{"sql":"SELECT @v","params":{"v":` + tc.raw + `}}`
		w := request(h, "POST", "/v1/query", "application/json", "", body)
		if w.Code != tc.status {
			t.Errorf("%s returned %d, want %d", tc.raw, w.Code, tc.status)
			continue
		}
		if tc.status == 200 && store.queries[len(store.queries)-1].Params["v"] != tc.want {
			t.Errorf("changed %s", tc.raw)
		}
	}
}

func TestHTTPFailureBoundaries(t *testing.T) {
	store := &stubStore{err: errors.New("private fixture details")}
	h := NewHandler(store, HandlerConfig{AuthToken: "key", MaxBodyBytes: 512})
	for _, path := range []string{"/v1/query", "/v1/metrics/batches"} {
		body := validBatch
		if path == "/v1/query" {
			body = `{"sql":"SELECT 1"}`
		}
		for _, tc := range []struct {
			method, media, token, body string
			status                     int
		}{
			{"POST", "application/json", "wrong", body, 401}, {"GET", "application/json", "key", "", 405},
			{"POST", "text/plain", "key", body, 415}, {"POST", "application/json", "key", strings.Repeat(" ", (1<<20)+1), 413},
			{"POST", "application/json", "key", body, 503},
		} {
			w := request(h, tc.method, path, tc.media, tc.token, tc.body)
			var problem struct{ Error string }
			if w.Code != tc.status || json.Unmarshal(w.Body.Bytes(), &problem) != nil || problem.Error == "" || strings.Contains(problem.Error, "private fixture") {
				t.Errorf("%s %s = %d %s, want %d and safe JSON", tc.method, path, w.Code, w.Body, tc.status)
			}
		}
	}
	if w := request(h, "GET", "/healthz", "", "", ""); w.Code != 200 {
		t.Fatal(w.Code)
	}
	if w := request(h, "GET", "/readyz", "", "", ""); w.Code != 503 {
		t.Fatal(w.Code)
	}
	store.err = nil
	if w := request(h, "GET", "/readyz", "", "", ""); w.Code != 200 {
		t.Fatal(w.Code)
	}
	store.err = context.DeadlineExceeded
	for _, tc := range []struct{ path, body string }{{"/v1/query", `{"sql":"SELECT 1"}`}, {"/v1/metrics/batches", validBatch}} {
		if w := request(h, "POST", tc.path, "application/json", "key", tc.body); w.Code != 504 {
			t.Errorf("%s timed out: %d", tc.path, w.Code)
		}
	}
	store.err = errQueryRowLimit
	if w := request(h, "POST", "/v1/query", "application/json", "key", `{"sql":"SELECT 1"}`); w.Code != 400 {
		t.Errorf("row limit returned %d", w.Code)
	}
	store.err = errInvalidQuery
	if w := request(h, "POST", "/v1/query", "application/json", "key", `{"sql":"SELECT 1"}`); w.Code != 400 {
		t.Errorf("invalid query returned %d", w.Code)
	}
}

func TestReadOnlySQL(t *testing.T) {
	for _, sql := range []string{"SELECT 1", "WITH 1 AS n SELECT n", "SHOW TABLES", "DESCRIBE TABLE metrics.realtime_metric", "desc t", "EXISTS TABLE t", "EXPLAIN SELECT 1",
		" /* greeting */ -- rest\n SELECT ';', 'isn''t;', 'a\\';', \"a;b\", `a;b`; -- trailing",
	} {
		got, _, err := readOnlyStatement(sql)
		if err != nil || strings.HasSuffix(got, ";") {
			t.Errorf("%q => %q, %v", sql, got, err)
		}
	}
	for _, sql := range []string{"", "-- SELECT 1", "/* SELECT */ DROP TABLE t", "SELECT 1; SELECT 2", "SELECT 1;;", "SELECT 'unfinished", "SELECT 1 /*", "SELECTED value"} {
		if _, _, err := readOnlyStatement(sql); err == nil {
			t.Errorf("accepted %q", sql)
		}
	}
}
