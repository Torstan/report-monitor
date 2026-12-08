//go:build integration

package httpserver

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

func TestClickHouseOverHTTP(t *testing.T) {
	addr := os.Getenv("CLICKHOUSE_TEST_ADDR")
	if addr == "" {
		t.Skip("set CLICKHOUSE_TEST_ADDR to the local fixture")
	}
	cfg := ClickHouseConfig{Address: addr, Username: "reporter", Password: "reporter_demo",
		ReadUsername: os.Getenv("CLICKHOUSE_READ_USER"), ReadPassword: os.Getenv("CLICKHOUSE_READ_PASSWORD"),
		DialTimeout: 3 * time.Second, WriteTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, MaxQueryRows: 6, MaxOpenConns: 4, MaxIdleConns: 2}
	store, err := NewClickHouseStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	server := httptest.NewServer(NewHandler(store, HandlerConfig{}))
	t.Cleanup(server.Close)
	post := func(t *testing.T, path string, input any, want int) []byte {
		t.Helper()
		body, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		res, err := server.Client().Post(server.URL+path, "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		output, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != want {
			t.Fatalf("%s: status=%d body=%s, read error=%v, want %d", path, res.StatusCode, output, err, want)
		}
		return output
	}
	query := func(sql string, params map[string]any) QueryResult {
		t.Helper()
		body := post(t, "/v1/query", map[string]any{"sql": sql, "params": params}, 200)
		var result QueryResult
		dec := json.NewDecoder(bytes.NewReader(body))
		dec.UseNumber()
		if err := dec.Decode(&result); err != nil {
			t.Fatal(err)
		}
		if len(result.Rows) != result.RowCount || result.Rows == nil || len(result.Columns) == 0 {
			t.Fatalf("invalid query envelope: %s", body)
		}
		return result
	}
	ns := "test-" + rand.Text()
	stamp := time.Now().UTC().Truncate(time.Minute).Add(-time.Minute).Add(250 * time.Millisecond)
	params := map[string]any{"ns": ns, "lo": stamp.UnixMilli(), "hi": stamp.UnixMilli() + 1}
	// These fixture values are independent of the server's row decoder.
	row := func(name, result, tag string, sum, count, min, p50, p99, p995, max, over, ms int64) map[string]any {
		return map[string]any{"metric_name": name, "tags": []string{result, tag}, "sum": sum, "count": count, "min": min, "p50": p50, "p99": p99, "p995": p995, "max": max, "histogram_overflow_count": over, "timestamp_ms_utc": ms}
	}
	ms := stamp.UnixMilli()
	batch := map[string]any{"flush_id": rand.Text(), "namespace": ns, "service_name": "test-report-server", "host": "integration-host", "env": "dev",
		"rows": []any{row("user_req", "succ", "a", 100, 2, 10, 40, 90, 95, 100, 0, ms), row("user_req", "succ", "b", 900, 3, 20, 180, 200, 250, 500, 0, ms),
			row("user_req", "fail", "timeout", 0, 1, 0, 1, 1, 1, 0, 0, ms), row("overflow", "succ", "", 100000001, 1, 100000001, 100000000, 100000000, 100000000, 100000001, 1, ms+500)}}
	write := func(t *testing.T) {
		t.Helper()
		if out := post(t, "/v1/metrics/batches", batch, 200); strings.TrimSpace(string(out)) != `{"accepted_rows":4}` {
			t.Fatalf("ack %s", out)
		}
	}
	t.Run("concurrent replay", func(t *testing.T) {
		for i := range 2 {
			t.Run(fmt.Sprint(i), func(t *testing.T) { t.Parallel(); write(t) })
		}
	})
	batch["flush_id"] = rand.Text()
	write(t)
	assertRows := func(result QueryResult, want string) {
		t.Helper()
		body, err := json.Marshal(result.Rows)
		if err != nil || string(body) != want {
			t.Fatalf("rows %s, want %s (%v)", body, want, err)
		}
	}
	assertRows(query("SELECT count(),sum(histogram_overflow_count),min(sum),any(host),any(env),any(tag5) FROM metrics.realtime_metric WHERE namespace=@ns", map[string]any{"ns": ns}), `[[8,2,0,"integration-host","dev",""]]`)
	assertRows(query("SELECT count() FROM metrics.realtime_metric WHERE namespace=@ns AND timestamp>=fromUnixTimestamp64Milli(@lo) AND timestamp<fromUnixTimestamp64Milli(@hi)", params), `[[6]]`)
	assertRows(query("SELECT number FROM numbers(0)", nil), "[]")
	label := "C:\\tmp\\a\\N\tline\nreturn\rnul\x00 café'\\"
	if got := query("SELECT @label", map[string]any{"label": label}).Rows; len(got) != 1 || len(got[0]) != 1 || got[0][0] != label {
		t.Fatalf("string parameter round trip = %q, want %q", got, label)
	}
	post(t, "/v1/query", map[string]any{"sql": "SELECT @n, @missing", "params": map[string]int{"n": 1}}, 400)
	// JSON literals and ClickHouse heredocs containing punctuation are ordinary data.
	assertRows(query(`SELECT @n, '{"k":1}', $text$a;b@ignored$text$`, map[string]any{"n": int64(7)}), `[[7,"{\"k\":1}","a;b@ignored"]]`)
	if cfg.ReadUsername != "" {
		assertRows(query("SELECT currentUser()", nil), fmt.Sprintf("[[%q]]", cfg.ReadUsername))
	}
	result := query("SELECT @n AS n, @s AS s, [toFloat64('nan'), toFloat64('inf')], CAST(NULL AS Nullable(Float64)), getSetting('readonly')", map[string]any{"n": int64(9007199254740993), "s": "a';b"})
	assertRows(result, `[[9007199254740993,"a';b",[null,null],null,1]]`)
	if result.Columns[0].Name != "n" || result.Columns[0].Type != "Int64" {
		t.Fatal(result.Columns)
	}
	for _, sql := range []string{"SELECT number FROM numbers(7)", "SELECT missing_column FROM system.one", "INSERT INTO metrics.realtime_metric (count) VALUES (1)"} {
		post(t, "/v1/query", map[string]string{"sql": sql}, 400)
	}

	grafana, err := os.ReadFile("../grafana.sql")
	if err != nil {
		t.Fatal(err)
	}
	var statements []string
	var statement strings.Builder
	for _, line := range strings.Split(string(grafana), "\n") {
		statement.WriteString(line + "\n")
		if strings.HasSuffix(line, ";") {
			sql := strings.ReplaceAll(statement.String(), "$__timeFilter_ms(timestamp)", "(timestamp>=fromUnixTimestamp64Milli(@lo) AND timestamp<fromUnixTimestamp64Milli(@hi))")
			statements = append(statements, strings.ReplaceAll(sql, "'service'", "@ns"))
			statement.Reset()
		}
	}
	if len(statements) != 4 {
		t.Fatalf("got %d dashboard queries", len(statements))
	}
	// Both rows with distinct batch IDs count. The identical token replay does not.
	at := stamp.Format(time.RFC3339Nano)
	want := []any{
		[][]any{{at, 0.2}}, [][]any{{at, "fail", 2.0 / 60}, {at, "succ", 10.0 / 60}},
		[][]any{{at, 0.01, 0.2, 0.11, 0.145, 0.1725, 0.5}}, [][]any{{at, "timeout", 2.0 / 60}},
	}
	for i, sql := range statements {
		result := query(sql, params)
		b, err := json.Marshal(want[i])
		if err != nil {
			t.Fatal(err)
		}
		assertRows(result, string(b))
	}
	// Query calls use the restricted database execution context even without the HTTP guard.
	_, err = store.ExecuteQuery(context.Background(), QueryRequest{SQL: "INSERT INTO metrics.realtime_metric (count) SELECT 1 WHERE 0"})
	var rejected *clickhouse.Exception
	if !errors.As(err, &rejected) || (rejected.Code != 164 && rejected.Code != 497) {
		t.Fatalf("expected READONLY or ACCESS_DENIED from the database, got %v", err)
	}
	// Reject timestamps beyond ch-go's int64 UnixNano limit (2262-04-11) instead of wrapping them.
	future := time.Date(2263, 4, 1, 0, 0, 0, 123000000, time.UTC)
	batch["flush_id"] = rand.Text()
	batch["rows"] = []any{row("future", "", "", 1, 1, 1, 1, 1, 1, 1, 0, future.UnixMilli())}
	post(t, "/v1/metrics/batches", batch, 400)
	assertRows(query("SELECT count() FROM metrics.realtime_metric WHERE namespace=@ns AND metric_name='future'", params), `[[0]]`)
}
