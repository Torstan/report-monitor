package httpserver

import (
	"context"
	"errors"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2"
)

func TestClassifyClickHouseErrors(t *testing.T) {
	for _, code := range []int32{159, 209} {
		err := classifyWriteError(&clickhouse.Exception{Code: code, Message: "timeout"})
		var ex *clickhouse.Exception
		if !errors.Is(err, context.DeadlineExceeded) || !errors.As(err, &ex) || ex.Code != code {
			t.Errorf("write code %d classified as %v", code, err)
		}
	}
	if err := classifyWriteError(&clickhouse.Exception{Code: 62, Message: "syntax"}); errors.Is(err, errInvalidQuery) {
		t.Errorf("write failure classified as invalid query: %v", err)
	}
	for _, tc := range []struct {
		code int32
		want error
	}{
		{159, context.DeadlineExceeded},
		{209, context.DeadlineExceeded},
		{158, errQueryRowLimit},
		{396, errQueryRowLimit},
		{164, errInvalidQuery},
	} {
		err := classifyQueryError(&clickhouse.Exception{Code: tc.code, Message: "msg"})
		var ex *clickhouse.Exception
		if !errors.Is(err, tc.want) || !errors.As(err, &ex) || ex.Code != tc.code {
			t.Errorf("query code %d classified as %v, want %v", tc.code, err, tc.want)
		}
	}
	infra := &clickhouse.Exception{Code: 516, Message: "auth"}
	if err := classifyQueryError(infra); err != infra {
		t.Errorf("infra error reclassified as %v", err)
	}
}
