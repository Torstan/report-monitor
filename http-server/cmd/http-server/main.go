package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	api "report-api/http-server"
)

type config struct {
	address  string
	shutdown time.Duration
	db       api.ClickHouseConfig
	http     api.HandlerConfig
}

func readConfig() (config, error) {
	c := config{address: os.Getenv("LISTEN_ADDR"), shutdown: 10 * time.Second}
	if c.address == "" {
		c.address = ":8080"
	}
	c.http = api.HandlerConfig{AuthToken: os.Getenv("HTTP_AUTH_TOKEN"), MaxBatchRows: api.DefaultMaxBatchRows, MaxBodyBytes: api.DefaultMaxBodyBytes}
	c.db = api.ClickHouseConfig{
		Address: os.Getenv("CLICKHOUSE_ADDR"), Username: os.Getenv("CLICKHOUSE_USER"), Password: os.Getenv("CLICKHOUSE_PASSWORD"),
		ReadUsername: os.Getenv("CLICKHOUSE_READ_USER"), ReadPassword: os.Getenv("CLICKHOUSE_READ_PASSWORD"),
		DialTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, MaxOpenConns: 16, MaxQueryRows: 10000,
	}
	for name, dst := range map[string]*time.Duration{
		"CLICKHOUSE_DIAL_TIMEOUT": &c.db.DialTimeout, "CLICKHOUSE_WRITE_TIMEOUT": &c.db.WriteTimeout,
		"CLICKHOUSE_READ_TIMEOUT": &c.db.ReadTimeout, "SHUTDOWN_TIMEOUT": &c.shutdown,
	} {
		if v := os.Getenv(name); v != "" {
			d, err := time.ParseDuration(v)
			if err != nil || d <= 0 {
				return c, fmt.Errorf("%s must be a positive duration", name)
			}
			*dst = d
		}
	}
	for name, dst := range map[string]*int{"CLICKHOUSE_MAX_OPEN_CONNS": &c.db.MaxOpenConns, "MAX_BATCH_ROWS": &c.http.MaxBatchRows, "MAX_QUERY_ROWS": &c.db.MaxQueryRows} {
		if v := os.Getenv(name); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n <= 0 {
				return c, fmt.Errorf("%s must be a positive integer", name)
			}
			*dst = n
		}
	}
	c.db.MaxIdleConns = min(5, c.db.MaxOpenConns)
	if v := os.Getenv("MAX_BODY_BYTES"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n <= 0 {
			return c, errors.New("MAX_BODY_BYTES must be a positive integer")
		}
		c.http.MaxBodyBytes = n
	}
	if v := os.Getenv("CLICKHOUSE_SECURE"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return c, errors.New("CLICKHOUSE_SECURE must be a boolean")
		}
		c.db.Secure = b
	}
	return c, nil
}

func run(ctx context.Context) (err error) {
	cfg, err := readConfig()
	if err != nil {
		return err
	}
	store, err := api.NewClickHouseStore(cfg.db)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, store.Close()) }()
	server := &http.Server{
		Addr: cfg.address, Handler: api.NewHandler(store, cfg.http),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second,
		WriteTimeout: 35*time.Second + max(cfg.db.ReadTimeout, cfg.db.WriteTimeout), IdleTimeout: 90 * time.Second,
	}
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
	}
	drain, cancel := context.WithTimeout(context.Background(), cfg.shutdown)
	defer cancel()
	err = server.Shutdown(drain)
	if err != nil {
		err = errors.Join(err, server.Close())
	}
	if serveErr := <-done; !errors.Is(serveErr, http.ErrServerClosed) {
		err = errors.Join(err, serveErr)
	}
	return err
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}
