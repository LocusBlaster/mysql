// Go MySQL Driver - A MySQL-Driver for Go's database/sql package
//
// Copyright 2024 The Go-MySQL-Driver Authors. All rights reserved.
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this file,
// You can obtain one at http://mozilla.org/MPL/2.0/.

package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestNoopTracer(t *testing.T) {
	tracer := NoopTracer{}
	ctx := context.Background()

	ctx = tracer.TraceQueryStart(ctx, QueryInfo{
		Query:        "SELECT 1",
		Args:         []any{},
		Database:     "test",
		IsPrepared:   false,
		ConnectionID: 1,
		StartTime:    time.Now(),
	})

	if ctx != context.Background() {
		t.Error("NoopTracer should return the same context")
	}

	tracer.TraceQueryEnd(ctx, QueryResult{
		Duration:     time.Second,
		Error:        nil,
		RowsAffected: 0,
		LastInsertID: 0,
	})
}

func TestFuncTracerNilCallbacks(t *testing.T) {
	tracer := FuncTracer{
		OnStart: nil,
		OnEnd:   nil,
	}

	ctx := context.Background()
	ctx = tracer.TraceQueryStart(ctx, QueryInfo{})
	tracer.TraceQueryEnd(ctx, QueryResult{})
}

type testContextKey string

func TestFuncTracerWithCallbacks(t *testing.T) {
	var startCalled, endCalled bool
	var capturedInfo QueryInfo
	var capturedResult QueryResult

	tracer := FuncTracer{
		OnStart: func(ctx context.Context, info QueryInfo) context.Context {
			startCalled = true
			capturedInfo = info
			return context.WithValue(ctx, testContextKey("traceID"), "test-123")
		},
		OnEnd: func(ctx context.Context, result QueryResult) {
			endCalled = true
			capturedResult = result
			if ctx.Value(testContextKey("traceID")) != "test-123" {
				t.Error("Context not properly propagated")
			}
		},
	}

	ctx := context.Background()
	info := QueryInfo{
		Query:        "SELECT * FROM users WHERE id = ?",
		Args:         []any{42},
		Database:     "testdb",
		IsPrepared:   false,
		ConnectionID: 123,
		StartTime:    time.Now(),
	}

	ctx = tracer.TraceQueryStart(ctx, info)

	if !startCalled {
		t.Error("OnStart callback was not called")
	}
	if capturedInfo.Query != info.Query {
		t.Errorf("Expected query %q, got %q", info.Query, capturedInfo.Query)
	}
	if len(capturedInfo.Args) != 1 || capturedInfo.Args[0] != 42 {
		t.Error("Arguments not captured correctly")
	}

	result := QueryResult{
		Duration:     100 * time.Millisecond,
		Error:        nil,
		RowsAffected: 5,
		LastInsertID: 100,
	}

	tracer.TraceQueryEnd(ctx, result)

	if !endCalled {
		t.Error("OnEnd callback was not called")
	}
	if capturedResult.Duration != result.Duration {
		t.Errorf("Expected duration %v, got %v", result.Duration, capturedResult.Duration)
	}
	if capturedResult.RowsAffected != 5 {
		t.Error("RowsAffected not captured correctly")
	}
}

func TestTracerOptionNil(t *testing.T) {
	cfg := NewConfig()
	err := cfg.Apply(TracerOption(nil))

	if err != nil {
		t.Errorf("TracerOption with nil should not return error: %v", err)
	}

	if _, ok := cfg.tracer.(NoopTracer); !ok {
		t.Error("TracerOption with nil should set NoopTracer")
	}
}

func TestTracerOptionWithTracer(t *testing.T) {
	cfg := NewConfig()
	tracer := FuncTracer{
		OnStart: func(ctx context.Context, info QueryInfo) context.Context {
			return ctx
		},
	}

	err := cfg.Apply(TracerOption(tracer))

	if err != nil {
		t.Errorf("TracerOption should not return error: %v", err)
	}

	if _, ok := cfg.tracer.(FuncTracer); !ok {
		t.Error("TracerOption should set FuncTracer")
	}
}

func TestQueryTracingWithExecContext(t *testing.T) {
	if !available {
		t.Skip("MySQL server not available")
	}

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	_, err = db.Exec("CREATE TABLE IF NOT EXISTS test_tracer_exec (id INT PRIMARY KEY, name VARCHAR(50))")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP TABLE IF EXISTS test_tracer_exec")

	var mu sync.Mutex
	var queries []QueryInfo
	var results []QueryResult

	tracer := FuncTracer{
		OnStart: func(ctx context.Context, info QueryInfo) context.Context {
			mu.Lock()
			queries = append(queries, info)
			mu.Unlock()
			return ctx
		},
		OnEnd: func(ctx context.Context, result QueryResult) {
			mu.Lock()
			results = append(results, result)
			mu.Unlock()
		},
	}

	cfg, err := ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}

	if err := cfg.Apply(TracerOption(tracer)); err != nil {
		t.Fatal(err)
	}

	connector, err := NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}

	tracedDB := sql.OpenDB(connector)
	defer tracedDB.Close()

	result, err := tracedDB.ExecContext(context.Background(), "INSERT INTO test_tracer_exec (id, name) VALUES (?, ?)", 1, "Alice")
	if err != nil {
		t.Fatal(err)
	}

	rows, err := result.RowsAffected()
	if err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Errorf("Expected 1 row affected, got %d", rows)
	}

	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	if len(queries) == 0 {
		t.Fatal("No queries were traced")
	}

	if len(results) == 0 {
		t.Fatal("No results were traced")
	}

	lastQuery := queries[len(queries)-1]
	if lastQuery.Query != "INSERT INTO test_tracer_exec (id, name) VALUES (?, ?)" {
		t.Errorf("Unexpected query: %s", lastQuery.Query)
	}
	if len(lastQuery.Args) != 2 {
		t.Errorf("Expected 2 args, got %d", len(lastQuery.Args))
	}
	if lastQuery.IsPrepared {
		t.Error("Query should not be marked as prepared")
	}
	if lastQuery.Database != dbname {
		t.Errorf("Expected database %s, got %s", dbname, lastQuery.Database)
	}
	if lastQuery.ConnectionID == 0 {
		t.Error("ConnectionID should be set")
	}

	lastResult := results[len(results)-1]
	if lastResult.Error != nil {
		t.Errorf("Expected no error, got %v", lastResult.Error)
	}
	if lastResult.RowsAffected != 1 {
		t.Errorf("Expected 1 row affected, got %d", lastResult.RowsAffected)
	}
	if lastResult.Duration == 0 {
		t.Error("Duration should be set")
	}
}

func TestQueryTracingWithQueryContext(t *testing.T) {
	if !available {
		t.Skip("MySQL server not available")
	}

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	_, err = db.Exec("CREATE TABLE IF NOT EXISTS test_tracer_query (id INT PRIMARY KEY, value INT)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP TABLE IF EXISTS test_tracer_query")

	_, err = db.Exec("INSERT INTO test_tracer_query (id, value) VALUES (1, 100), (2, 200)")
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var queries []QueryInfo
	var results []QueryResult

	tracer := FuncTracer{
		OnStart: func(ctx context.Context, info QueryInfo) context.Context {
			mu.Lock()
			queries = append(queries, info)
			mu.Unlock()
			return ctx
		},
		OnEnd: func(ctx context.Context, result QueryResult) {
			mu.Lock()
			results = append(results, result)
			mu.Unlock()
		},
	}

	cfg, err := ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}

	if err := cfg.Apply(TracerOption(tracer)); err != nil {
		t.Fatal(err)
	}

	connector, err := NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}

	tracedDB := sql.OpenDB(connector)
	defer tracedDB.Close()

	rows, err := tracedDB.QueryContext(context.Background(), "SELECT id, value FROM test_tracer_query WHERE id = ?", 1)
	if err != nil {
		t.Fatal(err)
	}

	var id, value int
	if rows.Next() {
		if err := rows.Scan(&id, &value); err != nil {
			t.Fatal(err)
		}
	}
	rows.Close()

	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	if len(queries) == 0 {
		t.Fatal("No queries were traced")
	}

	if len(results) == 0 {
		t.Fatal("No results were traced")
	}

	lastQuery := queries[len(queries)-1]
	if lastQuery.Query != "SELECT id, value FROM test_tracer_query WHERE id = ?" {
		t.Errorf("Unexpected query: %s", lastQuery.Query)
	}
	if lastQuery.ConnectionID == 0 {
		t.Error("ConnectionID should be set")
	}

	lastResult := results[len(results)-1]
	if lastResult.Error != nil {
		t.Errorf("Expected no error, got %v", lastResult.Error)
	}
	if lastResult.Duration == 0 {
		t.Error("Duration should be set")
	}
}

func TestQueryTracingWithPreparedStatement(t *testing.T) {
	if !available {
		t.Skip("MySQL server not available")
	}

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	_, err = db.Exec("CREATE TABLE IF NOT EXISTS test_tracer_prepared (id INT PRIMARY KEY, data VARCHAR(100))")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP TABLE IF EXISTS test_tracer_prepared")

	var mu sync.Mutex
	var queries []QueryInfo
	var results []QueryResult

	tracer := FuncTracer{
		OnStart: func(ctx context.Context, info QueryInfo) context.Context {
			mu.Lock()
			queries = append(queries, info)
			mu.Unlock()
			return ctx
		},
		OnEnd: func(ctx context.Context, result QueryResult) {
			mu.Lock()
			results = append(results, result)
			mu.Unlock()
		},
	}

	cfg, err := ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}

	if err := cfg.Apply(TracerOption(tracer)); err != nil {
		t.Fatal(err)
	}

	connector, err := NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}

	tracedDB := sql.OpenDB(connector)
	defer tracedDB.Close()

	stmt, err := tracedDB.PrepareContext(context.Background(), "INSERT INTO test_tracer_prepared (id, data) VALUES (?, ?)")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()

	result, err := stmt.ExecContext(context.Background(), 10, "test data")
	if err != nil {
		t.Fatal(err)
	}

	rows, err := result.RowsAffected()
	if err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Errorf("Expected 1 row affected, got %d", rows)
	}

	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	if len(queries) == 0 {
		t.Fatal("No queries were traced")
	}

	if len(results) == 0 {
		t.Fatal("No results were traced")
	}

	lastQuery := queries[len(queries)-1]
	if lastQuery.Query != "INSERT INTO test_tracer_prepared (id, data) VALUES (?, ?)" {
		t.Errorf("Unexpected query: %s", lastQuery.Query)
	}
	if !lastQuery.IsPrepared {
		t.Error("Query should be marked as prepared")
	}
	if len(lastQuery.Args) != 2 {
		t.Errorf("Expected 2 args, got %d", len(lastQuery.Args))
	}
	if lastQuery.ConnectionID == 0 {
		t.Error("ConnectionID should be set")
	}

	lastResult := results[len(results)-1]
	if lastResult.Error != nil {
		t.Errorf("Expected no error, got %v", lastResult.Error)
	}
	if lastResult.RowsAffected != 1 {
		t.Errorf("Expected 1 row affected, got %d", lastResult.RowsAffected)
	}
}

func TestQueryTracingWithPreparedQuery(t *testing.T) {
	if !available {
		t.Skip("MySQL server not available")
	}

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	_, err = db.Exec("CREATE TABLE IF NOT EXISTS test_tracer_prep_query (id INT, name VARCHAR(50))")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP TABLE IF EXISTS test_tracer_prep_query")

	_, err = db.Exec("INSERT INTO test_tracer_prep_query VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Charlie')")
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var queries []QueryInfo
	var results []QueryResult

	tracer := FuncTracer{
		OnStart: func(ctx context.Context, info QueryInfo) context.Context {
			mu.Lock()
			queries = append(queries, info)
			mu.Unlock()
			return ctx
		},
		OnEnd: func(ctx context.Context, result QueryResult) {
			mu.Lock()
			results = append(results, result)
			mu.Unlock()
		},
	}

	cfg, err := ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}

	if err := cfg.Apply(TracerOption(tracer)); err != nil {
		t.Fatal(err)
	}

	connector, err := NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}

	tracedDB := sql.OpenDB(connector)
	defer tracedDB.Close()

	stmt, err := tracedDB.PrepareContext(context.Background(), "SELECT id, name FROM test_tracer_prep_query WHERE id > ?")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()

	rows, err := stmt.QueryContext(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}

	count := 0
	for rows.Next() {
		var id int
		var name string
		if err := rows.Scan(&id, &name); err != nil {
			t.Fatal(err)
		}
		count++
	}
	rows.Close()

	if count != 2 {
		t.Errorf("Expected 2 rows, got %d", count)
	}

	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	if len(queries) == 0 {
		t.Fatal("No queries were traced")
	}

	if len(results) == 0 {
		t.Fatal("No results were traced")
	}

	lastQuery := queries[len(queries)-1]
	if lastQuery.Query != "SELECT id, name FROM test_tracer_prep_query WHERE id > ?" {
		t.Errorf("Unexpected query: %s", lastQuery.Query)
	}
	if !lastQuery.IsPrepared {
		t.Error("Query should be marked as prepared")
	}
}

func TestQueryTracingError(t *testing.T) {
	if !available {
		t.Skip("MySQL server not available")
	}

	var mu sync.Mutex
	var queries []QueryInfo
	var results []QueryResult

	tracer := FuncTracer{
		OnStart: func(ctx context.Context, info QueryInfo) context.Context {
			mu.Lock()
			queries = append(queries, info)
			mu.Unlock()
			return ctx
		},
		OnEnd: func(ctx context.Context, result QueryResult) {
			mu.Lock()
			results = append(results, result)
			mu.Unlock()
		},
	}

	cfg, err := ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}

	if err := cfg.Apply(TracerOption(tracer)); err != nil {
		t.Fatal(err)
	}

	connector, err := NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}

	tracedDB := sql.OpenDB(connector)
	defer tracedDB.Close()

	_, err = tracedDB.ExecContext(context.Background(), "SELECT * FROM nonexistent_table_xyz")
	if err == nil {
		t.Fatal("Expected error for invalid query")
	}

	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	if len(queries) == 0 {
		t.Fatal("No queries were traced")
	}

	if len(results) == 0 {
		t.Fatal("No results were traced")
	}

	lastResult := results[len(results)-1]
	if lastResult.Error == nil {
		t.Error("Expected error to be traced")
	}
}

func TestQueryTracingConcurrent(t *testing.T) {
	if !available {
		t.Skip("MySQL server not available")
	}

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	_, err = db.Exec("CREATE TABLE IF NOT EXISTS test_tracer_concurrent (id INT PRIMARY KEY, val INT)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP TABLE IF EXISTS test_tracer_concurrent")

	var mu sync.Mutex
	var queryCount int
	var resultCount int

	tracer := FuncTracer{
		OnStart: func(ctx context.Context, info QueryInfo) context.Context {
			mu.Lock()
			queryCount++
			mu.Unlock()
			return ctx
		},
		OnEnd: func(ctx context.Context, result QueryResult) {
			mu.Lock()
			resultCount++
			mu.Unlock()
		},
	}

	cfg, err := ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}

	if err := cfg.Apply(TracerOption(tracer)); err != nil {
		t.Fatal(err)
	}

	connector, err := NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}

	tracedDB := sql.OpenDB(connector)
	defer tracedDB.Close()

	const numGoroutines = 10
	var wg sync.WaitGroup
	wg.Add(numGoroutines)

	for i := 0; i < numGoroutines; i++ {
		go func(id int) {
			defer wg.Done()
			_, err := tracedDB.ExecContext(context.Background(), "INSERT INTO test_tracer_concurrent (id, val) VALUES (?, ?)", id, id*10)
			if err != nil {
				t.Logf("Error inserting: %v", err)
			}
		}(i)
	}

	wg.Wait()
	time.Sleep(200 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	if queryCount != numGoroutines {
		t.Errorf("Expected %d queries, got %d", numGoroutines, queryCount)
	}

	if resultCount != numGoroutines {
		t.Errorf("Expected %d results, got %d", numGoroutines, resultCount)
	}
}

func TestQueryTracingContextPropagation(t *testing.T) {
	if !available {
		t.Skip("MySQL server not available")
	}

	type contextKey string
	const traceIDKey contextKey = "traceID"

	var mu sync.Mutex
	var capturedTraceID string

	tracer := FuncTracer{
		OnStart: func(ctx context.Context, info QueryInfo) context.Context {
			return context.WithValue(ctx, traceIDKey, "trace-abc-123")
		},
		OnEnd: func(ctx context.Context, result QueryResult) {
			mu.Lock()
			if id, ok := ctx.Value(traceIDKey).(string); ok {
				capturedTraceID = id
			}
			mu.Unlock()
		},
	}

	cfg, err := ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}

	if err := cfg.Apply(TracerOption(tracer)); err != nil {
		t.Fatal(err)
	}

	connector, err := NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}

	tracedDB := sql.OpenDB(connector)
	defer tracedDB.Close()

	_, err = tracedDB.ExecContext(context.Background(), "SELECT 1")
	if err != nil {
		t.Fatal(err)
	}

	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	if capturedTraceID != "trace-abc-123" {
		t.Errorf("Context not properly propagated, got: %s", capturedTraceID)
	}
}

func TestQueryTracingLastInsertID(t *testing.T) {
	if !available {
		t.Skip("MySQL server not available")
	}

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	_, err = db.Exec("CREATE TABLE IF NOT EXISTS test_tracer_insert_id (id INT AUTO_INCREMENT PRIMARY KEY, data VARCHAR(50))")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP TABLE IF EXISTS test_tracer_insert_id")

	var mu sync.Mutex
	var lastInsertID int64

	tracer := FuncTracer{
		OnEnd: func(ctx context.Context, result QueryResult) {
			mu.Lock()
			lastInsertID = result.LastInsertID
			mu.Unlock()
		},
	}

	cfg, err := ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}

	if err := cfg.Apply(TracerOption(tracer)); err != nil {
		t.Fatal(err)
	}

	connector, err := NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}

	tracedDB := sql.OpenDB(connector)
	defer tracedDB.Close()

	result, err := tracedDB.ExecContext(context.Background(), "INSERT INTO test_tracer_insert_id (data) VALUES (?)", "test")
	if err != nil {
		t.Fatal(err)
	}

	expectedID, err := result.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}

	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	if lastInsertID != expectedID {
		t.Errorf("Expected LastInsertID %d, got %d", expectedID, lastInsertID)
	}
}

func TestTracerThreadSafety(t *testing.T) {
	var startCount, endCount int32

	tracer := FuncTracer{
		OnStart: func(ctx context.Context, info QueryInfo) context.Context {
			// Simulate some processing
			time.Sleep(time.Millisecond)
			atomicAdd := func(addr *int32, delta int32) int32 {
				for {
					old := *addr
					if compareAndSwap(addr, old, old+delta) {
						return old + delta
					}
				}
			}
			atomicAdd(&startCount, 1)
			return ctx
		},
		OnEnd: func(ctx context.Context, result QueryResult) {
			time.Sleep(time.Millisecond)
			atomicAdd := func(addr *int32, delta int32) int32 {
				for {
					old := *addr
					if compareAndSwap(addr, old, old+delta) {
						return old + delta
					}
				}
			}
			atomicAdd(&endCount, 1)
		},
	}

	const numCalls = 50
	var wg sync.WaitGroup
	wg.Add(numCalls)

	for i := 0; i < numCalls; i++ {
		go func(id int) {
			defer wg.Done()
			ctx := context.Background()
			info := QueryInfo{
				Query:        fmt.Sprintf("SELECT %d", id),
				ConnectionID: uint64(id),
				StartTime:    time.Now(),
			}
			ctx = tracer.TraceQueryStart(ctx, info)
			tracer.TraceQueryEnd(ctx, QueryResult{Duration: time.Millisecond})
		}(i)
	}

	wg.Wait()

	if startCount != numCalls {
		t.Errorf("Expected %d start calls, got %d", numCalls, startCount)
	}
	if endCount != numCalls {
		t.Errorf("Expected %d end calls, got %d", numCalls, endCount)
	}
}

func compareAndSwap(addr *int32, old, new int32) bool {
	return *addr == old && func() bool { *addr = new; return true }()
}

func TestConnectionIDCaching(t *testing.T) {
	if !available {
		t.Skip("MySQL server not available")
	}

	var mu sync.Mutex
	var connectionIDs []uint64

	tracer := FuncTracer{
		OnStart: func(ctx context.Context, info QueryInfo) context.Context {
			mu.Lock()
			connectionIDs = append(connectionIDs, info.ConnectionID)
			mu.Unlock()
			return ctx
		},
	}

	cfg, err := ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}

	if err := cfg.Apply(TracerOption(tracer)); err != nil {
		t.Fatal(err)
	}

	connector, err := NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}

	tracedDB := sql.OpenDB(connector)
	defer tracedDB.Close()

	tracedDB.SetMaxOpenConns(1)

	for i := 0; i < 5; i++ {
		_, err := tracedDB.ExecContext(context.Background(), "SELECT 1")
		if err != nil {
			t.Fatal(err)
		}
	}

	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	if len(connectionIDs) != 5 {
		t.Fatalf("Expected 5 connection IDs, got %d", len(connectionIDs))
	}

	firstID := connectionIDs[0]
	if firstID == 0 {
		t.Error("Connection ID should not be 0")
	}

	for i, id := range connectionIDs {
		if id != firstID {
			t.Errorf("Connection ID changed at index %d: expected %d, got %d", i, firstID, id)
		}
	}
}

func TestQueryTracingWithMultipleArgs(t *testing.T) {
	if !available {
		t.Skip("MySQL server not available")
	}

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	_, err = db.Exec("CREATE TABLE IF NOT EXISTS test_tracer_multi_args (a INT, b VARCHAR(50), c FLOAT, d BOOLEAN)")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP TABLE IF EXISTS test_tracer_multi_args")

	var mu sync.Mutex
	var capturedArgs []any

	tracer := FuncTracer{
		OnStart: func(ctx context.Context, info QueryInfo) context.Context {
			mu.Lock()
			capturedArgs = info.Args
			mu.Unlock()
			return ctx
		},
	}

	cfg, err := ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}

	if err := cfg.Apply(TracerOption(tracer)); err != nil {
		t.Fatal(err)
	}

	connector, err := NewConnector(cfg)
	if err != nil {
		t.Fatal(err)
	}

	tracedDB := sql.OpenDB(connector)
	defer tracedDB.Close()

	expectedArgs := []any{42, "test string", 3.14, true}
	_, err = tracedDB.ExecContext(context.Background(), "INSERT INTO test_tracer_multi_args VALUES (?, ?, ?, ?)", expectedArgs...)
	if err != nil {
		t.Fatal(err)
	}

	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	if len(capturedArgs) != len(expectedArgs) {
		t.Fatalf("Expected %d args, got %d", len(expectedArgs), len(capturedArgs))
	}

	for i, expected := range expectedArgs {
		if capturedArgs[i] != expected {
			t.Errorf("Arg %d: expected %v, got %v", i, expected, capturedArgs[i])
		}
	}
}

func TestTracerWithError(t *testing.T) {
	testErr := errors.New("test error")
	var capturedError error

	tracer := FuncTracer{
		OnEnd: func(ctx context.Context, result QueryResult) {
			capturedError = result.Error
		},
	}

	ctx := context.Background()
	ctx = tracer.TraceQueryStart(ctx, QueryInfo{})
	tracer.TraceQueryEnd(ctx, QueryResult{Error: testErr})

	if capturedError != testErr {
		t.Errorf("Expected error %v, got %v", testErr, capturedError)
	}
}
