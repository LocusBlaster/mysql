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
	"time"
)

// QueryTracer is an interface for tracing query execution.
// Implementations must be safe for concurrent use by multiple goroutines.
type QueryTracer interface {
	// TraceQueryStart is called before a query is executed.
	// The returned context is passed to TraceQueryEnd.
	TraceQueryStart(ctx context.Context, info QueryInfo) context.Context

	// TraceQueryEnd is called after a query has completed (successfully or with an error).
	TraceQueryEnd(ctx context.Context, result QueryResult)
}

// QueryInfo contains information about a query that is about to be executed.
type QueryInfo struct {
	Query        string
	Args         []any
	Database     string
	IsPrepared   bool
	ConnectionID uint64
	StartTime    time.Time
}

// QueryResult contains the result of a query execution.
type QueryResult struct {
	Duration     time.Duration
	Error        error
	RowsAffected int64
	LastInsertID int64
}

// NoopTracer is a QueryTracer that does nothing.
type NoopTracer struct{}

// TraceQueryStart implements QueryTracer.
func (NoopTracer) TraceQueryStart(ctx context.Context, _ QueryInfo) context.Context {
	return ctx
}

// TraceQueryEnd implements QueryTracer.
func (NoopTracer) TraceQueryEnd(_ context.Context, _ QueryResult) {}

// FuncTracer is a QueryTracer that calls the provided functions.
// Both OnStart and OnEnd are optional and can be nil.
type FuncTracer struct {
	OnStart func(context.Context, QueryInfo) context.Context
	OnEnd   func(context.Context, QueryResult)
}

// TraceQueryStart implements QueryTracer.
func (f FuncTracer) TraceQueryStart(ctx context.Context, info QueryInfo) context.Context {
	if f.OnStart != nil {
		return f.OnStart(ctx, info)
	}
	return ctx
}

// TraceQueryEnd implements QueryTracer.
func (f FuncTracer) TraceQueryEnd(ctx context.Context, result QueryResult) {
	if f.OnEnd != nil {
		f.OnEnd(ctx, result)
	}
}

// TracerOption sets the query tracer for the connection.
// If tracer is nil, NoopTracer is used.
func TracerOption(tracer QueryTracer) Option {
	return func(cfg *Config) error {
		if tracer == nil {
			cfg.tracer = NoopTracer{}
		} else {
			cfg.tracer = tracer
		}
		return nil
	}
}
