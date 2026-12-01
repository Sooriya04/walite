// Package: test
// File: benchmark_test.go
// Core Work: Regression benchmarks for hot-path record serialization and segment append allocations.
// Exported: none (benchmark functions: Benchmark*)
package test

/*
Functions Manifest & Usage:
- BenchmarkAppend(b *testing.B): Measures hot-path EncodeRecord allocation overhead (target: 0 B/op, 0 allocs/op).
*/

import (
	"testing"
	"time"

	"github.com/barbaravane/walite/internal/log"
)

func BenchmarkAppend(b *testing.B) {
	rec := &log.Record{
		Offset:    1,
		Timestamp: time.Now().UnixNano(),
		Key:       []byte("bench-key"),
		Value:     make([]byte, 256),
	}
	buf := make([]byte, log.HeaderSize+len(rec.Key)+len(rec.Value))

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec.Offset = uint64(i)
		log.EncodeRecord(buf, rec)
	}
}
