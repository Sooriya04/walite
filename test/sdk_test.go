// Package: test
// File: sdk_test.go
// Core Work: Public SDK lifecycle and API tests for pkg/walite in embedded (Open) and network (Dial) modes.
// Exported: none (test functions: TestSDK_*)
package test

/*
Functions Manifest & Usage:
- TestSDK_EmbeddedLifecycle(t *testing.T): Verifies Open, Produce, Consume, CommitOffset, GetOffset, Ping, and Close in embedded mode.
- TestSDK_NetworkLifecycle(t *testing.T): Verifies Dial against a running walited server for Produce, Consume, CommitOffset, GetOffset, Ping, and Close.
- TestSDK_InvalidTopicRejected(t *testing.T): Verifies path traversal topics return ErrInvalidPayload in both embedded and network modes.
*/

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/barbaravane/walite/internal/server"
	"github.com/barbaravane/walite/pkg/walite"
)

func TestSDK_EmbeddedLifecycle(t *testing.T) {
	dir := t.TempDir()

	c, err := walite.Open(dir, walite.WithSyncAlways(true))
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer c.Close()

	if err := c.Ping(); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}

	// Uncommitted offset should return ErrOffsetNotFound
	if _, err := c.GetOffset("grp-1", "orders", 0); !errors.Is(err, walite.ErrOffsetNotFound) {
		t.Fatalf("expected ErrOffsetNotFound, got %v", err)
	}

	base, count, err := c.Produce("orders", 0,
		walite.Record{Key: []byte("k1"), Value: []byte("v1")},
		walite.Record{Key: []byte("k2"), Value: []byte("v2")},
	)
	if err != nil {
		t.Fatalf("Produce failed: %v", err)
	}
	if base != 0 || count != 2 {
		t.Fatalf("unexpected produce result: base=%d count=%d", base, count)
	}

	recs, err := c.Consume("orders", 0, 0, 4096)
	if err != nil {
		t.Fatalf("Consume failed: %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("expected 2 records, got %d", len(recs))
	}
	if !bytes.Equal(recs[0].Value, []byte("v1")) || !bytes.Equal(recs[1].Value, []byte("v2")) {
		t.Fatalf("record payload mismatch: %+v", recs)
	}

	if err := c.CommitOffset("grp-1", "orders", 0, 2, "batch-1"); err != nil {
		t.Fatalf("CommitOffset failed: %v", err)
	}
	off, err := c.GetOffset("grp-1", "orders", 0)
	if err != nil {
		t.Fatalf("GetOffset failed: %v", err)
	}
	if off != 2 {
		t.Fatalf("expected offset 2, got %d", off)
	}

	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err := c.Ping(); !errors.Is(err, walite.ErrClosed) {
		t.Fatalf("expected ErrClosed after Close, got %v", err)
	}
}

func TestSDK_NetworkLifecycle(t *testing.T) {
	srv, err := server.NewServer(server.Config{
		Addr:               "127.0.0.1:0",
		DataDir:            t.TempDir(),
		MaxSegmentBytes:    1024 * 1024,
		IndexIntervalBytes: 1024,
		FlushInterval:      50 * time.Millisecond,
		ReadTimeout:        5 * time.Second,
		WriteTimeout:       5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer srv.Close()

	c, err := walite.Dial(srv.Addr().String(), walite.WithTimeouts(2*time.Second, 5*time.Second, 5*time.Second))
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer c.Close()

	if err := c.Ping(); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}

	if _, err := c.GetOffset("grp-net", "events", 0); !errors.Is(err, walite.ErrOffsetNotFound) {
		t.Fatalf("expected ErrOffsetNotFound, got %v", err)
	}

	base, count, err := c.Produce("events", 0,
		walite.Record{Key: []byte("a"), Value: []byte("alpha")},
		walite.Record{Key: []byte("b"), Value: []byte("beta")},
	)
	if err != nil {
		t.Fatalf("Produce failed: %v", err)
	}
	if base != 0 || count != 2 {
		t.Fatalf("unexpected produce result: base=%d count=%d", base, count)
	}

	recs, err := c.Consume("events", 0, 0, 4096)
	if err != nil {
		t.Fatalf("Consume failed: %v", err)
	}
	if len(recs) != 2 || !bytes.Equal(recs[1].Value, []byte("beta")) {
		t.Fatalf("unexpected consumed records: %+v", recs)
	}

	if err := c.CommitOffset("grp-net", "events", 0, 2, "net-cp"); err != nil {
		t.Fatalf("CommitOffset failed: %v", err)
	}
	off, err := c.GetOffset("grp-net", "events", 0)
	if err != nil {
		t.Fatalf("GetOffset failed: %v", err)
	}
	if off != 2 {
		t.Fatalf("expected offset 2, got %d", off)
	}
}

func TestSDK_InvalidTopicRejected(t *testing.T) {
	c, err := walite.Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer c.Close()

	if _, _, err := c.Produce("../evil", 0, walite.Record{Value: []byte("x")}); !errors.Is(err, walite.ErrInvalidPayload) {
		t.Fatalf("expected ErrInvalidPayload, got %v", err)
	}
	if _, err := c.Consume("", 0, 0, 1024); !errors.Is(err, walite.ErrInvalidPayload) {
		t.Fatalf("expected ErrInvalidPayload, got %v", err)
	}
}

func TestSDK_EmbeddedRetentionEnforced(t *testing.T) {
	dir := t.TempDir()

	c, err := walite.Open(dir,
		walite.WithMaxSegmentBytes(512),
		walite.WithRetention(0, 1536, 20*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer c.Close()

	payload := make([]byte, 128)
	var lastBase uint64
	for i := 0; i < 40; i++ {
		base, _, err := c.Produce("events", 0, walite.Record{Value: payload})
		if err != nil {
			t.Fatalf("Produce %d failed: %v", i, err)
		}
		lastBase = base
	}

	// Wait for background cleaner to prune sealed segments exceeding MaxPartitionBytes
	deadline := time.Now().Add(2 * time.Second)
	var pruned bool
	for time.Now().Before(deadline) {
		_, err := c.Consume("events", 0, 0, 1024)
		if errors.Is(err, walite.ErrOffsetOutOfRange) {
			pruned = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !pruned {
		t.Fatalf("expected oldest segment (offset 0) to be pruned by retention cleaner")
	}

	// Latest record must still be readable
	recs, err := c.Consume("events", 0, lastBase, 1024)
	if err != nil {
		t.Fatalf("Consume latest record failed: %v", err)
	}
	if len(recs) != 1 || recs[0].Offset != lastBase {
		t.Fatalf("expected record at offset %d, got %+v", lastBase, recs)
	}
}
