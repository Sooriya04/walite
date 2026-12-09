// Package: main
// File: main_test.go
// Core Work: Integration tests for cmd/walite CLI subcommands (inspect, verify, bench).
// Exported: none (test functions)
package main

/*
Functions Manifest & Usage:
- TestCLI_InspectVerifyAndBench(t *testing.T): Tests inspect, verify (valid and corrupt), and bench subcommands.
*/

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/barbaravane/walite/internal/log"
	"github.com/barbaravane/walite/pkg/walite"
)

func TestCLI_InspectVerifyAndBench(t *testing.T) {
	dir := t.TempDir()

	c, err := walite.Open(dir, walite.WithSyncAlways(true))
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	if _, _, err := c.Produce("cli-topic", 0,
		walite.Record{Key: []byte("k1"), Value: []byte("v1")},
		walite.Record{Key: []byte("k2"), Value: []byte("v2")},
	); err != nil {
		t.Fatalf("Produce failed: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Find the .log segment file
	partDir := filepath.Join(dir, "topics", "cli-topic", "partition-0")
	entries, err := os.ReadDir(partDir)
	if err != nil {
		t.Fatalf("ReadDir failed: %v", err)
	}
	var logFile string
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".log" {
			logFile = filepath.Join(partDir, e.Name())
			break
		}
	}
	if logFile == "" {
		t.Fatalf("no .log file found in %s", partDir)
	}

	if err := runInspect([]string{logFile}); err != nil {
		t.Fatalf("runInspect failed: %v", err)
	}

	if err := runVerify([]string{dir}); err != nil {
		t.Fatalf("runVerify failed: %v", err)
	}

	if err := runBench([]string{"-n", "50", "-size", "64"}); err != nil {
		t.Fatalf("runBench failed: %v", err)
	}

	// Corrupt payload and ensure runVerify fails
	f, err := os.OpenFile(logFile, os.O_RDWR, 0644)
	if err != nil {
		t.Fatalf("OpenFile failed: %v", err)
	}
	if _, err := f.WriteAt([]byte("CORRUPT"), log.HeaderSize); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt failed: %v", err)
	}
	_ = f.Close()

	if err := runVerify([]string{dir}); err == nil {
		t.Fatalf("expected runVerify to fail on corrupt segment, got nil")
	}

	// Corrupt header lengths to exceed file size and ensure scanSegment rejects without OOM
	var oversizedHeader [log.HeaderSize]byte
	oversizedHeader[20] = 0x01 // keyLen = 16MB+
	oversizedHeader[24] = 0x01 // valLen = 16MB+
	corruptPath := filepath.Join(t.TempDir(), "oversized.log")
	if err := os.WriteFile(corruptPath, oversizedHeader[:], 0644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}
	if _, _, _, _, err := scanSegment(corruptPath); err == nil {
		t.Fatalf("expected scanSegment to reject oversized header length, got nil")
	}
}
