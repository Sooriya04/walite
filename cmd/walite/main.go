// Package: main
// File: main.go
// Core Work: CLI diagnostics utility for inspecting walite segments, verifying CRC32 checksums, and benchmarking throughput.
// Exported: none (executable main)
package main

/*
Functions Manifest & Usage:
- main(): Dispatches subcommands (inspect, verify, bench) and exits non-zero on failure.
- runInspect(args []string) error: Scans a .log segment file and prints record count, offset range, and byte size.
- runVerify(args []string) error: Verifies CRC32 checksums for a .log file or recursively across a data directory.
- runBench(args []string) error: Runs a local embedded append/consume throughput and latency benchmark.
*/

import (
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/barbaravane/walite/internal/log"
	"github.com/barbaravane/walite/pkg/walite"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	var err error
	switch os.Args[1] {
	case "inspect":
		err = runInspect(os.Args[2:])
	case "verify":
		err = runVerify(os.Args[2:])
	case "bench":
		err = runBench(os.Args[2:])
	default:
		printUsage()
		os.Exit(1)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "walite: %v\n", err)
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Fprintln(os.Stderr, "Usage: walite <command> [args]")
	fmt.Fprintln(os.Stderr, "Commands:")
	fmt.Fprintln(os.Stderr, "  inspect <segment.log>        Inspect segment metadata and record bounds")
	fmt.Fprintln(os.Stderr, "  verify  <path>               Verify CRC32 checksums on a .log file or data directory")
	fmt.Fprintln(os.Stderr, "  bench   [-n 10000] [-size 256] Run local append/consume throughput benchmark")
}

func scanSegment(path string) (count uint64, minOff uint64, maxOff uint64, size int64, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, 0, 0, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return 0, 0, 0, 0, err
	}
	size = info.Size()

	header := make([]byte, log.HeaderSize)
	var pos int64
	for pos < size {
		if _, err := io.ReadFull(f, header); err != nil {
			return count, minOff, maxOff, size, fmt.Errorf("truncated header at byte %d: %w", pos, err)
		}
		keyLen, valLen, err := log.ParseHeaderLengths(header)
		if err != nil {
			return count, minOff, maxOff, size, fmt.Errorf("invalid header at byte %d: %w", pos, err)
		}
		totalLen := log.HeaderSize + keyLen + valLen
		if int64(totalLen) > size-pos {
			return count, minOff, maxOff, size, fmt.Errorf("truncated record at byte %d: declared %d bytes, %d remaining", pos, totalLen, size-pos)
		}
		buf := make([]byte, totalLen)
		copy(buf[:log.HeaderSize], header)
		if totalLen > log.HeaderSize {
			if _, err := io.ReadFull(f, buf[log.HeaderSize:]); err != nil {
				return count, minOff, maxOff, size, fmt.Errorf("truncated payload at byte %d: %w", pos, err)
			}
		}
		rec, _, err := log.DecodeRecord(buf)
		if err != nil {
			return count, minOff, maxOff, size, fmt.Errorf("corrupt record at byte %d (offset %d): %w", pos, binary.BigEndian.Uint64(header[0:8]), err)
		}
		if count == 0 {
			minOff = rec.Offset
		}
		maxOff = rec.Offset
		count++
		pos += int64(totalLen)
	}
	return count, minOff, maxOff, size, nil
}

func runInspect(args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("inspect requires a .log file path")
	}
	path := args[0]
	count, minOff, maxOff, size, err := scanSegment(path)
	if err != nil {
		return err
	}
	fmt.Printf("Segment: %s\n", path)
	fmt.Printf("Size:    %d bytes\n", size)
	fmt.Printf("Records: %d\n", count)
	if count > 0 {
		fmt.Printf("Offsets: %d .. %d\n", minOff, maxOff)
	}
	return nil
}

func runVerify(args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("verify requires a file or directory path")
	}
	root := args[0]
	var files []string
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && filepath.Ext(p) == ".log" {
			files = append(files, p)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return fmt.Errorf("no .log files found under %s", root)
	}

	var totalRecords uint64
	for _, f := range files {
		count, _, _, _, err := scanSegment(f)
		if err != nil {
			return fmt.Errorf("verification failed on %s: %w", f, err)
		}
		totalRecords += count
	}
	fmt.Printf("OK: verified %d segment(s), %d record(s) with valid CRC32\n", len(files), totalRecords)
	return nil
}

func runBench(args []string) error {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	n := fs.Int("n", 10000, "number of records to append")
	size := fs.Int("size", 256, "payload size in bytes")
	if err := fs.Parse(args); err != nil {
		return err
	}

	dir, err := os.MkdirTemp("", "walite-bench-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	c, err := walite.Open(dir)
	if err != nil {
		return err
	}
	defer c.Close()

	payload := make([]byte, *size)
	start := time.Now()
	for i := 0; i < *n; i++ {
		if _, _, err := c.Produce("bench", 0, walite.Record{Value: payload}); err != nil {
			return err
		}
	}
	elapsed := time.Since(start)
	rate := float64(*n) / elapsed.Seconds()
	mbps := (float64(*n) * float64(*size)) / (1024 * 1024) / elapsed.Seconds()
	fmt.Printf("Appended %d records (%d B each) in %v (%.0f rec/s, %.2f MB/s)\n", *n, *size, elapsed, rate, mbps)
	return nil
}
