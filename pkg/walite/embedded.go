// Package: walite
// File: embedded.go
// Core Work: In-process embedded backend using internal/log and internal/consumer directly.
// Exported: none
package walite

/*
Functions Manifest & Usage:
- newEmbeddedBackend(dataDir string, cfg Config) (*embeddedBackend, error): Opens local data directory and offset manager.
- (e *embeddedBackend) produce(...): Appends records to local partition.
- (e *embeddedBackend) consume(...): Reads records from local partition.
- (e *embeddedBackend) commitOffset(...): Commits consumer offset to local OffsetManager.
- (e *embeddedBackend) getOffset(...): Queries consumer offset from local OffsetManager.
- (e *embeddedBackend) ping(): Checks if embedded engine is open.
- (e *embeddedBackend) close(): Syncs and closes all partitions and OffsetManager.
*/

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/barbaravane/walite/internal/consumer"
	"github.com/barbaravane/walite/internal/log"
)

type embeddedBackend struct {
	dataDir    string
	cfg        Config
	mu         sync.RWMutex
	partitions map[string]map[uint32]*log.Partition
	offsetMgr  *consumer.OffsetManager
	closed     bool
}

func newEmbeddedBackend(dataDir string, cfg Config) (*embeddedBackend, error) {
	if dataDir == "" {
		dataDir = "./data"
	}
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create data directory: %w", err)
	}

	om, err := consumer.OpenOffsetManager(consumer.OffsetManagerConfig{
		Directory:       filepath.Join(dataDir, "__consumer_offsets"),
		MaxSegmentBytes: cfg.MaxSegmentBytes,
		Cleaner: log.CleanerConfig{
			MaxRetentionAge: cfg.MaxRetentionAge,
			CleanInterval:   cfg.CleanInterval,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to open offset manager: %w", err)
	}

	return &embeddedBackend{
		dataDir:    dataDir,
		cfg:        cfg,
		partitions: make(map[string]map[uint32]*log.Partition),
		offsetMgr:  om,
	}, nil
}

func validateTopicName(topic string) error {
	if topic == "" || topic == "." || topic == ".." {
		return ErrInvalidPayload
	}
	for i := 0; i < len(topic); i++ {
		c := topic[i]
		if c == '/' || c == '\\' || c < 32 || c == 127 {
			return ErrInvalidPayload
		}
	}
	cleaned := filepath.Clean(topic)
	if cleaned != topic || cleaned == "." || cleaned == ".." || filepath.IsAbs(cleaned) {
		return ErrInvalidPayload
	}
	return nil
}

func (e *embeddedBackend) getOrCreatePartition(topic string, partitionID uint32) (*log.Partition, error) {
	if err := validateTopicName(topic); err != nil {
		return nil, err
	}

	e.mu.RLock()
	if e.closed {
		e.mu.RUnlock()
		return nil, ErrClosed
	}
	if parts, ok := e.partitions[topic]; ok {
		if p, exists := parts[partitionID]; exists {
			e.mu.RUnlock()
			return p, nil
		}
	}
	e.mu.RUnlock()

	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return nil, ErrClosed
	}
	if parts, ok := e.partitions[topic]; ok {
		if p, exists := parts[partitionID]; exists {
			return p, nil
		}
	} else {
		e.partitions[topic] = make(map[uint32]*log.Partition)
	}

	flushPolicy := log.SyncNone
	if e.cfg.SyncAlways {
		flushPolicy = log.SyncAlways
	} else if e.cfg.FlushInterval > 0 {
		flushPolicy = log.SyncInterval
	}

	partDir := filepath.Join(e.dataDir, "topics", topic, fmt.Sprintf("partition-%d", partitionID))
	p, err := log.OpenPartition(log.PartitionConfig{
		Directory:          partDir,
		MaxSegmentBytes:    e.cfg.MaxSegmentBytes,
		IndexIntervalBytes: e.cfg.IndexIntervalBytes,
		Flush: log.FlusherConfig{
			Policy:   flushPolicy,
			Interval: e.cfg.FlushInterval,
		},
		Cleaner: log.CleanerConfig{
			MaxRetentionAge:   e.cfg.MaxRetentionAge,
			MaxPartitionBytes: e.cfg.MaxPartitionBytes,
			CleanInterval:     e.cfg.CleanInterval,
		},
	})
	if err != nil {
		return nil, err
	}
	e.partitions[topic][partitionID] = p
	return p, nil
}

func (e *embeddedBackend) getPartition(topic string, partitionID uint32) (*log.Partition, error) {
	if err := validateTopicName(topic); err != nil {
		return nil, err
	}

	e.mu.RLock()
	if e.closed {
		e.mu.RUnlock()
		return nil, ErrClosed
	}
	if parts, ok := e.partitions[topic]; ok {
		if p, exists := parts[partitionID]; exists {
			e.mu.RUnlock()
			return p, nil
		}
	}
	e.mu.RUnlock()

	partDir := filepath.Join(e.dataDir, "topics", topic, fmt.Sprintf("partition-%d", partitionID))
	if info, err := os.Stat(partDir); err == nil && info.IsDir() {
		return e.getOrCreatePartition(topic, partitionID)
	}

	topicDir := filepath.Join(e.dataDir, "topics", topic)
	if info, err := os.Stat(topicDir); err != nil || !info.IsDir() {
		return nil, ErrTopicNotFound
	}
	return nil, ErrPartitionNotFound
}

func (e *embeddedBackend) produce(topic string, partitionID uint32, records []Record) (uint64, uint32, error) {
	part, err := e.getOrCreatePartition(topic, partitionID)
	if err != nil {
		return 0, 0, err
	}
	if len(records) == 0 {
		return part.NextOffset(), 0, nil
	}

	var baseOffset uint64
	var count uint32
	for i, r := range records {
		ts := r.Timestamp
		if ts == 0 {
			ts = time.Now().UnixNano()
		}
		off, err := part.Append(&log.Record{
			Timestamp: ts,
			Key:       r.Key,
			Value:     r.Value,
		})
		if err != nil {
			return baseOffset, count, err
		}
		if i == 0 {
			baseOffset = off
		}
		count++
	}
	if e.cfg.SyncAlways {
		_ = part.Sync()
	}
	return baseOffset, count, nil
}

func (e *embeddedBackend) consume(topic string, partitionID uint32, offset uint64, maxBytes uint32) ([]Record, error) {
	part, err := e.getPartition(topic, partitionID)
	if err != nil {
		return nil, err
	}

	nextOffset := part.NextOffset()
	oldestOffset := part.OldestOffset()
	if offset < oldestOffset || offset > nextOffset {
		return nil, ErrOffsetOutOfRange
	}
	if offset == nextOffset {
		return nil, nil
	}

	var out []Record
	var accumulated uint32
	cur := offset
	for cur < nextOffset {
		rec, err := part.ReadAt(cur)
		if err != nil {
			if errors.Is(err, log.ErrCorruptRecord) {
				return nil, ErrCorruptRecord
			}
			if errors.Is(err, log.ErrOffsetOutOfRange) || errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		recBytes := uint32(log.HeaderSize + len(rec.Key) + len(rec.Value))
		if len(out) > 0 && maxBytes > 0 && accumulated+recBytes > maxBytes {
			break
		}
		out = append(out, Record{
			Offset:    rec.Offset,
			Timestamp: rec.Timestamp,
			Key:       rec.Key,
			Value:     rec.Value,
		})
		accumulated += recBytes
		cur++
		if maxBytes > 0 && accumulated >= maxBytes {
			break
		}
	}
	return out, nil
}

func (e *embeddedBackend) commitOffset(groupID, topic string, partitionID uint32, offset uint64, metadata string) error {
	if err := validateTopicName(topic); err != nil {
		return err
	}
	e.mu.RLock()
	closed := e.closed
	e.mu.RUnlock()
	if closed {
		return ErrClosed
	}
	return e.offsetMgr.CommitOffset(consumer.Checkpoint{
		GroupID:     groupID,
		Topic:       topic,
		PartitionID: partitionID,
		Offset:      offset,
		Timestamp:   time.Now().UnixNano(),
		Metadata:    metadata,
	})
}

func (e *embeddedBackend) getOffset(groupID, topic string, partitionID uint32) (uint64, error) {
	if err := validateTopicName(topic); err != nil {
		return 0, err
	}
	e.mu.RLock()
	closed := e.closed
	e.mu.RUnlock()
	if closed {
		return 0, ErrClosed
	}
	off, err := e.offsetMgr.GetOffset(groupID, topic, partitionID)
	if errors.Is(err, consumer.ErrOffsetNotFound) {
		return 0, ErrOffsetNotFound
	}
	return off, err
}

func (e *embeddedBackend) ping() error {
	e.mu.RLock()
	closed := e.closed
	e.mu.RUnlock()
	if closed {
		return ErrClosed
	}
	return nil
}

func (e *embeddedBackend) close() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	parts := e.partitions
	e.partitions = nil
	e.mu.Unlock()

	var firstErr error
	for _, topicParts := range parts {
		for _, p := range topicParts {
			_ = p.Sync()
			if err := p.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	if e.offsetMgr != nil {
		if err := e.offsetMgr.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
