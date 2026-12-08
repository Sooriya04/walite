// Package: walite
// File: client.go
// Core Work: Public Go client SDK exposing Open (embedded) and Dial (TCP network) modes.
// Exported: Client, Record, Option, Open, Dial, WithMaxSegmentBytes, WithIndexIntervalBytes, WithFlushInterval, WithSyncAlways, WithTimeouts, ErrClosed, ErrTopicNotFound, ErrPartitionNotFound, ErrOffsetOutOfRange, ErrOffsetNotFound, ErrCorruptRecord, ErrInvalidPayload
package walite

/*
Functions Manifest & Usage:
- Open(dataDir string, opts ...Option) (*Client, error): Opens an embedded local walite storage engine.
- Dial(addr string, opts ...Option) (*Client, error): Connects to a remote walited TCP server.
- (c *Client) Produce(topic string, partitionID uint32, records ...Record) (uint64, uint32, error): Appends records to a topic partition.
- (c *Client) Consume(topic string, partitionID uint32, offset uint64, maxBytes uint32) ([]Record, error): Reads records starting at offset.
- (c *Client) CommitOffset(groupID, topic string, partitionID uint32, offset uint64, metadata string) error: Commits consumer group offset.
- (c *Client) GetOffset(groupID, topic string, partitionID uint32) (uint64, error): Retrieves committed consumer group offset.
- (c *Client) Ping() error: Checks liveness of the client/server.
- (c *Client) Close() error: Closes underlying storage or network connection.
*/

import (
	"errors"
	"time"
)

var (
	// ErrClosed is returned when an operation is attempted on a closed Client.
	ErrClosed = errors.New("walite: client closed")
	// ErrTopicNotFound is returned when the requested topic does not exist.
	ErrTopicNotFound = errors.New("walite: topic not found")
	// ErrPartitionNotFound is returned when the requested partition does not exist.
	ErrPartitionNotFound = errors.New("walite: partition not found")
	// ErrOffsetOutOfRange is returned when the requested offset is outside partition bounds.
	ErrOffsetOutOfRange = errors.New("walite: offset out of range")
	// ErrOffsetNotFound is returned when no offset has been committed for a consumer group.
	ErrOffsetNotFound = errors.New("walite: consumer offset not found")
	// ErrCorruptRecord is returned when a record fails CRC32 verification.
	ErrCorruptRecord = errors.New("walite: corrupt record")
	// ErrInvalidPayload is returned when a request contains invalid arguments (e.g. invalid topic name).
	ErrInvalidPayload = errors.New("walite: invalid payload")
)

// Record represents a single message in a walite topic partition.
type Record struct {
	Offset    uint64
	Timestamp int64
	Key       []byte
	Value     []byte
}

// Config holds configuration options for both embedded and network clients.
type Config struct {
	MaxSegmentBytes    uint64
	IndexIntervalBytes uint32
	FlushInterval      time.Duration
	SyncAlways         bool
	MaxRetentionAge    time.Duration
	MaxPartitionBytes  uint64
	CleanInterval      time.Duration
	DialTimeout        time.Duration
	ReadTimeout        time.Duration
	WriteTimeout       time.Duration
}

// Option configures a Client.
type Option func(*Config)

func defaultConfig() Config {
	return Config{
		MaxSegmentBytes:    10 * 1024 * 1024,
		IndexIntervalBytes: 4096,
		FlushInterval:      500 * time.Millisecond,
		SyncAlways:         false,
		DialTimeout:        5 * time.Second,
		ReadTimeout:        30 * time.Second,
		WriteTimeout:       30 * time.Second,
	}
}

// WithMaxSegmentBytes sets the maximum segment size in bytes for embedded mode.
func WithMaxSegmentBytes(bytes uint64) Option {
	return func(c *Config) { c.MaxSegmentBytes = bytes }
}

// WithIndexIntervalBytes sets the sparse index interval in bytes for embedded mode.
func WithIndexIntervalBytes(bytes uint32) Option {
	return func(c *Config) { c.IndexIntervalBytes = bytes }
}

// WithFlushInterval sets the background flush interval for embedded mode.
func WithFlushInterval(d time.Duration) Option {
	return func(c *Config) { c.FlushInterval = d }
}

// WithSyncAlways enables synchronous fsync on every append in embedded mode.
func WithSyncAlways(sync bool) Option {
	return func(c *Config) { c.SyncAlways = sync }
}

// WithRetention configures segment retention policies for embedded partitions.
func WithRetention(maxAge time.Duration, maxBytes uint64, cleanInterval time.Duration) Option {
	return func(c *Config) {
		c.MaxRetentionAge = maxAge
		c.MaxPartitionBytes = maxBytes
		c.CleanInterval = cleanInterval
	}
}

// WithTimeouts sets dial, read, and write timeouts for network mode.
func WithTimeouts(dial, read, write time.Duration) Option {
	return func(c *Config) {
		c.DialTimeout = dial
		c.ReadTimeout = read
		c.WriteTimeout = write
	}
}

type backend interface {
	produce(topic string, partitionID uint32, records []Record) (uint64, uint32, error)
	consume(topic string, partitionID uint32, offset uint64, maxBytes uint32) ([]Record, error)
	commitOffset(groupID, topic string, partitionID uint32, offset uint64, metadata string) error
	getOffset(groupID, topic string, partitionID uint32) (uint64, error)
	ping() error
	close() error
}

// Client is the public walite client supporting both embedded and network modes.
type Client struct {
	b backend
}

// Open initializes an embedded local walite engine rooted at dataDir.
func Open(dataDir string, opts ...Option) (*Client, error) {
	cfg := defaultConfig()
	for _, opt := range opts {
		opt(&cfg)
	}
	b, err := newEmbeddedBackend(dataDir, cfg)
	if err != nil {
		return nil, err
	}
	return &Client{b: b}, nil
}

// Dial connects to a remote walited TCP server at addr.
func Dial(addr string, opts ...Option) (*Client, error) {
	cfg := defaultConfig()
	for _, opt := range opts {
		opt(&cfg)
	}
	b, err := newNetworkBackend(addr, cfg)
	if err != nil {
		return nil, err
	}
	return &Client{b: b}, nil
}

// Produce appends one or more records to the specified topic and partition.
func (c *Client) Produce(topic string, partitionID uint32, records ...Record) (uint64, uint32, error) {
	return c.b.produce(topic, partitionID, records)
}

// Consume reads sequential records starting at offset up to maxBytes.
func (c *Client) Consume(topic string, partitionID uint32, offset uint64, maxBytes uint32) ([]Record, error) {
	return c.b.consume(topic, partitionID, offset, maxBytes)
}

// CommitOffset persists a consumer group's offset checkpoint.
func (c *Client) CommitOffset(groupID, topic string, partitionID uint32, offset uint64, metadata string) error {
	return c.b.commitOffset(groupID, topic, partitionID, offset, metadata)
}

// GetOffset retrieves the last committed offset for a consumer group.
func (c *Client) GetOffset(groupID, topic string, partitionID uint32) (uint64, error) {
	return c.b.getOffset(groupID, topic, partitionID)
}

// Ping verifies liveness of the underlying engine or server connection.
func (c *Client) Ping() error {
	return c.b.ping()
}

// Close flushes and closes the client.
func (c *Client) Close() error {
	return c.b.close()
}

// ConsumeGroup resumes from the consumer group's committed offset (or 0 if uncommitted),
// reads up to maxBytes of records, and commits the next offset if any records were read.
func (c *Client) ConsumeGroup(groupID, topic string, partitionID uint32, maxBytes uint32) ([]Record, error) {
	startOffset, err := c.GetOffset(groupID, topic, partitionID)
	if err != nil {
		if !errors.Is(err, ErrOffsetNotFound) {
			return nil, err
		}
		startOffset = 0
	}

	recs, err := c.Consume(topic, partitionID, startOffset, maxBytes)
	if err != nil {
		return nil, err
	}
	if len(recs) > 0 {
		nextOffset := recs[len(recs)-1].Offset + 1
		if err := c.CommitOffset(groupID, topic, partitionID, nextOffset, ""); err != nil {
			return recs, err
		}
	}
	return recs, nil
}

// ConsumePartitions reads records across multiple partitions of a topic starting at each
// partition's specified offset, returning a map of partitionID -> records.
func (c *Client) ConsumePartitions(topic string, offsets map[uint32]uint64, maxBytes uint32) (map[uint32][]Record, error) {
	out := make(map[uint32][]Record, len(offsets))
	for partID, off := range offsets {
		recs, err := c.Consume(topic, partID, off, maxBytes)
		if err != nil {
			return nil, err
		}
		out[partID] = recs
	}
	return out, nil
}
