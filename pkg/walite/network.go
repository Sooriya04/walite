// Package: walite
// File: network.go
// Core Work: TCP network backend communicating with walited via internal/protocol.
// Exported: none
package walite

/*
Functions Manifest & Usage:
- newNetworkBackend(addr string, cfg Config) (*networkBackend, error): Dials walited TCP endpoint.
- (n *networkBackend) roundTrip(opCode uint8, payload []byte) (protocol.Frame, error): Thread-safely writes request frame and reads response frame.
- (n *networkBackend) produce(...): Sends OpProduceReq and decodes OpProduceResp.
- (n *networkBackend) consume(...): Sends OpConsumeReq and decodes OpConsumeResp.
- (n *networkBackend) commitOffset(...): Sends OpCommitReq and decodes OpCommitResp.
- (n *networkBackend) getOffset(...): Sends OpOffsetReq and decodes OpOffsetResp.
- (n *networkBackend) ping(): Sends OpPingReq and verifies OpPongResp.
- (n *networkBackend) close(): Closes underlying TCP connection.
*/

import (
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/barbaravane/walite/internal/log"
	"github.com/barbaravane/walite/internal/protocol"
)

type networkBackend struct {
	conn   net.Conn
	cfg    Config
	mu     sync.Mutex
	closed bool
}

func newNetworkBackend(addr string, cfg Config) (*networkBackend, error) {
	conn, err := net.DialTimeout("tcp", addr, cfg.DialTimeout)
	if err != nil {
		return nil, err
	}
	return &networkBackend{
		conn: conn,
		cfg:  cfg,
	}, nil
}

func statusToErr(status uint16) error {
	switch status {
	case protocol.StatusOK:
		return nil
	case protocol.StatusErrTopicNotFound:
		return ErrTopicNotFound
	case protocol.StatusErrPartitionNotFound:
		return ErrPartitionNotFound
	case protocol.StatusErrOffsetOutOfRange:
		return ErrOffsetOutOfRange
	case protocol.StatusErrOffsetNotFound:
		return ErrOffsetNotFound
	case protocol.StatusErrCorruptRecord:
		return ErrCorruptRecord
	case protocol.StatusErrServerClosed:
		return ErrClosed
	case protocol.StatusErrInvalidPayload:
		return ErrInvalidPayload
	default:
		return fmt.Errorf("walite: server error status 0x%04x", status)
	}
}

func (n *networkBackend) roundTrip(opCode, expectedRespOpCode uint8, payload []byte) (protocol.Frame, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.closed {
		return protocol.Frame{}, ErrClosed
	}
	if n.cfg.WriteTimeout > 0 {
		if err := n.conn.SetWriteDeadline(time.Now().Add(n.cfg.WriteTimeout)); err != nil {
			return protocol.Frame{}, err
		}
	}
	if err := protocol.WriteFrame(n.conn, opCode, payload); err != nil {
		return protocol.Frame{}, err
	}
	if n.cfg.ReadTimeout > 0 {
		if err := n.conn.SetReadDeadline(time.Now().Add(n.cfg.ReadTimeout)); err != nil {
			return protocol.Frame{}, err
		}
	}
	frame, err := protocol.ReadFrame(n.conn)
	if err != nil {
		return protocol.Frame{}, err
	}
	if frame.OpCode != expectedRespOpCode {
		return protocol.Frame{}, fmt.Errorf("walite: unexpected response opcode 0x%02x (expected 0x%02x)", frame.OpCode, expectedRespOpCode)
	}
	return frame, nil
}

func (n *networkBackend) produce(topic string, partitionID uint32, records []Record) (uint64, uint32, error) {
	logRecs := make([]*log.Record, len(records))
	for i, r := range records {
		ts := r.Timestamp
		if ts == 0 {
			ts = time.Now().UnixNano()
		}
		logRecs[i] = &log.Record{
			Timestamp: ts,
			Key:       r.Key,
			Value:     r.Value,
		}
	}

	payload := protocol.EncodeProduceReq(protocol.ProduceReq{
		Topic:       topic,
		PartitionID: partitionID,
		Records:     logRecs,
	})
	frame, err := n.roundTrip(protocol.OpProduceReq, protocol.OpProduceResp, payload)
	if err != nil {
		return 0, 0, err
	}
	resp, err := protocol.DecodeProduceResp(frame.Payload)
	if err != nil {
		return 0, 0, err
	}
	if err := statusToErr(resp.Status); err != nil {
		return 0, 0, err
	}
	return resp.BaseOffset, resp.Count, nil
}

func (n *networkBackend) consume(topic string, partitionID uint32, offset uint64, maxBytes uint32) ([]Record, error) {
	payload := protocol.EncodeConsumeReq(protocol.ConsumeReq{
		Topic:       topic,
		PartitionID: partitionID,
		Offset:      offset,
		MaxBytes:    maxBytes,
	})
	frame, err := n.roundTrip(protocol.OpConsumeReq, protocol.OpConsumeResp, payload)
	if err != nil {
		return nil, err
	}
	resp, err := protocol.DecodeConsumeResp(frame.Payload)
	if err != nil {
		return nil, err
	}
	if err := statusToErr(resp.Status); err != nil {
		return nil, err
	}
	out := make([]Record, len(resp.Records))
	for i, r := range resp.Records {
		out[i] = Record{
			Offset:    r.Offset,
			Timestamp: r.Timestamp,
			Key:       r.Key,
			Value:     r.Value,
		}
	}
	return out, nil
}

func (n *networkBackend) commitOffset(groupID, topic string, partitionID uint32, offset uint64, metadata string) error {
	payload := protocol.EncodeCommitReq(protocol.CommitReq{
		GroupID:     groupID,
		Topic:       topic,
		PartitionID: partitionID,
		Offset:      offset,
		Metadata:    metadata,
	})
	frame, err := n.roundTrip(protocol.OpCommitReq, protocol.OpCommitResp, payload)
	if err != nil {
		return err
	}
	resp, err := protocol.DecodeCommitResp(frame.Payload)
	if err != nil {
		return err
	}
	return statusToErr(resp.Status)
}

func (n *networkBackend) getOffset(groupID, topic string, partitionID uint32) (uint64, error) {
	payload := protocol.EncodeOffsetReq(protocol.OffsetReq{
		GroupID:     groupID,
		Topic:       topic,
		PartitionID: partitionID,
	})
	frame, err := n.roundTrip(protocol.OpOffsetReq, protocol.OpOffsetResp, payload)
	if err != nil {
		return 0, err
	}
	resp, err := protocol.DecodeOffsetResp(frame.Payload)
	if err != nil {
		return 0, err
	}
	if err := statusToErr(resp.Status); err != nil {
		return 0, err
	}
	return resp.Offset, nil
}

func (n *networkBackend) ping() error {
	payload := protocol.EncodePingReq(protocol.PingReq{Echo: []byte("ping")})
	_, err := n.roundTrip(protocol.OpPingReq, protocol.OpPongResp, payload)
	return err
}

func (n *networkBackend) close() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return nil
	}
	n.closed = true
	return n.conn.Close()
}
