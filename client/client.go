// Package client is the Go client: metadata discovery, producing, fetching,
// topic creation and group consumption.
package client

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/MouryaReddy5/distributed-log/internal/protocol"
	"github.com/MouryaReddy5/distributed-log/internal/rpc"
	"github.com/MouryaReddy5/distributed-log/record"
)

// Acks values for Produce.
const (
	AcksNone   int8 = 0
	AcksLeader int8 = 1
	AcksAll    int8 = -1
)

// Client talks to a cluster. It is safe for concurrent use.
type Client struct {
	bootstrap      []string
	pool           *rpc.Pool
	RequestTimeout time.Duration
	RetryBackoff   time.Duration

	mu sync.Mutex
	md *protocol.Metadata
}

// New returns a client that discovers the cluster through the given broker
// (or controller) addresses.
func New(bootstrap ...string) *Client {
	return &Client{
		bootstrap:      bootstrap,
		pool:           rpc.NewPool(),
		RequestTimeout: 10 * time.Second,
		RetryBackoff:   50 * time.Millisecond,
	}
}

// Close releases connections.
func (c *Client) Close() { c.pool.Close() }

// RefreshMetadata fetches fresh metadata from the first address that answers.
func (c *Client) RefreshMetadata() (*protocol.Metadata, error) {
	c.mu.Lock()
	var addrs []string
	if c.md != nil {
		for _, b := range c.md.Brokers {
			addrs = append(addrs, b.Addr)
		}
	}
	addrs = append(addrs, c.bootstrap...)
	if c.md != nil && c.md.ControllerAddr != "" {
		addrs = append(addrs, c.md.ControllerAddr)
	}
	c.mu.Unlock()
	var lastErr error = errors.New("client: no bootstrap addresses")
	for _, a := range addrs {
		var md protocol.Metadata
		if err := c.pool.Call(a, protocol.APIMetadata, &protocol.MetadataRequest{}, &md, 2*time.Second); err != nil {
			c.pool.CloseAddr(a)
			lastErr = err
			continue
		}
		if md.Err != protocol.None {
			lastErr = md.Err
			continue
		}
		c.mu.Lock()
		if c.md == nil || md.Version >= c.md.Version {
			c.md = &md
		}
		cur := c.md
		c.mu.Unlock()
		return cur, nil
	}
	return nil, lastErr
}

// Metadata returns cached metadata, fetching it if there is none.
func (c *Client) Metadata() (*protocol.Metadata, error) {
	c.mu.Lock()
	md := c.md
	c.mu.Unlock()
	if md != nil {
		return md, nil
	}
	return c.RefreshMetadata()
}

// Partitions returns the number of partitions of topic.
func (c *Client) Partitions(topic string) (int, error) {
	md, err := c.Metadata()
	if err != nil {
		return 0, err
	}
	t := md.Topic(topic)
	if t == nil {
		if md, err = c.RefreshMetadata(); err != nil {
			return 0, err
		}
		if t = md.Topic(topic); t == nil {
			return 0, protocol.UnknownTopicOrPartition
		}
	}
	return len(t.Partitions), nil
}

// PartitionState returns the cached controller state of one partition.
func (c *Client) PartitionState(topic string, partition int32) (protocol.PartitionState, error) {
	md, err := c.Metadata()
	if err != nil {
		return protocol.PartitionState{}, err
	}
	t := md.Topic(topic)
	if t == nil || partition < 0 || int(partition) >= len(t.Partitions) {
		return protocol.PartitionState{}, protocol.UnknownTopicOrPartition
	}
	return t.Partitions[partition].Clone(), nil
}

func (c *Client) leaderAddr(topic string, partition int32) (string, error) {
	ps, err := c.PartitionState(topic, partition)
	if err != nil {
		return "", err
	}
	if ps.Leader < 0 {
		return "", protocol.NotLeader
	}
	c.mu.Lock()
	addr := c.md.BrokerAddr(ps.Leader)
	c.mu.Unlock()
	if addr == "" {
		return "", protocol.BrokerUnavailable
	}
	return addr, nil
}

func (c *Client) controllerAddr() (string, error) {
	md, err := c.Metadata()
	if err != nil {
		return "", err
	}
	if md.ControllerAddr == "" {
		return "", protocol.NotController
	}
	return md.ControllerAddr, nil
}

// permanent marks an error that retry must return immediately.
type permanent struct{ error }

func (p permanent) Unwrap() error { return p.error }

// retry runs op until it succeeds, returns a non-retriable error or ctx ends.
// Transport errors and retriable protocol errors refresh metadata first.
func (c *Client) retry(ctx context.Context, op func() error) error {
	for {
		err := op()
		if err == nil {
			return nil
		}
		var perm permanent
		if errors.As(err, &perm) {
			return perm.error
		}
		var code protocol.Code
		if errors.As(err, &code) && !code.Retriable() {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (last error: %v)", ctx.Err(), err)
		case <-time.After(c.RetryBackoff):
		}
		c.RefreshMetadata()
	}
}

func (c *Client) timeoutFor(ctx context.Context) time.Duration {
	t := c.RequestTimeout
	if dl, ok := ctx.Deadline(); ok {
		if d := time.Until(dl); d < t {
			t = d
		}
	}
	if t < 10*time.Millisecond {
		t = 10 * time.Millisecond
	}
	return t
}

// CreateTopic creates a topic through the controller.
func (c *Client) CreateTopic(ctx context.Context, name string, partitions, replication int) error {
	return c.retry(ctx, func() error {
		addr, err := c.controllerAddr()
		if err != nil {
			return err
		}
		var resp protocol.ErrorResponse
		if err := c.pool.Call(addr, protocol.APICreateTopic, &protocol.CreateTopicRequest{
			Name: name, Partitions: int32(partitions), ReplicationFactor: int32(replication),
		}, &resp, c.timeoutFor(ctx)); err != nil {
			return err
		}
		if resp.Err != protocol.None {
			return fmt.Errorf("%w: %s", resp.Err, resp.Message)
		}
		return nil
	})
}

// WaitForLeaders blocks until every partition of topic has a leader that
// answers ListOffsets.
func (c *Client) WaitForLeaders(ctx context.Context, topic string) error {
	return c.retry(ctx, func() error {
		n, err := c.Partitions(topic)
		if err != nil {
			return err
		}
		for p := 0; p < n; p++ {
			if _, _, err := c.listOffsetsOnce(ctx, topic, int32(p)); err != nil {
				return err
			}
		}
		return nil
	})
}

// Produce sends records to one partition as a single batch and returns the
// base offset assigned by the leader (or -1 for acks=0). It retries on leader
// changes until ctx ends. A retry after a lost response can write the batch
// twice: there is no idempotent producer.
func (c *Client) Produce(ctx context.Context, topic string, partition int32, acks int8, recs []record.Record) (int64, error) {
	return c.ProduceBatch(ctx, topic, partition, acks, record.Build(time.Now().UnixMilli(), recs))
}

// ProduceBatch is Produce with a pre-built batch.
func (c *Client) ProduceBatch(ctx context.Context, topic string, partition int32, acks int8, b record.Batch) (int64, error) {
	base := int64(-1)
	err := c.retry(ctx, func() error {
		addr, err := c.leaderAddr(topic, partition)
		if err != nil {
			return err
		}
		req := &protocol.ProduceRequest{
			Topic: topic, Partition: partition, Acks: acks,
			TimeoutMs: int32(c.timeoutFor(ctx) / time.Millisecond), Records: b,
		}
		if acks == AcksNone {
			if err := c.pool.Send(addr, protocol.APIProduce, req, c.timeoutFor(ctx)); err != nil {
				c.pool.CloseAddr(addr)
				return err
			}
			return nil
		}
		var resp protocol.ProduceResponse
		if err := c.pool.Call(addr, protocol.APIProduce, req, &resp, c.timeoutFor(ctx)+time.Second); err != nil {
			c.pool.CloseAddr(addr)
			return err
		}
		if resp.Err != protocol.None {
			return resp.Err
		}
		base = resp.BaseOffset
		return nil
	})
	return base, err
}

// FetchResult is the outcome of one fetch.
type FetchResult struct {
	Records        []record.Record // records at or after the requested offset
	HighWatermark  int64
	LogStartOffset int64
	NextOffset     int64 // offset to fetch next
}

// Fetch reads from a partition's leader starting at offset, waiting up to
// maxWait for data. Only records below the high watermark are ever returned.
func (c *Client) Fetch(ctx context.Context, topic string, partition int32, offset int64, maxBytes int, maxWait time.Duration) (*FetchResult, error) {
	var out *FetchResult
	err := c.retry(ctx, func() error {
		addr, err := c.leaderAddr(topic, partition)
		if err != nil {
			return err
		}
		req := &protocol.FetchRequest{
			ReplicaID: -1, LeaderEpoch: -1, Topic: topic, Partition: partition,
			Offset: offset, MaxBytes: int32(maxBytes), MaxWaitMs: int32(maxWait / time.Millisecond),
		}
		var resp protocol.FetchResponse
		if err := c.pool.Call(addr, protocol.APIFetch, req, &resp, maxWait+c.timeoutFor(ctx)); err != nil {
			c.pool.CloseAddr(addr)
			return err
		}
		if resp.Err != protocol.None {
			if resp.Err == protocol.OffsetOutOfRange {
				return fmt.Errorf("%w: offset %d, log start %d", resp.Err, offset, resp.LogStartOffset)
			}
			return resp.Err
		}
		batches, err := record.Split(resp.Records)
		if err != nil {
			return err
		}
		res := &FetchResult{HighWatermark: resp.HighWatermark, LogStartOffset: resp.LogStartOffset, NextOffset: offset}
		for _, b := range batches {
			if err := b.Verify(); err != nil {
				return protocol.CorruptMessage
			}
			rs, _ := b.Records()
			for _, r := range rs {
				if r.Offset >= offset {
					res.Records = append(res.Records, r)
				}
			}
			if b.NextOffset() > res.NextOffset {
				res.NextOffset = b.NextOffset()
			}
		}
		out = res
		return nil
	})
	return out, err
}

func (c *Client) listOffsetsOnce(ctx context.Context, topic string, partition int32) (int64, int64, error) {
	addr, err := c.leaderAddr(topic, partition)
	if err != nil {
		return 0, 0, err
	}
	var resp protocol.ListOffsetsResponse
	if err := c.pool.Call(addr, protocol.APIListOffsets,
		&protocol.ListOffsetsRequest{Topic: topic, Partition: partition}, &resp, c.timeoutFor(ctx)); err != nil {
		c.pool.CloseAddr(addr)
		return 0, 0, err
	}
	return resp.StartOffset, resp.HighWatermark, resp.Err.Err()
}

// ListOffsets returns a partition's log start offset and high watermark.
func (c *Client) ListOffsets(ctx context.Context, topic string, partition int32) (start, hw int64, err error) {
	err = c.retry(ctx, func() error {
		var e error
		start, hw, e = c.listOffsetsOnce(ctx, topic, partition)
		return e
	})
	return
}
