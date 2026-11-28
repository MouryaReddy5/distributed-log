package client

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/MouryaReddy5/distributed-log/internal/protocol"
)

// GroupOptions configures a group member.
type GroupOptions struct {
	Strategy          string        // "range" (default) or "roundrobin"
	SessionTimeout    time.Duration // default 3s
	HeartbeatInterval time.Duration // default SessionTimeout/6
	MaxBytes          int           // per-partition fetch size, default 1 MiB
}

// Message is a record delivered to a group member.
type Message struct {
	Topic     string
	Partition int32
	Offset    int64
	Timestamp int64
	Key       []byte
	Value     []byte
}

// GroupConsumer is a member of a consumer group. The coordinator decides the
// assignment; the member learns about rebalances from heartbeats. Delivery is
// at-least-once: after a rebalance a partition restarts from its last
// committed offset.
type GroupConsumer struct {
	c      *Client
	group  string
	topics []string
	opts   GroupOptions

	mu         sync.Mutex
	memberID   string
	generation int32
	assignment []protocol.TopicPartition
	positions  map[protocol.TopicPartition]int64
	next       int // round-robin cursor for long polls
	closed     bool

	stop chan struct{}
	wg   sync.WaitGroup
}

// JoinGroup joins group, subscribing to topics.
func (c *Client) JoinGroup(ctx context.Context, group string, topics []string, opts GroupOptions) (*GroupConsumer, error) {
	if opts.Strategy == "" {
		opts.Strategy = "range"
	}
	if opts.SessionTimeout <= 0 {
		opts.SessionTimeout = 3 * time.Second
	}
	if opts.HeartbeatInterval <= 0 {
		opts.HeartbeatInterval = opts.SessionTimeout / 6
	}
	if opts.MaxBytes <= 0 {
		opts.MaxBytes = 1 << 20
	}
	g := &GroupConsumer{c: c, group: group, topics: topics, opts: opts,
		positions: map[protocol.TopicPartition]int64{}, stop: make(chan struct{})}
	if err := c.retry(ctx, g.join); err != nil {
		return nil, err
	}
	g.wg.Add(1)
	go g.heartbeatLoop()
	return g, nil
}

func (g *GroupConsumer) join() error {
	addr, err := g.c.controllerAddr()
	if err != nil {
		return err
	}
	g.mu.Lock()
	id := g.memberID
	g.mu.Unlock()
	var resp protocol.GroupStateResponse
	err = g.c.pool.Call(addr, protocol.APIJoinGroup, &protocol.JoinGroupRequest{
		Group: g.group, MemberID: id, Topics: g.topics,
		SessionTimeoutMs: int32(g.opts.SessionTimeout / time.Millisecond), Strategy: g.opts.Strategy,
	}, &resp, 5*time.Second)
	if err != nil {
		g.c.pool.CloseAddr(addr)
		return err
	}
	if resp.Err != protocol.None {
		return resp.Err
	}
	g.install(&resp)
	return nil
}

// install adopts a generation and assignment from the coordinator.
func (g *GroupConsumer) install(resp *protocol.GroupStateResponse) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.memberID = resp.MemberID
	if resp.Generation != g.generation {
		g.generation = resp.Generation
		g.assignment = resp.Assignment
		// Start every partition again from its committed offset.
		g.positions = map[protocol.TopicPartition]int64{}
	}
}

func (g *GroupConsumer) heartbeatLoop() {
	defer g.wg.Done()
	t := time.NewTicker(g.opts.HeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-g.stop:
			return
		case <-t.C:
		}
		addr, err := g.c.controllerAddr()
		if err != nil {
			g.c.RefreshMetadata()
			continue
		}
		g.mu.Lock()
		id := g.memberID
		g.mu.Unlock()
		var resp protocol.GroupStateResponse
		if err := g.c.pool.Call(addr, protocol.APIGroupHeartbeat,
			&protocol.GroupMemberRequest{Group: g.group, MemberID: id}, &resp, 2*time.Second); err != nil {
			g.c.pool.CloseAddr(addr)
			continue
		}
		switch resp.Err {
		case protocol.None:
			g.install(&resp)
		case protocol.UnknownMember:
			// Our session expired (or the coordinator restarted): join again.
			g.join()
		}
	}
}

// Assignment returns the current generation and assigned partitions.
func (g *GroupConsumer) Assignment() (int32, []protocol.TopicPartition) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.generation, append([]protocol.TopicPartition(nil), g.assignment...)
}

// MemberID returns the id the coordinator gave this member.
func (g *GroupConsumer) MemberID() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.memberID
}

// position returns the next offset to read for tp, looking up the committed
// offset (or the log start) the first time.
func (g *GroupConsumer) position(ctx context.Context, gen int32, tp protocol.TopicPartition) (int64, error) {
	g.mu.Lock()
	pos, ok := g.positions[tp]
	g.mu.Unlock()
	if ok {
		return pos, nil
	}
	offs, err := g.c.FetchCommitted(ctx, g.group, []protocol.TopicPartition{tp})
	if err != nil {
		return 0, err
	}
	pos = offs[tp]
	if pos < 0 {
		start, _, err := g.c.ListOffsets(ctx, tp.Topic, tp.Partition)
		if err != nil {
			return 0, err
		}
		pos = start
	}
	g.mu.Lock()
	if g.generation == gen {
		g.positions[tp] = pos
	}
	g.mu.Unlock()
	return pos, nil
}

// Poll returns the next records from the assigned partitions, waiting up to
// maxWait if none are available.
func (g *GroupConsumer) Poll(ctx context.Context, maxWait time.Duration) ([]Message, error) {
	deadline := time.Now().Add(maxWait)
	for {
		gen, tps := g.Assignment()
		var out []Message
		for _, tp := range tps {
			pos, err := g.position(ctx, gen, tp)
			if err != nil {
				return nil, err
			}
			res, err := g.c.Fetch(ctx, tp.Topic, tp.Partition, pos, g.opts.MaxBytes, 0)
			if err != nil {
				return nil, err
			}
			out = append(out, g.deliver(gen, tp, pos, res)...)
		}
		if len(out) > 0 || time.Now().After(deadline) {
			return out, nil
		}
		// Nothing anywhere: long-poll one partition (rotating) for a short while.
		wait := min(time.Until(deadline), 100*time.Millisecond)
		if len(tps) == 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(wait):
			}
			continue
		}
		g.mu.Lock()
		tp := tps[g.next%len(tps)]
		g.next++
		g.mu.Unlock()
		pos, err := g.position(ctx, gen, tp)
		if err != nil {
			return nil, err
		}
		res, err := g.c.Fetch(ctx, tp.Topic, tp.Partition, pos, g.opts.MaxBytes, wait)
		if err != nil {
			return nil, err
		}
		if msgs := g.deliver(gen, tp, pos, res); len(msgs) > 0 {
			return msgs, nil
		}
	}
}

// deliver converts fetched records to messages and advances the position, but
// only if the generation has not changed since the fetch started.
func (g *GroupConsumer) deliver(gen int32, tp protocol.TopicPartition, pos int64, res *FetchResult) []Message {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.generation != gen || g.positions[tp] != pos {
		return nil
	}
	var out []Message
	for _, r := range res.Records {
		out = append(out, Message{Topic: tp.Topic, Partition: tp.Partition, Offset: r.Offset,
			Timestamp: r.Timestamp, Key: r.Key, Value: r.Value})
	}
	if len(res.Records) > 0 {
		g.positions[tp] = res.Records[len(res.Records)-1].Offset + 1
	}
	return out
}

// ErrRebalanced is returned by Commit when the group moved to a new generation.
var ErrRebalanced = errors.New("client: group rebalanced; commit rejected")

// Commit commits the current positions of all assigned partitions.
func (g *GroupConsumer) Commit(ctx context.Context) error {
	g.mu.Lock()
	req := &protocol.OffsetCommitRequest{Group: g.group, MemberID: g.memberID, Generation: g.generation}
	for _, tp := range g.assignment {
		if pos, ok := g.positions[tp]; ok {
			req.Offsets = append(req.Offsets, protocol.PartitionOffset{TopicPartition: tp, Offset: pos})
		}
	}
	g.mu.Unlock()
	if len(req.Offsets) == 0 {
		return nil
	}
	sort.Slice(req.Offsets, func(i, j int) bool {
		a, b := req.Offsets[i], req.Offsets[j]
		return a.Topic < b.Topic || (a.Topic == b.Topic && a.Partition < b.Partition)
	})
	return g.c.retry(ctx, func() error {
		addr, err := g.c.controllerAddr()
		if err != nil {
			return err
		}
		var resp protocol.ErrorResponse
		if err := g.c.pool.Call(addr, protocol.APIOffsetCommit, req, &resp, g.c.timeoutFor(ctx)); err != nil {
			g.c.pool.CloseAddr(addr)
			return err
		}
		switch resp.Err {
		case protocol.None:
			return nil
		case protocol.IllegalGeneration, protocol.UnknownMember:
			return permanent{ErrRebalanced}
		}
		return resp.Err
	})
}

// Close leaves the group (triggering a rebalance for the others).
func (g *GroupConsumer) Close() error {
	if !g.shutdown() {
		return nil
	}
	addr, err := g.c.controllerAddr()
	if err != nil {
		return err
	}
	var resp protocol.ErrorResponse
	return g.c.pool.Call(addr, protocol.APILeaveGroup,
		&protocol.GroupMemberRequest{Group: g.group, MemberID: g.MemberID()}, &resp, 2*time.Second)
}

// Abandon stops heartbeating without leaving, as if the process had crashed.
// The coordinator removes the member after its session timeout.
func (g *GroupConsumer) Abandon() { g.shutdown() }

func (g *GroupConsumer) shutdown() bool {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return false
	}
	g.closed = true
	g.mu.Unlock()
	close(g.stop)
	g.wg.Wait()
	return true
}

// FetchCommitted returns committed offsets (-1 where nothing is committed).
func (c *Client) FetchCommitted(ctx context.Context, group string, tps []protocol.TopicPartition) (map[protocol.TopicPartition]int64, error) {
	out := map[protocol.TopicPartition]int64{}
	err := c.retry(ctx, func() error {
		addr, err := c.controllerAddr()
		if err != nil {
			return err
		}
		var resp protocol.OffsetFetchResponse
		if err := c.pool.Call(addr, protocol.APIOffsetFetch,
			&protocol.OffsetFetchRequest{Group: group, Partitions: tps}, &resp, c.timeoutFor(ctx)); err != nil {
			c.pool.CloseAddr(addr)
			return err
		}
		if resp.Err != protocol.None {
			return resp.Err
		}
		for _, o := range resp.Offsets {
			out[o.TopicPartition] = o.Offset
		}
		return nil
	})
	return out, err
}
