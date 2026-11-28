// Package broker implements a broker: it hosts partition replicas, serves
// produce and fetch requests over TCP, replicates partitions it follows from
// their leaders, and maintains the ISR and high watermark for partitions it
// leads. It learns which partitions it leads or follows from the controller,
// whose metadata comes back on every broker heartbeat.
package broker

import (
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/MouryaReddy5/distributed-log/internal/protocol"
	"github.com/MouryaReddy5/distributed-log/internal/rpc"
	"github.com/MouryaReddy5/distributed-log/internal/storage"
	"github.com/MouryaReddy5/distributed-log/record"
)

// Config configures a Broker.
type Config struct {
	ID                   int32
	Addr                 string // listen address; "127.0.0.1:0" picks a free port
	DataDir              string
	ControllerAddr       string
	Log                  storage.Config
	HeartbeatInterval    time.Duration // broker -> controller heartbeat period
	ReplicaLagMax        time.Duration // a follower not caught up for this long leaves the ISR
	MinInsyncReplicas    int           // acks=all fails unless the ISR has at least this many members
	ReplicaFetchWait     time.Duration // follower long-poll time
	ReplicaFetchMaxBytes int
	RetentionInterval    time.Duration
	Logf                 func(format string, args ...any)
}

func (c *Config) defaults() {
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = 100 * time.Millisecond
	}
	if c.ReplicaLagMax <= 0 {
		c.ReplicaLagMax = 2 * time.Second
	}
	if c.MinInsyncReplicas <= 0 {
		c.MinInsyncReplicas = 1
	}
	if c.ReplicaFetchWait <= 0 {
		c.ReplicaFetchWait = 500 * time.Millisecond
	}
	if c.ReplicaFetchMaxBytes <= 0 {
		c.ReplicaFetchMaxBytes = 4 << 20
	}
	if c.RetentionInterval <= 0 {
		c.RetentionInterval = 30 * time.Second
	}
	if c.Log.SegmentBytes <= 0 {
		c.Log = storage.DefaultConfig()
	}
	if c.Logf == nil {
		c.Logf = log.Printf
	}
}

// Broker is a single broker process.
type Broker struct {
	cfg  Config
	srv  *rpc.Server
	pool *rpc.Pool

	mu     sync.Mutex
	md     *protocol.Metadata
	parts  map[protocol.TopicPartition]*Partition
	closed bool

	stop chan struct{}
	wg   sync.WaitGroup
}

// Start starts a broker.
func Start(cfg Config) (*Broker, error) {
	cfg.defaults()
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	b := &Broker{
		cfg:   cfg,
		pool:  rpc.NewPool(),
		parts: map[protocol.TopicPartition]*Partition{},
		stop:  make(chan struct{}),
	}
	srv, err := rpc.Listen(cfg.Addr, b.handle)
	if err != nil {
		return nil, err
	}
	b.srv = srv
	b.wg.Add(2)
	go b.heartbeatLoop()
	go b.maintenanceLoop()
	return b, nil
}

// ID returns the broker id.
func (b *Broker) ID() int32 { return b.cfg.ID }

// Addr returns the broker's listen address.
func (b *Broker) Addr() string { return b.srv.Addr() }

func (b *Broker) logf(format string, args ...any) {
	b.cfg.Logf(fmt.Sprintf("broker %d: ", b.cfg.ID)+format, args...)
}

// Close stops the broker abruptly: no fsync, no handoff. From the cluster's
// point of view it is the same as the process being killed.
func (b *Broker) Close() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	close(b.stop)
	for _, p := range b.parts {
		p.mu.Lock()
		p.stopFetcherLocked()
		p.mu.Unlock()
	}
	b.mu.Unlock()
	b.srv.Close()
	b.wg.Wait()
	b.pool.Close()
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, p := range b.parts {
		p.log.Close()
	}
}

// Partition returns the local replica of tp, or nil.
func (b *Broker) Partition(tp protocol.TopicPartition) *Partition {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.parts[tp]
}

func (b *Broker) brokerAddr(id int32) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.md == nil {
		return ""
	}
	return b.md.BrokerAddr(id)
}

func (b *Broker) callController(api int16, req, resp protocol.Message) error {
	return b.pool.Call(b.cfg.ControllerAddr, api, req, resp, time.Second)
}

func (b *Broker) heartbeatLoop() {
	defer b.wg.Done()
	t := time.NewTicker(b.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		var md protocol.Metadata
		err := b.callController(protocol.APIBrokerHeartbeat,
			&protocol.BrokerHeartbeatRequest{BrokerID: b.cfg.ID, Addr: b.Addr()}, &md)
		if err == nil && md.Err == protocol.None {
			b.applyMetadata(&md)
		} else if err != nil {
			b.pool.CloseAddr(b.cfg.ControllerAddr)
		}
		select {
		case <-b.stop:
			return
		case <-t.C:
		}
	}
}

// applyMetadata installs a metadata snapshot from the controller and applies
// the partition states that involve this broker.
func (b *Broker) applyMetadata(md *protocol.Metadata) {
	b.mu.Lock()
	if b.closed || (b.md != nil && md.Version < b.md.Version) {
		b.mu.Unlock()
		return
	}
	b.md = md
	type work struct {
		p  *Partition
		ps protocol.PartitionState
	}
	var todo []work
	for _, t := range md.Topics {
		for _, ps := range t.Partitions {
			if !contains(ps.Replicas, b.cfg.ID) {
				continue
			}
			tp := protocol.TopicPartition{Topic: t.Name, Partition: ps.Partition}
			p := b.parts[tp]
			if p == nil {
				var err error
				p, err = b.openPartition(tp)
				if err != nil {
					b.logf("open %s: %v", tp, err)
					continue
				}
				b.parts[tp] = p
			}
			todo = append(todo, work{p, ps})
		}
	}
	b.mu.Unlock()
	for _, w := range todo {
		w.p.applyState(w.ps)
	}
}

func (b *Broker) openPartition(tp protocol.TopicPartition) (*Partition, error) {
	dir := filepath.Join(b.cfg.DataDir, fmt.Sprintf("%s-%d", tp.Topic, tp.Partition))
	l, err := storage.Open(dir, b.cfg.Log)
	if err != nil {
		return nil, err
	}
	if l.Recovery.TruncatedBytes > 0 || l.Recovery.DroppedSegs > 0 {
		b.logf("%s: recovery truncated %d bytes, dropped %d segments", tp, l.Recovery.TruncatedBytes, l.Recovery.DroppedSegs)
	}
	return newPartition(b, tp, l), nil
}

// maintenanceLoop shrinks ISRs and applies retention.
func (b *Broker) maintenanceLoop() {
	defer b.wg.Done()
	t := time.NewTicker(b.cfg.ReplicaLagMax / 4)
	defer t.Stop()
	lastRetention := time.Now()
	for {
		select {
		case <-b.stop:
			return
		case now := <-t.C:
			b.mu.Lock()
			parts := make([]*Partition, 0, len(b.parts))
			for _, p := range b.parts {
				parts = append(parts, p)
			}
			b.mu.Unlock()
			for _, p := range parts {
				p.maybeShrinkISR(now)
			}
			if now.Sub(lastRetention) >= b.cfg.RetentionInterval {
				lastRetention = now
				for _, p := range parts {
					if n, err := p.log.ApplyRetention(now, p.HighWatermark()); err == nil && n > 0 {
						b.logf("%s: retention deleted %d segments", p.tp, n)
					}
				}
			}
		}
	}
}

// ---- request handling ----

func decode(body []byte, m protocol.Message) bool {
	r := protocol.NewReader(body)
	m.Decode(r)
	return r.Err() == nil
}

func (b *Broker) handle(api int16, body []byte) []byte {
	switch api {
	case protocol.APIProduce:
		var req protocol.ProduceRequest
		if decode(body, &req) {
			resp := b.produce(&req)
			if resp == nil {
				return nil
			}
			return protocol.Marshal(resp)
		}
	case protocol.APIFetch:
		var req protocol.FetchRequest
		if decode(body, &req) {
			return protocol.Marshal(b.fetch(&req))
		}
	case protocol.APIListOffsets:
		var req protocol.ListOffsetsRequest
		if decode(body, &req) {
			return protocol.Marshal(b.listOffsets(&req))
		}
	case protocol.APIOffsetsForLeaderEpoch:
		var req protocol.OffsetsForLeaderEpochRequest
		if decode(body, &req) {
			return protocol.Marshal(b.offsetsForLeaderEpoch(&req))
		}
	case protocol.APIMetadata:
		b.mu.Lock()
		md := b.md
		b.mu.Unlock()
		if md == nil {
			return protocol.Marshal(&protocol.Metadata{Err: protocol.BrokerUnavailable})
		}
		return protocol.Marshal(md)
	default:
		return protocol.Marshal(&protocol.ErrorResponse{Err: protocol.InvalidRequest, Message: fmt.Sprintf("unknown api %d", api)})
	}
	return protocol.Marshal(&protocol.ErrorResponse{Err: protocol.InvalidRequest, Message: "malformed request"})
}

// produce appends a batch on the leader. For acks=all it waits until the high
// watermark covers the batch while the ISR still has at least
// MinInsyncReplicas members. A nil return means "send no response" (acks=0).
func (b *Broker) produce(req *protocol.ProduceRequest) *protocol.ProduceResponse {
	fail := func(c protocol.Code) *protocol.ProduceResponse {
		if req.Acks == 0 {
			return nil
		}
		return &protocol.ProduceResponse{Err: c, BaseOffset: -1}
	}
	p := b.Partition(protocol.TopicPartition{Topic: req.Topic, Partition: req.Partition})
	if p == nil {
		return fail(protocol.UnknownTopicOrPartition)
	}
	batch := record.Batch(req.Records)
	if err := batch.Verify(); err != nil {
		return fail(protocol.CorruptMessage)
	}
	p.mu.Lock()
	if !p.isLeader {
		p.mu.Unlock()
		return fail(protocol.NotLeader)
	}
	if req.Acks == -1 && len(p.effectiveISRLocked()) < b.cfg.MinInsyncReplicas {
		p.mu.Unlock()
		return fail(protocol.NotEnoughReplicas)
	}
	epoch := p.state.LeaderEpoch
	batch.SetLeaderEpoch(epoch)
	base, err := p.log.Append(batch, true)
	if err != nil {
		p.mu.Unlock()
		if errors.Is(err, storage.ErrClosed) {
			return fail(protocol.ShuttingDown)
		}
		b.logf("%s: append: %v", p.tp, err)
		return fail(protocol.Unknown)
	}
	end := base + int64(batch.Count())
	p.maybeAdvanceHWLocked()
	p.signalLocked()
	p.mu.Unlock()

	switch req.Acks {
	case 0:
		return nil
	case 1:
		return &protocol.ProduceResponse{BaseOffset: base}
	}
	timeout := time.Duration(req.TimeoutMs) * time.Millisecond
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		p.mu.Lock()
		if !p.isLeader || p.state.LeaderEpoch != epoch {
			p.mu.Unlock()
			return fail(protocol.NotLeader)
		}
		if p.hw >= end {
			ok := len(p.effectiveISRLocked()) >= b.cfg.MinInsyncReplicas
			p.mu.Unlock()
			if !ok {
				return fail(protocol.NotEnoughReplicas)
			}
			return &protocol.ProduceResponse{BaseOffset: base}
		}
		ch := p.notify
		p.mu.Unlock()
		select {
		case <-ch:
		case <-timer.C:
			return fail(protocol.RequestTimedOut)
		case <-b.stop:
			return fail(protocol.ShuttingDown)
		}
	}
}

// fetch serves consumers (up to the high watermark) and followers (up to the
// log end offset), long-polling up to MaxWaitMs when nothing is available.
func (b *Broker) fetch(req *protocol.FetchRequest) *protocol.FetchResponse {
	p := b.Partition(protocol.TopicPartition{Topic: req.Topic, Partition: req.Partition})
	if p == nil {
		return &protocol.FetchResponse{Err: protocol.UnknownTopicOrPartition}
	}
	maxBytes := int(req.MaxBytes)
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}
	var timer *time.Timer
	first := true
	for {
		p.mu.Lock()
		if !p.isLeader {
			p.mu.Unlock()
			return &protocol.FetchResponse{Err: protocol.NotLeader}
		}
		if req.LeaderEpoch >= 0 && req.LeaderEpoch != p.state.LeaderEpoch {
			p.mu.Unlock()
			return &protocol.FetchResponse{Err: protocol.FencedLeaderEpoch}
		}
		var limit int64
		if req.ReplicaID >= 0 {
			if first {
				p.updateFollowerLocked(req.ReplicaID, req.Offset, time.Now())
			}
			limit = 1<<63 - 1
		} else {
			limit = p.hw
		}
		hw := p.hw
		ch := p.notify
		p.mu.Unlock()
		first = false

		data, err := p.log.Read(req.Offset, maxBytes, limit)
		if err != nil {
			if errors.Is(err, storage.ErrOffsetOutOfRange) {
				return &protocol.FetchResponse{Err: protocol.OffsetOutOfRange, HighWatermark: hw, LogStartOffset: p.log.StartOffset()}
			}
			return &protocol.FetchResponse{Err: protocol.ShuttingDown}
		}
		if len(data) > 0 || req.MaxWaitMs <= 0 {
			return &protocol.FetchResponse{HighWatermark: hw, LogStartOffset: p.log.StartOffset(), Records: data}
		}
		if timer == nil {
			timer = time.NewTimer(time.Duration(req.MaxWaitMs) * time.Millisecond)
			defer timer.Stop()
		}
		select {
		case <-ch:
		case <-timer.C:
			return &protocol.FetchResponse{HighWatermark: p.HighWatermark(), LogStartOffset: p.log.StartOffset()}
		case <-b.stop:
			return &protocol.FetchResponse{Err: protocol.ShuttingDown}
		}
	}
}

func (b *Broker) listOffsets(req *protocol.ListOffsetsRequest) *protocol.ListOffsetsResponse {
	p := b.Partition(protocol.TopicPartition{Topic: req.Topic, Partition: req.Partition})
	if p == nil {
		return &protocol.ListOffsetsResponse{Err: protocol.UnknownTopicOrPartition}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.isLeader {
		return &protocol.ListOffsetsResponse{Err: protocol.NotLeader}
	}
	return &protocol.ListOffsetsResponse{StartOffset: p.log.StartOffset(), HighWatermark: p.hw}
}

func (b *Broker) offsetsForLeaderEpoch(req *protocol.OffsetsForLeaderEpochRequest) *protocol.OffsetsForLeaderEpochResponse {
	p := b.Partition(protocol.TopicPartition{Topic: req.Topic, Partition: req.Partition})
	if p == nil {
		return &protocol.OffsetsForLeaderEpochResponse{Err: protocol.UnknownTopicOrPartition}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.isLeader {
		return &protocol.OffsetsForLeaderEpochResponse{Err: protocol.NotLeader}
	}
	e, end := p.log.EndOffsetForEpoch(req.Epoch)
	return &protocol.OffsetsForLeaderEpochResponse{Epoch: e, EndOffset: end}
}
