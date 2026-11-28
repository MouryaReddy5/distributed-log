// Package controller implements the cluster controller: it owns topic and
// partition metadata (replica assignment, leader, leader epoch, ISR), tracks
// broker liveness through heartbeats, elects a new leader from the ISR when a
// leader's broker stops heartbeating, and commits ISR changes requested by
// partition leaders. It also hosts the consumer-group coordinator.
//
// There is exactly one controller process and it is not replicated: if it is
// down, no leader election, ISR change, topic creation or group operation can
// happen (existing leaders keep serving produce and fetch).
package controller

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/MouryaReddy5/distributed-log/internal/protocol"
	"github.com/MouryaReddy5/distributed-log/internal/rpc"
	"github.com/MouryaReddy5/distributed-log/internal/storage"
)

// Config configures a Controller.
type Config struct {
	Addr           string        // listen address, e.g. "127.0.0.1:9000"
	DataDir        string        // where metadata and group offsets are stored
	SessionTimeout time.Duration // a broker is dead after this long without a heartbeat
	CheckInterval  time.Duration // how often liveness and group sessions are checked
	Logf           func(format string, args ...any)
}

func (c *Config) defaults() {
	if c.SessionTimeout <= 0 {
		c.SessionTimeout = 2 * time.Second
	}
	if c.CheckInterval <= 0 {
		c.CheckInterval = 50 * time.Millisecond
	}
	if c.Logf == nil {
		c.Logf = log.Printf
	}
}

// persisted is the durable controller state.
type persisted struct {
	Version int64                                `json:"version"`
	Brokers map[int32]string                     `json:"brokers"` // last known address of each broker
	Topics  map[string][]protocol.PartitionState `json:"topics"`
}

// Controller is the cluster controller.
type Controller struct {
	cfg    Config
	mu     sync.Mutex
	st     persisted
	live   map[int32]time.Time // broker id -> last heartbeat
	srv    *rpc.Server
	groups *coordinator
	stop   chan struct{}
	wg     sync.WaitGroup
}

// Start loads state from cfg.DataDir and starts serving.
func Start(cfg Config) (*Controller, error) {
	cfg.defaults()
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	c := &Controller{
		cfg:  cfg,
		live: map[int32]time.Time{},
		stop: make(chan struct{}),
		st:   persisted{Brokers: map[int32]string{}, Topics: map[string][]protocol.PartitionState{}},
	}
	if b, err := os.ReadFile(c.statePath()); err == nil {
		if err := json.Unmarshal(b, &c.st); err != nil {
			return nil, fmt.Errorf("controller state: %w", err)
		}
		if c.st.Brokers == nil {
			c.st.Brokers = map[int32]string{}
		}
		if c.st.Topics == nil {
			c.st.Topics = map[string][]protocol.PartitionState{}
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	// After a restart, give every known broker a full session to check in
	// before declaring it dead.
	now := time.Now()
	for id := range c.st.Brokers {
		c.live[id] = now
	}
	g, err := newCoordinator(filepath.Join(cfg.DataDir, "groups"), c.partitionCount)
	if err != nil {
		return nil, err
	}
	c.groups = g
	srv, err := rpc.Listen(cfg.Addr, c.handle)
	if err != nil {
		return nil, err
	}
	c.srv = srv
	c.wg.Add(1)
	go c.tickLoop()
	return c, nil
}

// Addr returns the controller's listen address.
func (c *Controller) Addr() string { return c.srv.Addr() }

// Close stops the controller.
func (c *Controller) Close() {
	select {
	case <-c.stop:
		return
	default:
	}
	close(c.stop)
	c.srv.Close()
	c.wg.Wait()
}

func (c *Controller) statePath() string { return filepath.Join(c.cfg.DataDir, "controller.json") }

// commitLocked bumps the metadata version and persists the state.
func (c *Controller) commitLocked() {
	c.st.Version++
	b, err := json.MarshalIndent(&c.st, "", " ")
	if err == nil {
		err = storage.WriteFileAtomic(c.statePath(), b)
	}
	if err != nil {
		c.cfg.Logf("controller: persist state: %v", err)
	}
}

func (c *Controller) tickLoop() {
	defer c.wg.Done()
	t := time.NewTicker(c.cfg.CheckInterval)
	defer t.Stop()
	for {
		select {
		case <-c.stop:
			return
		case now := <-t.C:
			c.checkBrokers(now)
			c.groups.expire(now)
		}
	}
}

func (c *Controller) alive(id int32) bool {
	_, ok := c.live[id]
	return ok
}

// checkBrokers expires brokers whose session timed out and elects leaders for
// partitions that have none.
func (c *Controller) checkBrokers(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	changed := false
	for id, last := range c.live {
		if now.Sub(last) > c.cfg.SessionTimeout {
			delete(c.live, id)
			c.cfg.Logf("controller: broker %d session expired", id)
			c.brokerDiedLocked(id)
			changed = true
		}
	}
	if c.electOfflineLocked() {
		changed = true
	}
	if changed {
		c.commitLocked()
	}
}

// brokerDiedLocked moves leadership away from a dead broker and removes it
// from every ISR. A new leader is only ever chosen from the ISR (no unclean
// election); if no ISR member is alive the partition goes offline and keeps its
// last ISR so that one of those replicas can lead when it returns.
func (c *Controller) brokerDiedLocked(id int32) {
	for topic, parts := range c.st.Topics {
		for i := range parts {
			p := &parts[i]
			if !contains(p.ISR, id) && p.Leader != id {
				continue
			}
			rest := remove(p.ISR, id)
			if p.Leader == id {
				p.LeaderEpoch++
				p.Leader = -1
				for _, r := range p.Replicas {
					if contains(rest, r) && c.alive(r) {
						p.Leader = r
						break
					}
				}
				if len(rest) > 0 {
					p.ISR = rest
				}
				c.cfg.Logf("controller: %s-%d leader %d -> %d (epoch %d, isr %v)", topic, p.Partition, id, p.Leader, p.LeaderEpoch, p.ISR)
			} else if len(rest) > 0 {
				p.ISR = rest
			}
			p.Version++
		}
	}
}

// electOfflineLocked elects a leader for offline partitions whose ISR has a
// live member again.
func (c *Controller) electOfflineLocked() bool {
	changed := false
	for topic, parts := range c.st.Topics {
		for i := range parts {
			p := &parts[i]
			if p.Leader != -1 {
				continue
			}
			for _, r := range p.Replicas {
				if contains(p.ISR, r) && c.alive(r) {
					p.Leader = r
					p.LeaderEpoch++
					p.Version++
					changed = true
					c.cfg.Logf("controller: %s-%d back online, leader %d (epoch %d)", topic, p.Partition, r, p.LeaderEpoch)
					break
				}
			}
		}
	}
	return changed
}

func (c *Controller) partitionCount(topic string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.st.Topics[topic])
}

// metadataLocked builds the metadata snapshot.
func (c *Controller) metadataLocked() *protocol.Metadata {
	md := &protocol.Metadata{Version: c.st.Version, ControllerAddr: c.Addr()}
	for id := range c.live {
		md.Brokers = append(md.Brokers, protocol.BrokerInfo{ID: id, Addr: c.st.Brokers[id]})
	}
	sort.Slice(md.Brokers, func(i, j int) bool { return md.Brokers[i].ID < md.Brokers[j].ID })
	names := make([]string, 0, len(c.st.Topics))
	for n := range c.st.Topics {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		tm := protocol.TopicMetadata{Name: n}
		for _, p := range c.st.Topics[n] {
			tm.Partitions = append(tm.Partitions, p.Clone())
		}
		md.Topics = append(md.Topics, tm)
	}
	return md
}

func (c *Controller) handle(api int16, body []byte) []byte {
	switch api {
	case protocol.APIBrokerHeartbeat:
		var req protocol.BrokerHeartbeatRequest
		if decode(body, &req) {
			return protocol.Marshal(c.heartbeat(&req))
		}
	case protocol.APIMetadata:
		c.mu.Lock()
		md := c.metadataLocked()
		c.mu.Unlock()
		return protocol.Marshal(md)
	case protocol.APICreateTopic:
		var req protocol.CreateTopicRequest
		if decode(body, &req) {
			return protocol.Marshal(c.createTopic(&req))
		}
	case protocol.APIAlterISR:
		var req protocol.AlterISRRequest
		if decode(body, &req) {
			return protocol.Marshal(c.alterISR(&req))
		}
	case protocol.APIJoinGroup:
		var req protocol.JoinGroupRequest
		if decode(body, &req) {
			return protocol.Marshal(c.groups.join(&req, time.Now()))
		}
	case protocol.APIGroupHeartbeat:
		var req protocol.GroupMemberRequest
		if decode(body, &req) {
			return protocol.Marshal(c.groups.heartbeat(&req, time.Now()))
		}
	case protocol.APILeaveGroup:
		var req protocol.GroupMemberRequest
		if decode(body, &req) {
			return protocol.Marshal(c.groups.leave(&req))
		}
	case protocol.APIOffsetCommit:
		var req protocol.OffsetCommitRequest
		if decode(body, &req) {
			return protocol.Marshal(c.groups.commit(&req))
		}
	case protocol.APIOffsetFetch:
		var req protocol.OffsetFetchRequest
		if decode(body, &req) {
			return protocol.Marshal(c.groups.fetch(&req))
		}
	default:
		return protocol.Marshal(&protocol.ErrorResponse{Err: protocol.InvalidRequest, Message: fmt.Sprintf("unknown api %d", api)})
	}
	return protocol.Marshal(&protocol.ErrorResponse{Err: protocol.InvalidRequest, Message: "malformed request"})
}

func decode(body []byte, m protocol.Message) bool {
	r := protocol.NewReader(body)
	m.Decode(r)
	return r.Err() == nil
}

func (c *Controller) heartbeat(req *protocol.BrokerHeartbeatRequest) *protocol.Metadata {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, wasAlive := c.live[req.BrokerID]
	c.live[req.BrokerID] = time.Now()
	changed := false
	if c.st.Brokers[req.BrokerID] != req.Addr {
		c.st.Brokers[req.BrokerID] = req.Addr
		changed = true
	}
	if !wasAlive {
		c.cfg.Logf("controller: broker %d registered at %s", req.BrokerID, req.Addr)
		changed = true
		c.electOfflineLocked()
	}
	if changed {
		c.commitLocked()
	}
	return c.metadataLocked()
}

func (c *Controller) createTopic(req *protocol.CreateTopicRequest) *protocol.ErrorResponse {
	c.mu.Lock()
	defer c.mu.Unlock()
	if req.Name == "" || len(req.Name) > 200 {
		return &protocol.ErrorResponse{Err: protocol.InvalidTopic, Message: "bad topic name"}
	}
	if _, ok := c.st.Topics[req.Name]; ok {
		return &protocol.ErrorResponse{Err: protocol.TopicExists, Message: req.Name}
	}
	var ids []int32
	for id := range c.live {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	if req.Partitions < 1 || req.ReplicationFactor < 1 || int(req.ReplicationFactor) > len(ids) {
		return &protocol.ErrorResponse{Err: protocol.InvalidRequest,
			Message: fmt.Sprintf("need partitions>=1 and 1<=replication<=%d live brokers", len(ids))}
	}
	parts := make([]protocol.PartitionState, req.Partitions)
	// Spread leaders round-robin; replica k of partition p is broker (p+k) mod n.
	start := len(c.st.Topics) // vary the starting broker between topics
	for p := range parts {
		reps := make([]int32, req.ReplicationFactor)
		for k := range reps {
			reps[k] = ids[(start+p+k)%len(ids)]
		}
		parts[p] = protocol.PartitionState{
			Partition: int32(p), Leader: reps[0], LeaderEpoch: 0,
			Replicas: reps, ISR: append([]int32(nil), reps...),
		}
	}
	c.st.Topics[req.Name] = parts
	c.commitLocked()
	c.cfg.Logf("controller: created topic %s (%d partitions, rf %d)", req.Name, req.Partitions, req.ReplicationFactor)
	return &protocol.ErrorResponse{}
}

// alterISR applies an ISR change proposed by the partition leader. The request
// must name the current leader epoch and partition version; anything else is
// stale and rejected, and the leader learns the current state from the reply.
func (c *Controller) alterISR(req *protocol.AlterISRRequest) *protocol.AlterISRResponse {
	c.mu.Lock()
	defer c.mu.Unlock()
	parts := c.st.Topics[req.Topic]
	if req.Partition < 0 || int(req.Partition) >= len(parts) {
		return &protocol.AlterISRResponse{Err: protocol.UnknownTopicOrPartition}
	}
	p := &parts[req.Partition]
	if p.Leader != req.BrokerID || p.LeaderEpoch != req.LeaderEpoch {
		return &protocol.AlterISRResponse{Err: protocol.FencedLeaderEpoch, State: p.Clone()}
	}
	if p.Version != req.Version {
		return &protocol.AlterISRResponse{Err: protocol.StaleVersion, State: p.Clone()}
	}
	if !contains(req.ISR, p.Leader) {
		return &protocol.AlterISRResponse{Err: protocol.InvalidRequest, State: p.Clone()}
	}
	for _, r := range req.ISR {
		if !contains(p.Replicas, r) {
			return &protocol.AlterISRResponse{Err: protocol.InvalidRequest, State: p.Clone()}
		}
		if !contains(p.ISR, r) && !c.alive(r) {
			// Never add a broker the controller considers dead.
			return &protocol.AlterISRResponse{Err: protocol.BrokerUnavailable, State: p.Clone()}
		}
	}
	p.ISR = sortedCopy(req.ISR)
	p.Version++
	c.commitLocked()
	return &protocol.AlterISRResponse{State: p.Clone()}
}

func contains(s []int32, x int32) bool {
	for _, v := range s {
		if v == x {
			return true
		}
	}
	return false
}

func remove(s []int32, x int32) []int32 {
	out := make([]int32, 0, len(s))
	for _, v := range s {
		if v != x {
			out = append(out, v)
		}
	}
	return out
}

func sortedCopy(s []int32) []int32 {
	out := append([]int32(nil), s...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
