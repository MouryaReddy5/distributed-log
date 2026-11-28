package controller

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/MouryaReddy5/distributed-log/internal/protocol"
	"github.com/MouryaReddy5/distributed-log/internal/storage"
)

// The group coordinator assigns partitions on the server side. Every change in
// membership (join, leave, session timeout) starts a new generation with a
// freshly computed assignment. Members learn the new generation from their
// next heartbeat. Offset commits are fenced: they must name the current
// generation and only cover partitions the member owns in it, so a member that
// has not yet noticed a rebalance cannot overwrite the new owner's progress.

type member struct {
	id             string
	topics         []string
	sessionTimeout time.Duration
	lastSeen       time.Time
}

type group struct {
	name       string
	strategy   string
	generation int32
	members    map[string]*member
	assignment map[string][]protocol.TopicPartition
	offsets    map[protocol.TopicPartition]int64
}

// groupFile is the on-disk form of a group: committed offsets and the last
// generation number (so generations never go backwards after a restart).
type groupFile struct {
	Generation int32            `json:"generation"`
	Offsets    map[string]int64 `json:"offsets"` // "topic/partition" -> offset
}

type coordinator struct {
	mu         sync.Mutex
	dir        string
	groups     map[string]*group
	partitions func(topic string) int
}

func newCoordinator(dir string, partitions func(string) int) (*coordinator, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	c := &coordinator{dir: dir, groups: map[string]*group{}, partitions: partitions}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if filepath.Ext(e.Name()) != ".json" {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		var gf groupFile
		if err := json.Unmarshal(b, &gf); err != nil {
			return nil, err
		}
		name, err := hex.DecodeString(e.Name()[:len(e.Name())-5])
		if err != nil {
			continue
		}
		g := newGroup(string(name))
		g.generation = gf.Generation
		for k, v := range gf.Offsets {
			i := strings.LastIndexByte(k, '/')
			if i < 0 {
				continue
			}
			p, err := strconv.ParseInt(k[i+1:], 10, 32)
			if err != nil {
				continue
			}
			g.offsets[protocol.TopicPartition{Topic: k[:i], Partition: int32(p)}] = v
		}
		c.groups[g.name] = g
	}
	return c, nil
}

func newGroup(name string) *group {
	return &group{
		name: name, members: map[string]*member{},
		assignment: map[string][]protocol.TopicPartition{},
		offsets:    map[protocol.TopicPartition]int64{},
	}
}

func (c *coordinator) group(name string) *group {
	g := c.groups[name]
	if g == nil {
		g = newGroup(name)
		c.groups[name] = g
	}
	return g
}

func (c *coordinator) persist(g *group) error {
	gf := groupFile{Generation: g.generation, Offsets: map[string]int64{}}
	for tp, o := range g.offsets {
		gf.Offsets[tp.Topic+"/"+strconv.Itoa(int(tp.Partition))] = o
	}
	b, err := json.Marshal(&gf)
	if err != nil {
		return err
	}
	return storage.WriteFileAtomic(filepath.Join(c.dir, hex.EncodeToString([]byte(g.name))+".json"), b)
}

func newMemberID() string {
	var b [8]byte
	rand.Read(b[:])
	return "m-" + hex.EncodeToString(b[:])
}

// rebalance starts a new generation and recomputes the assignment.
func (c *coordinator) rebalance(g *group) {
	g.generation++
	subs := map[string][]string{}
	for id, m := range g.members {
		subs[id] = m.topics
	}
	g.assignment = Assign(g.strategy, subs, c.partitions)
	_ = c.persist(g)
}

func (c *coordinator) state(g *group, id string) *protocol.GroupStateResponse {
	return &protocol.GroupStateResponse{
		MemberID: id, Generation: g.generation,
		Assignment: append([]protocol.TopicPartition(nil), g.assignment[id]...),
	}
}

func (c *coordinator) join(req *protocol.JoinGroupRequest, now time.Time) *protocol.GroupStateResponse {
	c.mu.Lock()
	defer c.mu.Unlock()
	if req.Group == "" {
		return &protocol.GroupStateResponse{Err: protocol.InvalidRequest}
	}
	g := c.group(req.Group)
	if len(g.members) == 0 || g.strategy == "" {
		g.strategy = req.Strategy
	}
	id := req.MemberID
	if id == "" {
		id = newMemberID()
	}
	topics := append([]string(nil), req.Topics...)
	sort.Strings(topics)
	timeout := time.Duration(req.SessionTimeoutMs) * time.Millisecond
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	m, ok := g.members[id]
	if ok && equalStrings(m.topics, topics) {
		m.lastSeen = now
		m.sessionTimeout = timeout
		return c.state(g, id)
	}
	g.members[id] = &member{id: id, topics: topics, sessionTimeout: timeout, lastSeen: now}
	c.rebalance(g)
	return c.state(g, id)
}

func (c *coordinator) heartbeat(req *protocol.GroupMemberRequest, now time.Time) *protocol.GroupStateResponse {
	c.mu.Lock()
	defer c.mu.Unlock()
	g := c.groups[req.Group]
	if g == nil || g.members[req.MemberID] == nil {
		return &protocol.GroupStateResponse{Err: protocol.UnknownMember}
	}
	g.members[req.MemberID].lastSeen = now
	return c.state(g, req.MemberID)
}

func (c *coordinator) leave(req *protocol.GroupMemberRequest) *protocol.ErrorResponse {
	c.mu.Lock()
	defer c.mu.Unlock()
	g := c.groups[req.Group]
	if g == nil || g.members[req.MemberID] == nil {
		return &protocol.ErrorResponse{Err: protocol.UnknownMember}
	}
	delete(g.members, req.MemberID)
	c.rebalance(g)
	return &protocol.ErrorResponse{}
}

// expire removes members whose session timed out.
func (c *coordinator) expire(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, g := range c.groups {
		gone := false
		for id, m := range g.members {
			if now.Sub(m.lastSeen) > m.sessionTimeout {
				delete(g.members, id)
				gone = true
			}
		}
		if gone {
			c.rebalance(g)
		}
	}
}

func (c *coordinator) commit(req *protocol.OffsetCommitRequest) *protocol.ErrorResponse {
	c.mu.Lock()
	defer c.mu.Unlock()
	g := c.groups[req.Group]
	if g == nil || g.members[req.MemberID] == nil {
		return &protocol.ErrorResponse{Err: protocol.UnknownMember}
	}
	if req.Generation != g.generation {
		return &protocol.ErrorResponse{Err: protocol.IllegalGeneration}
	}
	owned := map[protocol.TopicPartition]bool{}
	for _, tp := range g.assignment[req.MemberID] {
		owned[tp] = true
	}
	for _, o := range req.Offsets {
		if !owned[o.TopicPartition] {
			return &protocol.ErrorResponse{Err: protocol.IllegalGeneration, Message: "partition not owned: " + o.TopicPartition.String()}
		}
	}
	for _, o := range req.Offsets {
		g.offsets[o.TopicPartition] = o.Offset
	}
	if err := c.persist(g); err != nil {
		return &protocol.ErrorResponse{Err: protocol.Unknown, Message: err.Error()}
	}
	return &protocol.ErrorResponse{}
}

func (c *coordinator) fetch(req *protocol.OffsetFetchRequest) *protocol.OffsetFetchResponse {
	c.mu.Lock()
	defer c.mu.Unlock()
	resp := &protocol.OffsetFetchResponse{}
	g := c.groups[req.Group]
	for _, tp := range req.Partitions {
		off := int64(-1)
		if g != nil {
			if o, ok := g.offsets[tp]; ok {
				off = o
			}
		}
		resp.Offsets = append(resp.Offsets, protocol.PartitionOffset{TopicPartition: tp, Offset: off})
	}
	return resp
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Assign computes a partition assignment. subs maps member id to subscribed
// topics; partitions returns a topic's partition count. Strategy "roundrobin"
// deals all partitions out one at a time; anything else uses "range", which
// gives each member a contiguous block of every topic it subscribes to.
func Assign(strategy string, subs map[string][]string, partitions func(string) int) map[string][]protocol.TopicPartition {
	out := map[string][]protocol.TopicPartition{}
	ids := make([]string, 0, len(subs))
	topicSet := map[string]bool{}
	for id, ts := range subs {
		ids = append(ids, id)
		for _, t := range ts {
			topicSet[t] = true
		}
	}
	sort.Strings(ids)
	topics := make([]string, 0, len(topicSet))
	for t := range topicSet {
		topics = append(topics, t)
	}
	sort.Strings(topics)
	subscribed := func(id, t string) bool {
		for _, x := range subs[id] {
			if x == t {
				return true
			}
		}
		return false
	}
	if strategy == "roundrobin" {
		i := 0
		for _, t := range topics {
			for p := 0; p < partitions(t); p++ {
				// Next member (in rotation) that subscribes to t.
				for k := 0; k < len(ids); k++ {
					id := ids[(i+k)%len(ids)]
					if subscribed(id, t) {
						out[id] = append(out[id], protocol.TopicPartition{Topic: t, Partition: int32(p)})
						i = (i + k + 1) % len(ids)
						break
					}
				}
			}
		}
		return out
	}
	for _, t := range topics {
		var ms []string
		for _, id := range ids {
			if subscribed(id, t) {
				ms = append(ms, id)
			}
		}
		n := partitions(t)
		per, extra := n/len(ms), n%len(ms)
		p := 0
		for i, id := range ms {
			cnt := per
			if i < extra {
				cnt++
			}
			for j := 0; j < cnt; j++ {
				out[id] = append(out[id], protocol.TopicPartition{Topic: t, Partition: int32(p)})
				p++
			}
		}
	}
	return out
}
