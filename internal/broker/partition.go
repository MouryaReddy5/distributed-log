package broker

import (
	"sort"
	"time"

	"sync"

	"github.com/MouryaReddy5/distributed-log/internal/protocol"
	"github.com/MouryaReddy5/distributed-log/internal/storage"
)

// followerState is what a leader knows about one follower.
type followerState struct {
	leo                int64     // follower's log end offset as of its last fetch; -1 = unknown
	lastCaughtUp       time.Time // last time the follower was known to have everything the leader had
	lastFetchLeaderLEO int64     // leader LEO at the time of the follower's previous fetch
	lastFetchTime      time.Time
}

// Partition is one replica of one partition on this broker.
type Partition struct {
	b   *Broker
	tp  protocol.TopicPartition
	log *storage.Log

	mu          sync.Mutex
	initialized bool                    // a controller state has been applied
	state       protocol.PartitionState // latest controller state applied
	isLeader    bool
	isr         []int32 // ISR as committed by the controller (leader only)
	pendingISR  []int32 // ISR change in flight to the controller, nil if none
	nextPropose time.Time
	hw          int64
	followers   map[int32]*followerState
	epochStart  int64 // LEO when this broker became leader for the current epoch
	notify      chan struct{}
	fetcher     *fetcher
}

func newPartition(b *Broker, tp protocol.TopicPartition, l *storage.Log) *Partition {
	return &Partition{b: b, tp: tp, log: l, notify: make(chan struct{})}
}

// signalLocked wakes everyone waiting for a change (long polls, acks=all).
func (p *Partition) signalLocked() {
	close(p.notify)
	p.notify = make(chan struct{})
}

// effectiveISRLocked is the ISR used for the high watermark and min.insync
// checks: the committed ISR plus any member being added by an in-flight
// proposal. Using the larger set while a change is pending means the leader
// never counts a record as committed unless every replica the controller might
// elect has it.
func (p *Partition) effectiveISRLocked() []int32 {
	if p.pendingISR == nil {
		return p.isr
	}
	out := append([]int32(nil), p.isr...)
	for _, r := range p.pendingISR {
		if !contains(out, r) {
			out = append(out, r)
		}
	}
	return out
}

// maybeAdvanceHWLocked moves the high watermark to the smallest LEO in the
// effective ISR. It never moves backwards.
func (p *Partition) maybeAdvanceHWLocked() {
	if !p.isLeader {
		return
	}
	min := p.log.EndOffset()
	for _, r := range p.effectiveISRLocked() {
		if r == p.b.cfg.ID {
			continue
		}
		f := p.followers[r]
		if f == nil || f.leo < 0 {
			return // a replica in the ISR has not fetched in this epoch yet
		}
		if f.leo < min {
			min = f.leo
		}
	}
	if min > p.hw {
		p.hw = min
		p.signalLocked()
	}
}

// HighWatermark returns the current high watermark.
func (p *Partition) HighWatermark() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.hw
}

// IsLeader reports whether this replica is the leader.
func (p *Partition) IsLeader() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.isLeader
}

// Log exposes the underlying log (for tests).
func (p *Partition) Log() *storage.Log { return p.log }

// applyState applies a controller partition state, switching role if needed.
func (p *Partition) applyState(ps protocol.PartitionState) {
	p.mu.Lock()
	defer p.mu.Unlock()
	cur := p.state
	if p.initialized {
		if ps.LeaderEpoch < cur.LeaderEpoch {
			return
		}
		if ps.LeaderEpoch == cur.LeaderEpoch && ps.Version <= cur.Version {
			return
		}
	}
	me := p.b.cfg.ID
	switch {
	case ps.Leader == me && (!p.isLeader || !p.initialized || ps.LeaderEpoch != cur.LeaderEpoch):
		p.becomeLeaderLocked(ps)
	case ps.Leader == me:
		// Same epoch, newer version: the controller changed the ISR (for
		// example it removed a dead follower).
		p.state = ps.Clone()
		p.isr = append([]int32(nil), ps.ISR...)
		p.maybeAdvanceHWLocked()
		p.signalLocked()
	case p.isLeader || !p.initialized || ps.Leader != cur.Leader || ps.LeaderEpoch != cur.LeaderEpoch:
		p.becomeFollowerLocked(ps)
	default:
		p.state = ps.Clone()
	}
	p.initialized = true
}

func (p *Partition) becomeLeaderLocked(ps protocol.PartitionState) {
	p.stopFetcherLocked()
	p.isLeader = true
	p.state = ps.Clone()
	p.isr = append([]int32(nil), ps.ISR...)
	p.pendingISR = nil
	if err := p.log.AssignEpoch(ps.LeaderEpoch); err != nil {
		p.b.logf("%s: assign epoch: %v", p.tp, err)
	}
	leo := p.log.EndOffset()
	p.epochStart = leo
	if p.hw > leo {
		p.hw = leo
	}
	now := time.Now()
	p.followers = map[int32]*followerState{}
	for _, r := range ps.Replicas {
		if r != p.b.cfg.ID {
			p.followers[r] = &followerState{leo: -1, lastCaughtUp: now, lastFetchTime: now, lastFetchLeaderLEO: leo}
		}
	}
	p.b.logf("%s: leader for epoch %d (leo %d, hw %d, isr %v)", p.tp, ps.LeaderEpoch, leo, p.hw, ps.ISR)
	p.maybeAdvanceHWLocked()
	p.signalLocked()
}

func (p *Partition) becomeFollowerLocked(ps protocol.PartitionState) {
	p.stopFetcherLocked()
	p.isLeader = false
	p.state = ps.Clone()
	p.isr = nil
	p.pendingISR = nil
	p.followers = nil
	if ps.Leader >= 0 {
		p.fetcher = newFetcher(p, ps.Leader, ps.LeaderEpoch)
		p.b.wg.Add(1)
		go p.fetcher.run()
	}
	p.signalLocked()
}

func (p *Partition) stopFetcherLocked() {
	if p.fetcher != nil {
		p.fetcher.stop()
		p.fetcher = nil
	}
}

// updateFollowerLocked records a follower fetch at offset. Kafka's rule for
// "caught up" is used: a follower is caught up at the time of a fetch if it
// asks for an offset >= the leader's LEO at the time of its previous fetch.
func (p *Partition) updateFollowerLocked(id int32, offset int64, now time.Time) {
	f := p.followers[id]
	if f == nil {
		return
	}
	leo := p.log.EndOffset()
	if offset >= f.lastFetchLeaderLEO {
		f.lastCaughtUp = f.lastFetchTime
	}
	if offset >= leo {
		f.lastCaughtUp = now
	}
	f.lastFetchLeaderLEO = leo
	f.lastFetchTime = now
	f.leo = offset
	p.maybeExpandISRLocked(id, now)
	p.maybeAdvanceHWLocked()
}

// maybeExpandISRLocked proposes adding a follower that has caught up to the
// high watermark and to the start of the current leader epoch.
func (p *Partition) maybeExpandISRLocked(id int32, now time.Time) {
	if contains(p.isr, id) || p.pendingISR != nil || now.Before(p.nextPropose) {
		return
	}
	f := p.followers[id]
	if f.leo >= p.hw && f.leo >= p.epochStart {
		p.proposeISRLocked(sorted(append(append([]int32(nil), p.isr...), id)))
	}
}

// maybeShrinkISR drops followers that have not caught up within ReplicaLagMax.
func (p *Partition) maybeShrinkISR(now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.isLeader || p.pendingISR != nil || now.Before(p.nextPropose) {
		return
	}
	var keep []int32
	for _, r := range p.isr {
		if r == p.b.cfg.ID {
			keep = append(keep, r)
			continue
		}
		f := p.followers[r]
		if f != nil && now.Sub(f.lastCaughtUp) <= p.b.cfg.ReplicaLagMax {
			keep = append(keep, r)
		}
	}
	if len(keep) != len(p.isr) {
		p.b.logf("%s: shrinking ISR %v -> %v", p.tp, p.isr, keep)
		p.proposeISRLocked(keep)
	}
}

// proposeISRLocked sends an ISR change to the controller in the background.
// The local ISR only changes once the controller has accepted it.
func (p *Partition) proposeISRLocked(isr []int32) {
	p.pendingISR = isr
	req := &protocol.AlterISRRequest{
		BrokerID: p.b.cfg.ID, Topic: p.tp.Topic, Partition: p.tp.Partition,
		LeaderEpoch: p.state.LeaderEpoch, Version: p.state.Version, ISR: isr,
	}
	epoch := p.state.LeaderEpoch
	p.b.wg.Add(1)
	go func() {
		defer p.b.wg.Done()
		var resp protocol.AlterISRResponse
		err := p.b.callController(protocol.APIAlterISR, req, &resp)
		p.mu.Lock()
		defer p.mu.Unlock()
		if !p.isLeader || p.state.LeaderEpoch != epoch {
			return
		}
		p.pendingISR = nil
		if err != nil {
			p.nextPropose = time.Now().Add(100 * time.Millisecond)
			p.maybeAdvanceHWLocked()
			return
		}
		if resp.Err != protocol.None {
			p.nextPropose = time.Now().Add(100 * time.Millisecond)
		}
		// The controller's reply is authoritative whether or not it accepted.
		if resp.State.LeaderEpoch == epoch && resp.State.Leader == p.b.cfg.ID && resp.State.Version >= p.state.Version {
			p.state = resp.State.Clone()
			p.isr = append([]int32(nil), resp.State.ISR...)
		}
		p.maybeAdvanceHWLocked()
		p.signalLocked()
	}()
}

func contains(s []int32, x int32) bool {
	for _, v := range s {
		if v == x {
			return true
		}
	}
	return false
}

func sorted(s []int32) []int32 {
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return s
}
