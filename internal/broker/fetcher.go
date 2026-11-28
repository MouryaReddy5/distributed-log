package broker

import (
	"sync"
	"time"

	"github.com/MouryaReddy5/distributed-log/internal/protocol"
	"github.com/MouryaReddy5/distributed-log/internal/rpc"
	"github.com/MouryaReddy5/distributed-log/record"
)

// fetcher replicates one partition from its leader. It first finds where the
// local log diverges from the leader's (using leader epochs) and truncates
// there, then repeatedly fetches from its log end offset and appends what it
// gets. A fetcher is bound to one leader epoch; when the controller announces
// a new leader the partition replaces it.
type fetcher struct {
	p      *Partition
	leader int32
	epoch  int32
	done   chan struct{}

	mu   sync.Mutex
	conn *rpc.Conn
	dead bool
}

func newFetcher(p *Partition, leader, epoch int32) *fetcher {
	return &fetcher{p: p, leader: leader, epoch: epoch, done: make(chan struct{})}
}

// stop asks the fetcher to exit and unblocks any in-flight request.
func (f *fetcher) stop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dead {
		return
	}
	f.dead = true
	close(f.done)
	if f.conn != nil {
		f.conn.Close()
	}
}

func (f *fetcher) stopped() bool {
	select {
	case <-f.done:
		return true
	case <-f.p.b.stop:
		return true
	default:
		return false
	}
}

func (f *fetcher) sleep(d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-f.done:
	case <-f.p.b.stop:
	case <-t.C:
	}
}

// getConn returns the fetcher's dedicated connection to the leader.
func (f *fetcher) getConn() (*rpc.Conn, error) {
	addr := f.p.b.brokerAddr(f.leader)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dead {
		return nil, rpc.ErrConnBroken
	}
	if f.conn != nil && !f.conn.Broken() {
		return f.conn, nil
	}
	if addr == "" {
		return nil, rpc.ErrConnBroken
	}
	c, err := rpc.Dial(addr, time.Second)
	if err != nil {
		return nil, err
	}
	f.conn = c
	return c, nil
}

func (f *fetcher) run() {
	defer f.p.b.wg.Done()
	defer f.stop() // closes the connection
	cfg := &f.p.b.cfg
	tp := f.p.tp
	needTruncate := true
	for !f.stopped() {
		c, err := f.getConn()
		if err != nil {
			f.sleep(50 * time.Millisecond)
			continue
		}
		if needTruncate {
			if err := f.truncate(c); err != nil {
				f.sleep(50 * time.Millisecond)
				continue
			}
			needTruncate = false
		}
		req := &protocol.FetchRequest{
			ReplicaID: cfg.ID, LeaderEpoch: f.epoch, Topic: tp.Topic, Partition: tp.Partition,
			Offset: f.p.log.EndOffset(), MaxBytes: int32(cfg.ReplicaFetchMaxBytes),
			MaxWaitMs: int32(cfg.ReplicaFetchWait / time.Millisecond),
		}
		var resp protocol.FetchResponse
		if err := c.Call(protocol.APIFetch, req, &resp, cfg.ReplicaFetchWait+2*time.Second); err != nil {
			f.sleep(20 * time.Millisecond)
			continue
		}
		switch resp.Err {
		case protocol.None:
			if err := f.appendBatches(resp.Records, resp.HighWatermark); err != nil {
				needTruncate = true
			}
		case protocol.OffsetOutOfRange:
			if f.p.log.EndOffset() < resp.LogStartOffset {
				// The leader deleted what we need; start over at its log start.
				f.p.resetTo(f, resp.LogStartOffset)
			}
			needTruncate = true
			f.sleep(20 * time.Millisecond)
		default:
			// NotLeader / FencedLeaderEpoch: wait for new metadata, which will
			// replace this fetcher.
			f.sleep(50 * time.Millisecond)
		}
	}
}

// truncate asks the leader where our latest epoch ends in its log and
// truncates our log to the divergence point.
func (f *fetcher) truncate(c *rpc.Conn) error {
	p := f.p
	e := p.log.LatestEpoch()
	if e < 0 {
		return nil // empty log, nothing to reconcile
	}
	var resp protocol.OffsetsForLeaderEpochResponse
	err := c.Call(protocol.APIOffsetsForLeaderEpoch,
		&protocol.OffsetsForLeaderEpochRequest{Topic: p.tp.Topic, Partition: p.tp.Partition, Epoch: e},
		&resp, 2*time.Second)
	if err != nil {
		return err
	}
	if resp.Err != protocol.None {
		return resp.Err
	}
	var target int64
	if resp.Epoch < 0 {
		target = resp.EndOffset // leader has nothing from any epoch we know
	} else {
		_, mine := p.log.EndOffsetForEpoch(resp.Epoch)
		target = min(resp.EndOffset, mine)
	}
	return p.truncateAsFollower(f, target)
}

func (f *fetcher) appendBatches(buf []byte, leaderHW int64) error {
	batches, err := record.Split(buf)
	if err != nil {
		return err
	}
	p := f.p
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fetcher != f {
		return nil // replaced while the request was in flight
	}
	for _, b := range batches {
		if err := b.Verify(); err != nil {
			return err
		}
		if _, err := p.log.Append(b, false); err != nil {
			p.b.logf("%s: follower append at %d: %v", p.tp, b.BaseOffset(), err)
			return err
		}
	}
	if hw := min(leaderHW, p.log.EndOffset()); hw > p.hw {
		p.hw = hw
	}
	if len(batches) > 0 {
		p.signalLocked()
	}
	return nil
}

func (p *Partition) truncateAsFollower(f *fetcher, offset int64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fetcher != f {
		return nil
	}
	before := p.log.EndOffset()
	end, err := p.log.TruncateTo(offset)
	if err != nil {
		return err
	}
	if end < before {
		p.b.logf("%s: truncated divergent tail %d -> %d", p.tp, before, end)
	}
	if p.hw > end {
		p.hw = end
	}
	return nil
}

func (p *Partition) resetTo(f *fetcher, offset int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fetcher != f {
		return
	}
	if err := p.log.Reset(offset); err != nil {
		p.b.logf("%s: reset to %d: %v", p.tp, offset, err)
	}
	p.hw = offset
}
