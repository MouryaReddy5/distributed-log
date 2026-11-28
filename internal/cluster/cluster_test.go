package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MouryaReddy5/distributed-log/client"
	"github.com/MouryaReddy5/distributed-log/internal/protocol"
	"github.com/MouryaReddy5/distributed-log/record"
)

func startCluster(t *testing.T, opts Options) *Cluster {
	t.Helper()
	c, err := Start(t.TempDir(), opts)
	if err != nil {
		t.Fatalf("start cluster: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

func ctxT(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func createTopic(t *testing.T, cl *client.Client, name string, parts, rf int) {
	t.Helper()
	ctx := ctxT(t, 10*time.Second)
	if err := cl.CreateTopic(ctx, name, parts, rf); err != nil {
		t.Fatalf("create topic: %v", err)
	}
	if err := cl.WaitForLeaders(ctx, name); err != nil {
		t.Fatalf("wait for leaders: %v", err)
	}
}

// leaderOf returns the current leader of a partition according to the controller.
func leaderOf(t *testing.T, c *Cluster, topic string, p int32) int32 {
	t.Helper()
	cl := client.New(c.ControllerAddr())
	defer cl.Close()
	if _, err := cl.RefreshMetadata(); err != nil {
		t.Fatal(err)
	}
	ps, err := cl.PartitionState(topic, p)
	if err != nil {
		t.Fatal(err)
	}
	return ps.Leader
}

// waitFor polls cond until it holds or the timeout expires.
func waitFor(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// readPartition reads every committed record of a partition and checks that
// offsets are contiguous, start at the log start and never reach the high
// watermark reported with them.
func readPartition(t *testing.T, cl *client.Client, topic string, p int32) []record.Record {
	t.Helper()
	ctx := ctxT(t, 20*time.Second)
	start, hw, err := cl.ListOffsets(ctx, topic, p)
	if err != nil {
		t.Fatal(err)
	}
	var out []record.Record
	off := start
	for off < hw {
		res, err := cl.Fetch(ctx, topic, p, off, 1<<20, 0)
		if err != nil {
			t.Fatalf("fetch %s-%d@%d: %v", topic, p, off, err)
		}
		for _, r := range res.Records {
			if r.Offset != off {
				t.Fatalf("%s-%d: got offset %d, want %d (gap or reorder)", topic, p, r.Offset, off)
			}
			if r.Offset >= res.HighWatermark {
				t.Fatalf("%s-%d: record %d at/above high watermark %d", topic, p, r.Offset, res.HighWatermark)
			}
			out = append(out, r)
			off++
		}
	}
	return out
}

// replicasConverge waits until every replica of the partition has the same
// log end offset and then compares the logs record by record.
func replicasConverge(t *testing.T, c *Cluster, topic string, p int32, ids []int32) {
	t.Helper()
	tp := protocol.TopicPartition{Topic: topic, Partition: p}
	waitFor(t, 15*time.Second, "replicas to converge", func() bool {
		var end int64 = -1
		for _, id := range ids {
			b := c.Broker(id)
			if b == nil || b.Partition(tp) == nil {
				return false
			}
			e := b.Partition(tp).Log().EndOffset()
			if end >= 0 && e != end {
				return false
			}
			end = e
		}
		return true
	})
	var ref []byte
	for i, id := range ids {
		l := c.Broker(id).Partition(tp).Log()
		var all []byte
		for off := l.StartOffset(); off < l.EndOffset(); {
			buf, err := l.Read(off, 1<<20, 1<<62)
			if err != nil {
				t.Fatal(err)
			}
			bs, _ := record.Split(buf)
			for _, b := range bs {
				// Compare offsets, epochs and payloads; the bytes must be identical.
				all = append(all, b...)
				off = b.NextOffset()
			}
		}
		if i == 0 {
			ref = all
		} else if !bytes.Equal(ref, all) {
			t.Fatalf("replica %d log differs from replica %d (%d vs %d bytes)", id, ids[0], len(all), len(ref))
		}
	}
}

func TestProduceConsumeRoundTrip(t *testing.T) {
	c := startCluster(t, Options{})
	cl := c.Client()
	defer cl.Close()
	createTopic(t, cl, "orders", 3, 3)
	ctx := ctxT(t, 20*time.Second)
	want := map[int32][]string{}
	for i := 0; i < 90; i++ {
		p := int32(i % 3)
		v := fmt.Sprintf("msg-%d", i)
		base, err := cl.Produce(ctx, "orders", p, client.AcksAll, []record.Record{{Key: []byte("k"), Value: []byte(v)}})
		if err != nil {
			t.Fatal(err)
		}
		if base != int64(len(want[p])) {
			t.Fatalf("partition %d: base offset %d, want %d", p, base, len(want[p]))
		}
		want[p] = append(want[p], v)
	}
	for p := int32(0); p < 3; p++ {
		got := readPartition(t, cl, "orders", p)
		if len(got) != len(want[p]) {
			t.Fatalf("partition %d: read %d records, want %d", p, len(got), len(want[p]))
		}
		for i, r := range got {
			if string(r.Value) != want[p][i] {
				t.Fatalf("partition %d offset %d: %q, want %q", p, i, r.Value, want[p][i])
			}
		}
		replicasConverge(t, c, "orders", p, []int32{1, 2, 3})
	}
}

// producer writes unique values to one partition until stopped and records
// which ones were acknowledged.
type producer struct {
	mu    sync.Mutex
	acked map[string]int64 // value -> offset
	errs  int
}

func runProducers(ctx context.Context, cl *client.Client, topic string, p int32, acks int8, n int, stop <-chan struct{}) (*producer, *sync.WaitGroup) {
	pr := &producer{acked: map[string]int64{}}
	var wg sync.WaitGroup
	for w := 0; w < n; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				var recs []record.Record
				vals := make([]string, 3)
				for j := range vals {
					vals[j] = fmt.Sprintf("w%d-%d-%d", w, i, j)
					recs = append(recs, record.Record{Value: []byte(vals[j])})
				}
				rctx, cancel := context.WithTimeout(ctx, 3*time.Second)
				base, err := cl.Produce(rctx, topic, p, acks, recs)
				cancel()
				pr.mu.Lock()
				if err != nil {
					pr.errs++
				} else {
					for j, v := range vals {
						pr.acked[v] = base + int64(j)
					}
				}
				pr.mu.Unlock()
			}
		}()
	}
	return pr, &wg
}

func (pr *producer) count() int {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	return len(pr.acked)
}

// TestNoAckedWriteLostOnLeaderKill kills the partition leader twice while
// producers write with acks=all, then checks that every acknowledged record is
// in the final log at the offset that was acknowledged, and that all replicas
// end up with identical logs.
func TestNoAckedWriteLostOnLeaderKill(t *testing.T) {
	c := startCluster(t, Options{})
	cl := c.Client()
	defer cl.Close()
	createTopic(t, cl, "events", 1, 3)
	ctx := ctxT(t, 60*time.Second)
	stop := make(chan struct{})
	pr, wg := runProducers(ctx, cl, "events", 0, client.AcksAll, 4, stop)

	for round := 0; round < 2; round++ {
		before := pr.count()
		waitFor(t, 10*time.Second, "writes before kill", func() bool { return pr.count() > before+200 })
		old := leaderOf(t, c, "events", 0)
		c.Kill(old)
		t.Logf("round %d: killed leader %d after %d acked records", round, old, pr.count())
		waitFor(t, 10*time.Second, "new leader", func() bool {
			l := leaderOf(t, c, "events", 0)
			return l != old && l > 0
		})
		after := pr.count()
		waitFor(t, 10*time.Second, "writes after failover", func() bool { return pr.count() > after+200 })
		if err := c.Restart(old); err != nil {
			t.Fatal(err)
		}
		// Wait for the restarted broker to rejoin the ISR before the next round.
		waitFor(t, 15*time.Second, "restarted broker back in ISR", func() bool {
			cl2 := client.New(c.ControllerAddr())
			defer cl2.Close()
			cl2.RefreshMetadata()
			ps, err := cl2.PartitionState("events", 0)
			return err == nil && len(ps.ISR) == 3
		})
	}
	close(stop)
	wg.Wait()

	cl.RefreshMetadata()
	got := readPartition(t, cl, "events", 0)
	byValue := map[string]int64{}
	for _, r := range got {
		byValue[string(r.Value)] = r.Offset
	}
	pr.mu.Lock()
	defer pr.mu.Unlock()
	lost := 0
	for v, off := range pr.acked {
		if o, ok := byValue[v]; !ok || o != off {
			lost++
			if lost < 5 {
				t.Errorf("acked record %q at offset %d missing or moved (found=%v at %d)", v, off, ok, o)
			}
		}
	}
	if lost > 0 {
		t.Fatalf("%d of %d acknowledged records lost", lost, len(pr.acked))
	}
	t.Logf("%d acknowledged records all present; log has %d records; %d produce errors", len(pr.acked), len(got), pr.errs)
	replicasConverge(t, c, "events", 0, []int32{1, 2, 3})
}

// TestConsumersOnlySeeCommittedRecords produces with acks=1 (so the leader can
// be ahead of its followers), consumes concurrently, kills the leader, and
// checks that everything a consumer saw is still in the log afterwards at the
// same offset: consumers never saw a record above the high watermark that was
// later truncated.
func TestConsumersOnlySeeCommittedRecords(t *testing.T) {
	c := startCluster(t, Options{})
	cl := c.Client()
	defer cl.Close()
	createTopic(t, cl, "clicks", 1, 3)
	ctx := ctxT(t, 60*time.Second)
	stop := make(chan struct{})
	pr, wg := runProducers(ctx, cl, "clicks", 0, client.AcksLeader, 4, stop)

	var seenMu sync.Mutex
	seen := map[int64]string{}
	var aboveHW atomic.Int64
	consumerDone := make(chan struct{})
	cons := c.Client()
	defer cons.Close()
	go func() {
		defer close(consumerDone)
		var off int64
		for {
			select {
			case <-stop:
				return
			default:
			}
			fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			res, err := cons.Fetch(fctx, "clicks", 0, off, 64<<10, 50*time.Millisecond)
			cancel()
			if err != nil {
				continue
			}
			seenMu.Lock()
			for _, r := range res.Records {
				if r.Offset != off {
					t.Errorf("consumer: offset %d, want %d", r.Offset, off)
				}
				if r.Offset >= res.HighWatermark {
					aboveHW.Add(1)
				}
				seen[r.Offset] = string(r.Value)
				off = r.Offset + 1
			}
			seenMu.Unlock()
		}
	}()

	waitFor(t, 10*time.Second, "writes", func() bool { return pr.count() > 500 })
	old := leaderOf(t, c, "clicks", 0)
	c.Kill(old)
	waitFor(t, 10*time.Second, "new leader", func() bool { l := leaderOf(t, c, "clicks", 0); return l != old && l > 0 })
	n := pr.count()
	waitFor(t, 10*time.Second, "writes after failover", func() bool { return pr.count() > n+500 })
	if err := c.Restart(old); err != nil {
		t.Fatal(err)
	}
	close(stop)
	wg.Wait()
	<-consumerDone

	if aboveHW.Load() > 0 {
		t.Fatalf("consumer saw %d records at or above the high watermark", aboveHW.Load())
	}
	cl.RefreshMetadata()
	final := readPartition(t, cl, "clicks", 0)
	seenMu.Lock()
	defer seenMu.Unlock()
	for off, v := range seen {
		if off >= int64(len(final)) || string(final[off].Value) != v {
			t.Fatalf("consumer saw %q at offset %d, but it is not in the final log", v, off)
		}
	}
	// acks=1 records can be lost in a failover; count them for the log (this
	// is expected and not an error).
	inFinal := map[string]bool{}
	for _, r := range final {
		inFinal[string(r.Value)] = true
	}
	lostAcks1 := 0
	pr.mu.Lock()
	for v := range pr.acked {
		if !inFinal[v] {
			lostAcks1++
		}
	}
	pr.mu.Unlock()
	t.Logf("consumer saw %d records; final log %d records; %d of %d acks=1 records lost in the failover (allowed)",
		len(seen), len(final), lostAcks1, pr.count())
	replicasConverge(t, c, "clicks", 0, []int32{1, 2, 3})
}

// TestAcksAllRejectedBelowMinISR checks that with two of three replicas down,
// acks=all writes are refused rather than acknowledged with one copy, while
// acks=1 writes still succeed.
func TestAcksAllRejectedBelowMinISR(t *testing.T) {
	c := startCluster(t, Options{})
	cl := c.Client()
	defer cl.Close()
	createTopic(t, cl, "t", 1, 3)
	leader := leaderOf(t, c, "t", 0)
	for id := int32(1); id <= 3; id++ {
		if id != leader {
			c.Kill(id)
		}
	}
	// Wait for the controller to shrink the ISR to the leader alone.
	waitFor(t, 10*time.Second, "ISR shrink", func() bool {
		cl2 := client.New(c.ControllerAddr())
		defer cl2.Close()
		cl2.RefreshMetadata()
		ps, _ := cl2.PartitionState("t", 0)
		return len(ps.ISR) == 1
	})
	time.Sleep(200 * time.Millisecond) // let the leader see the new ISR
	ctx := ctxT(t, 2*time.Second)
	_, err := cl.Produce(ctx, "t", 0, client.AcksAll, []record.Record{{Value: []byte("x")}})
	if err == nil {
		t.Fatal("acks=all write succeeded with ISR below min.insync.replicas")
	}
	if !errors.Is(err, protocol.NotEnoughReplicas) && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unexpected error %v", err)
	}
	if _, err := cl.Produce(ctxT(t, 5*time.Second), "t", 0, client.AcksLeader, []record.Record{{Value: []byte("y")}}); err != nil {
		t.Fatalf("acks=1 write failed: %v", err)
	}
}

// stableAssignment waits until all consumers report the same generation,
// newer than minGen, and returns that generation and their assignments.
func stableAssignment(t *testing.T, cs []*client.GroupConsumer, minGen int32) (int32, map[string][]protocol.TopicPartition) {
	t.Helper()
	var out map[string][]protocol.TopicPartition
	var gen int32
	waitFor(t, 15*time.Second, "consumers to agree on a new generation", func() bool {
		out = map[string][]protocol.TopicPartition{}
		gen = -1
		for _, c := range cs {
			g, a := c.Assignment()
			if g <= minGen || (gen >= 0 && g != gen) {
				return false
			}
			gen = g
			out[c.MemberID()] = a
		}
		return true
	})
	return gen, out
}

func checkExactlyOnce(t *testing.T, assign map[string][]protocol.TopicPartition, topic string, parts int) {
	t.Helper()
	owner := map[protocol.TopicPartition]string{}
	for m, tps := range assign {
		for _, tp := range tps {
			if o, dup := owner[tp]; dup {
				t.Fatalf("%v assigned to both %s and %s", tp, o, m)
			}
			owner[tp] = m
		}
	}
	for p := 0; p < parts; p++ {
		tp := protocol.TopicPartition{Topic: topic, Partition: int32(p)}
		if _, ok := owner[tp]; !ok {
			t.Fatalf("%v not assigned to anyone (%v)", tp, assign)
		}
	}
	if len(owner) != parts {
		t.Fatalf("assigned %d partitions, want %d", len(owner), parts)
	}
}

func TestGroupRebalance(t *testing.T) {
	for _, strategy := range []string{"range", "roundrobin"} {
		t.Run(strategy, func(t *testing.T) {
			c := startCluster(t, Options{})
			cl := c.Client()
			defer cl.Close()
			createTopic(t, cl, "jobs", 7, 2)
			ctx := ctxT(t, 30*time.Second)
			for p := int32(0); p < 7; p++ {
				if _, err := cl.Produce(ctx, "jobs", p, client.AcksAll, []record.Record{{Value: []byte("j")}}); err != nil {
					t.Fatal(err)
				}
			}
			opts := client.GroupOptions{Strategy: strategy, SessionTimeout: 600 * time.Millisecond}
			var cs []*client.GroupConsumer
			for i := 0; i < 3; i++ {
				g, err := cl.JoinGroup(ctx, "workers", []string{"jobs"}, opts)
				if err != nil {
					t.Fatal(err)
				}
				cs = append(cs, g)
			}
			gen, a := stableAssignment(t, cs, 0)
			checkExactlyOnce(t, a, "jobs", 7)
			for _, tps := range a {
				if len(tps) < 2 || len(tps) > 3 {
					t.Fatalf("unbalanced assignment %v", a)
				}
			}
			// A member leaves cleanly.
			cs[0].Close()
			cs = cs[1:]
			gen, a = stableAssignment(t, cs, gen)
			checkExactlyOnce(t, a, "jobs", 7)
			// A member crashes: it is removed after its session timeout. Make
			// sure it holds positions first, so that its later commit attempt
			// has something to commit.
			if msgs, err := cs[0].Poll(ctx, 2*time.Second); err != nil || len(msgs) == 0 {
				t.Fatalf("poll before crash: %d msgs, %v", len(msgs), err)
			}
			cs[0].Abandon()
			crashed := cs[0]
			cs = cs[1:]
			gen, a = stableAssignment(t, cs, gen)
			checkExactlyOnce(t, a, "jobs", 7)
			// The crashed member's commit (old generation) is rejected.
			if err := crashed.Commit(ctx); !errors.Is(err, client.ErrRebalanced) {
				t.Fatalf("commit from a fenced member: got %v, want ErrRebalanced", err)
			}
			// A new member joins.
			g, err := cl.JoinGroup(ctx, "workers", []string{"jobs"}, opts)
			if err != nil {
				t.Fatal(err)
			}
			cs = append(cs, g)
			_, a = stableAssignment(t, cs, gen)
			checkExactlyOnce(t, a, "jobs", 7)
			for _, g := range cs {
				g.Close()
			}
		})
	}
}

// TestGroupConsumesEverything runs two group members that commit as they go;
// one leaves halfway. Together they must see every produced record
// (at-least-once), each partition's records in offset order.
func TestGroupConsumesEverything(t *testing.T) {
	c := startCluster(t, Options{})
	cl := c.Client()
	defer cl.Close()
	createTopic(t, cl, "work", 4, 2)
	ctx := ctxT(t, 40*time.Second)
	const total = 400
	for i := 0; i < total; i++ {
		if _, err := cl.Produce(ctx, "work", int32(i%4), client.AcksAll,
			[]record.Record{{Value: []byte(fmt.Sprint(i))}}); err != nil {
			t.Fatal(err)
		}
	}
	opts := client.GroupOptions{SessionTimeout: time.Second}
	var mu sync.Mutex
	seen := map[string]bool{}
	consume := func(g *client.GroupConsumer, until func() bool) {
		last := map[protocol.TopicPartition]int64{}
		for !until() {
			msgs, err := g.Poll(ctx, 100*time.Millisecond)
			if err != nil {
				t.Errorf("poll: %v", err)
				return
			}
			mu.Lock()
			for _, m := range msgs {
				tp := protocol.TopicPartition{Topic: m.Topic, Partition: m.Partition}
				// Within one member, a partition never skips forward. (It may
				// go back after a rebalance: redelivery from the last commit.
				// In this test members only gain partitions, so no other member
				// can have consumed in between.)
				if prev, ok := last[tp]; ok && m.Offset > prev+1 {
					t.Errorf("%v: skipped from offset %d to %d", tp, prev, m.Offset)
				}
				last[tp] = m.Offset
				seen[string(m.Value)] = true
			}
			mu.Unlock()
			if err := g.Commit(ctx); err != nil && !errors.Is(err, client.ErrRebalanced) {
				t.Errorf("commit: %v", err)
				return
			}
		}
	}
	g1, err := cl.JoinGroup(ctx, "g", []string{"work"}, opts)
	if err != nil {
		t.Fatal(err)
	}
	g2, err := cl.JoinGroup(ctx, "g", []string{"work"}, opts)
	if err != nil {
		t.Fatal(err)
	}
	count := func() int { mu.Lock(); defer mu.Unlock(); return len(seen) }
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); consume(g1, func() bool { return count() >= total/3 }); g1.Close() }()
	go func() { defer wg.Done(); consume(g2, func() bool { return count() >= total || ctx.Err() != nil }) }()
	wg.Wait()
	g2.Close()
	if count() != total {
		t.Fatalf("group saw %d distinct records, want %d", count(), total)
	}
}

// TestCommittedOffsetsSurviveControllerRestart commits offsets, restarts the
// controller (which stores them) and checks they are still there and that a
// new member resumes from them.
func TestCommittedOffsetsSurviveControllerRestart(t *testing.T) {
	c := startCluster(t, Options{})
	cl := c.Client()
	defer cl.Close()
	createTopic(t, cl, "logs", 2, 3)
	ctx := ctxT(t, 30*time.Second)
	for i := 0; i < 20; i++ {
		cl.Produce(ctx, "logs", int32(i%2), client.AcksAll, []record.Record{{Value: []byte(fmt.Sprint(i))}})
	}
	g, err := cl.JoinGroup(ctx, "readers", []string{"logs"}, client.GroupOptions{})
	if err != nil {
		t.Fatal(err)
	}
	got := 0
	for got < 12 {
		msgs, err := g.Poll(ctx, 200*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		got += len(msgs)
	}
	if err := g.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	tps := []protocol.TopicPartition{{Topic: "logs", Partition: 0}, {Topic: "logs", Partition: 1}}
	before, err := cl.FetchCommitted(ctx, "readers", tps)
	if err != nil {
		t.Fatal(err)
	}
	g.Abandon()

	c.KillController()
	if err := c.RestartController(); err != nil {
		t.Fatal(err)
	}
	after, err := cl.FetchCommitted(ctx, "readers", tps)
	if err != nil {
		t.Fatal(err)
	}
	for _, tp := range tps {
		if before[tp] != after[tp] || after[tp] <= 0 {
			t.Fatalf("%v: committed %d before restart, %d after", tp, before[tp], after[tp])
		}
	}
	// A new member starts exactly at the committed offsets.
	g2, err := cl.JoinGroup(ctx, "readers", []string{"logs"}, client.GroupOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer g2.Close()
	rest := 0
	first := map[int32]int64{}
	for rest < 20-int(after[tps[0]]+after[tps[1]]) {
		msgs, err := g2.Poll(ctx, 200*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range msgs {
			if _, ok := first[m.Partition]; !ok {
				first[m.Partition] = m.Offset
			}
		}
		rest += len(msgs)
	}
	for p, off := range first {
		if off != after[protocol.TopicPartition{Topic: "logs", Partition: p}] {
			t.Fatalf("partition %d resumed at %d, committed %d", p, off, after[protocol.TopicPartition{Topic: "logs", Partition: p}])
		}
	}
	// The cluster still works after the controller restart: brokers re-register
	// and a leader failover can happen.
	leader := leaderOf(t, c, "logs", 0)
	c.Kill(leader)
	if _, err := cl.Produce(ctxT(t, 15*time.Second), "logs", 0, client.AcksAll, []record.Record{{Value: []byte("after")}}); err != nil {
		t.Fatalf("produce after controller restart and leader kill: %v", err)
	}
}

func TestBrokerRestartKeepsData(t *testing.T) {
	c := startCluster(t, Options{})
	cl := c.Client()
	defer cl.Close()
	createTopic(t, cl, "keep", 1, 3)
	ctx := ctxT(t, 30*time.Second)
	for i := 0; i < 50; i++ {
		if _, err := cl.Produce(ctx, "keep", 0, client.AcksAll, []record.Record{{Value: []byte(fmt.Sprint(i))}}); err != nil {
			t.Fatal(err)
		}
	}
	// Restart every broker, one at a time.
	ids := []int32{1, 2, 3}
	for _, id := range ids {
		c.Kill(id)
		if err := c.Restart(id); err != nil {
			t.Fatal(err)
		}
		waitFor(t, 15*time.Second, "full ISR", func() bool {
			cl2 := client.New(c.ControllerAddr())
			defer cl2.Close()
			cl2.RefreshMetadata()
			ps, err := cl2.PartitionState("keep", 0)
			return err == nil && len(ps.ISR) == 3 && ps.Leader > 0
		})
	}
	// A restarted leader's high watermark starts low and catches up once the
	// followers fetch from it (it is not checkpointed), so wait for it.
	cl.RefreshMetadata()
	waitFor(t, 10*time.Second, "high watermark", func() bool {
		_, hw, err := cl.ListOffsets(ctx, "keep", 0)
		return err == nil && hw == 50
	})
	got := readPartition(t, cl, "keep", 0)
	if len(got) != 50 {
		t.Fatalf("after restarts read %d records, want 50", len(got))
	}
	vals := make([]string, len(got))
	for i, r := range got {
		vals[i] = string(r.Value)
	}
	if !sort.SliceIsSorted(got, func(i, j int) bool { return got[i].Offset < got[j].Offset }) {
		t.Fatal("records out of order")
	}
	replicasConverge(t, c, "keep", 0, ids)
}
