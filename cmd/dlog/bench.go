package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MouryaReddy5/distributed-log/client"
	"github.com/MouryaReddy5/distributed-log/record"
)

// The bench command starts a real cluster: one controller and three broker
// processes (this same binary, as child processes) on 127.0.0.1, then drives
// it from this process. Brokers are killed with SIGKILL for the failover test.

type procCluster struct {
	bin        string
	dir        string
	fsync      string
	session    time.Duration
	ctrlAddr   string
	ctrl       *proc
	brokerAddr map[int32]string
	brokers    map[int32]*proc
}

// proc is a child process; done is closed once it has exited and been reaped.
type proc struct {
	cmd  *exec.Cmd
	done chan struct{}
}

// kill sends SIGKILL and waits until the process is gone.
func (p *proc) kill() {
	p.cmd.Process.Kill()
	<-p.done
}

func freePort() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer ln.Close()
	return ln.Addr().String(), nil
}

func startProcCluster(dir, fsync string, session time.Duration, n int) (*procCluster, error) {
	bin, err := os.Executable()
	if err != nil {
		return nil, err
	}
	pc := &procCluster{bin: bin, dir: dir, fsync: fsync, session: session,
		brokerAddr: map[int32]string{}, brokers: map[int32]*proc{}}
	if pc.ctrlAddr, err = freePort(); err != nil {
		return nil, err
	}
	pc.ctrl, err = pc.spawn("controller.log", "controller", "-addr", pc.ctrlAddr,
		"-data", filepath.Join(dir, "controller"), "-session-timeout", session.String())
	if err != nil {
		return nil, err
	}
	for id := int32(1); id <= int32(n); id++ {
		if pc.brokerAddr[id], err = freePort(); err != nil {
			pc.stop()
			return nil, err
		}
		if err := pc.startBroker(id); err != nil {
			pc.stop()
			return nil, err
		}
	}
	cl := client.New(pc.ctrlAddr)
	defer cl.Close()
	deadline := time.Now().Add(15 * time.Second)
	for {
		md, err := cl.RefreshMetadata()
		if err == nil && len(md.Brokers) == n {
			return pc, nil
		}
		if time.Now().After(deadline) {
			pc.stop()
			return nil, fmt.Errorf("cluster did not come up (see logs in %s)", dir)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (pc *procCluster) spawn(logName string, args ...string) (*proc, error) {
	f, err := os.OpenFile(filepath.Join(pc.dir, logName), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(pc.bin, args...)
	cmd.Stdout, cmd.Stderr = f, f
	if err := cmd.Start(); err != nil {
		f.Close()
		return nil, err
	}
	p := &proc{cmd: cmd, done: make(chan struct{})}
	go func() { cmd.Wait(); f.Close(); close(p.done) }()
	return p, nil
}

func (pc *procCluster) startBroker(id int32) error {
	p, err := pc.spawn(fmt.Sprintf("broker-%d.log", id), "broker",
		"-id", fmt.Sprint(id), "-addr", pc.brokerAddr[id],
		"-data", filepath.Join(pc.dir, fmt.Sprintf("broker-%d", id)),
		"-controller", pc.ctrlAddr, "-min-isr", "2", "-fsync", pc.fsync,
		"-heartbeat", "100ms", "-replica-lag-max", "2s")
	if err != nil {
		return err
	}
	pc.brokers[id] = p
	return nil
}

// kill SIGKILLs a broker and waits until the process is gone.
func (pc *procCluster) kill(id int32) {
	if p := pc.brokers[id]; p != nil {
		p.kill()
		delete(pc.brokers, id)
	}
}

func (pc *procCluster) bootstrap() []string {
	out := []string{pc.ctrlAddr}
	for _, a := range pc.brokerAddr {
		out = append(out, a)
	}
	return out
}

func (pc *procCluster) stop() {
	for id := range pc.brokers {
		pc.kill(id)
	}
	if pc.ctrl != nil {
		pc.ctrl.kill()
	}
}

// ---- statistics ----

type latencyStats struct {
	Samples int     `json:"samples"`
	P50Ms   float64 `json:"p50_ms"`
	P95Ms   float64 `json:"p95_ms"`
	P99Ms   float64 `json:"p99_ms"`
	MaxMs   float64 `json:"max_ms"`
}

func summarize(ds []time.Duration) latencyStats {
	if len(ds) == 0 {
		return latencyStats{}
	}
	sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
	q := func(p float64) float64 {
		i := int(p * float64(len(ds)-1))
		return float64(ds[i].Microseconds()) / 1000
	}
	return latencyStats{Samples: len(ds), P50Ms: q(0.50), P95Ms: q(0.95), P99Ms: q(0.99),
		MaxMs: float64(ds[len(ds)-1].Microseconds()) / 1000}
}

// ---- scenarios ----

type throughputResult struct {
	MessageBytes    int          `json:"message_bytes"`
	Acks            string       `json:"acks"`
	Fsync           string       `json:"fsync"`
	Partitions      int          `json:"partitions"`
	Replication     int          `json:"replication"`
	Producers       int          `json:"concurrent_producers"`
	RecordsPerBatch int          `json:"records_per_batch"`
	DurationSec     float64      `json:"duration_sec"`
	Records         int64        `json:"records_acked"`
	MsgsPerSec      float64      `json:"messages_per_sec"`
	MBPerSec        float64      `json:"payload_mb_per_sec"`
	RequestLatency  latencyStats `json:"produce_request_latency"`
}

func benchThroughput(pc *procCluster, size int, acks string, dur time.Duration, producers, partitions int) (throughputResult, error) {
	acksV, _ := parseAcks(acks)
	topic := fmt.Sprintf("tput-%d-%s-%s", size, acks, pc.fsync)
	cl := client.New(pc.bootstrap()...)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := cl.CreateTopic(ctx, topic, partitions, 3); err != nil {
		return throughputResult{}, err
	}
	if err := cl.WaitForLeaders(ctx, topic); err != nil {
		return throughputResult{}, err
	}
	perBatch := max(1, (64<<10)/size) // ~64 KiB of payload per request
	recs := make([]record.Record, perBatch)
	val := make([]byte, size)
	for i := range val {
		val[i] = byte('a' + i%26)
	}
	for i := range recs {
		recs[i] = record.Record{Value: val}
	}
	batch := record.Build(time.Now().UnixMilli(), recs)

	var total atomic.Int64
	var mu sync.Mutex
	var lats []time.Duration
	var firstErr error
	start := time.Now()
	end := start.Add(dur)
	var wg sync.WaitGroup
	for w := 0; w < producers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			var local []time.Duration
			for i := w; time.Now().Before(end); i++ {
				t0 := time.Now()
				rctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				_, err := cl.ProduceBatch(rctx, topic, int32(i%partitions), acksV, batch)
				cancel()
				if err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					return
				}
				local = append(local, time.Since(t0))
				total.Add(int64(perBatch))
			}
			mu.Lock()
			lats = append(lats, local...)
			mu.Unlock()
		}(w)
	}
	wg.Wait()
	el := time.Since(start).Seconds()
	if firstErr != nil {
		return throughputResult{}, firstErr
	}
	n := total.Load()
	return throughputResult{
		MessageBytes: size, Acks: acks, Fsync: pc.fsync, Partitions: partitions, Replication: 3,
		Producers: producers, RecordsPerBatch: perBatch, DurationSec: el, Records: n,
		MsgsPerSec: float64(n) / el, MBPerSec: float64(n) * float64(size) / el / 1e6,
		RequestLatency: summarize(lats),
	}, nil
}

type e2eResult struct {
	MessageBytes int          `json:"message_bytes"`
	Acks         string       `json:"acks"`
	RatePerSec   int          `json:"target_rate_per_sec"`
	DurationSec  float64      `json:"duration_sec"`
	EndToEnd     latencyStats `json:"end_to_end_latency"`
	Produce      latencyStats `json:"produce_request_latency"`
}

// benchE2E sends one 100-byte record per request at a fixed rate and measures
// the time from just before the produce call to the moment a long-polling
// consumer receives the record. Both sides run in this process, so they share
// a clock.
func benchE2E(pc *procCluster, acks string, rate int, dur time.Duration) (e2eResult, error) {
	acksV, _ := parseAcks(acks)
	topic := "e2e-" + acks
	cl := client.New(pc.bootstrap()...)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), dur+30*time.Second)
	defer cancel()
	if err := cl.CreateTopic(ctx, topic, 1, 3); err != nil {
		return e2eResult{}, err
	}
	if err := cl.WaitForLeaders(ctx, topic); err != nil {
		return e2eResult{}, err
	}
	const size = 100
	warmEnd := time.Now().Add(time.Second) // samples before this are discarded
	var mu sync.Mutex
	var e2e, prod []time.Duration
	stop := make(chan struct{})
	done := make(chan error, 1)
	cons := client.New(pc.bootstrap()...)
	defer cons.Close()
	go func() {
		var off int64
		for {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			res, err := cons.Fetch(ctx, topic, 0, off, 1<<20, 200*time.Millisecond)
			if err != nil {
				done <- err
				return
			}
			now := time.Now()
			for _, r := range res.Records {
				sent := time.Unix(0, int64(binary.BigEndian.Uint64(r.Value)))
				if sent.After(warmEnd) {
					mu.Lock()
					e2e = append(e2e, now.Sub(sent))
					mu.Unlock()
				}
				off = r.Offset + 1
			}
		}
	}()
	t := time.NewTicker(time.Second / time.Duration(rate))
	defer t.Stop()
	end := warmEnd.Add(dur)
	val := make([]byte, size)
	for time.Now().Before(end) {
		<-t.C
		t0 := time.Now()
		binary.BigEndian.PutUint64(val, uint64(t0.UnixNano()))
		if _, err := cl.Produce(ctx, topic, 0, acksV, []record.Record{{Value: append([]byte(nil), val...)}}); err != nil {
			close(stop)
			return e2eResult{}, err
		}
		if t0.After(warmEnd) {
			prod = append(prod, time.Since(t0))
		}
	}
	time.Sleep(500 * time.Millisecond) // let the consumer drain
	close(stop)
	if err := <-done; err != nil {
		return e2eResult{}, err
	}
	mu.Lock()
	defer mu.Unlock()
	return e2eResult{MessageBytes: size, Acks: acks, RatePerSec: rate, DurationSec: dur.Seconds(),
		EndToEnd: summarize(e2e), Produce: summarize(prod)}, nil
}

type failoverTrial struct {
	KilledBroker int32   `json:"killed_broker"`
	NewLeader    int32   `json:"new_leader"`
	FailoverMs   float64 `json:"ms_to_next_acks_all_write"`
}

type failoverResult struct {
	SessionTimeoutMs int64           `json:"controller_session_timeout_ms"`
	HeartbeatMs      int64           `json:"broker_heartbeat_ms"`
	Trials           []failoverTrial `json:"trials"`
	MedianMs         float64         `json:"median_ms"`
	MinMs            float64         `json:"min_ms"`
	MaxMs            float64         `json:"max_ms"`
	AckedRecords     int             `json:"acked_records"`
	LostAckedRecords int             `json:"lost_acked_records"`
}

// benchFailover repeatedly SIGKILLs the leader of a single-partition topic and
// measures the time from the kill to the next acks=all write that succeeds.
// The killed broker is restarted and allowed to rejoin the ISR before the next
// trial. At the end every acknowledged record is checked to be in the log.
func benchFailover(pc *procCluster, trials int) (failoverResult, error) {
	const topic = "failover"
	res := failoverResult{SessionTimeoutMs: pc.session.Milliseconds(), HeartbeatMs: 100}
	cl := client.New(pc.bootstrap()...)
	defer cl.Close()
	cl.RetryBackoff = 10 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if err := cl.CreateTopic(ctx, topic, 1, 3); err != nil {
		return res, err
	}
	if err := cl.WaitForLeaders(ctx, topic); err != nil {
		return res, err
	}
	ctrl := client.New(pc.ctrlAddr)
	defer ctrl.Close()
	state := func() (int32, int) {
		ctrl.RefreshMetadata()
		ps, err := ctrl.PartitionState(topic, 0)
		if err != nil {
			return -1, 0
		}
		return ps.Leader, len(ps.ISR)
	}
	acked := map[string]int64{}
	seq := 0
	write := func(c context.Context) error {
		v := fmt.Sprintf("v%d", seq)
		seq++
		off, err := cl.Produce(c, topic, 0, client.AcksAll, []record.Record{{Value: []byte(v)}})
		if err == nil {
			acked[v] = off
		}
		return err
	}
	for trial := 0; trial < trials; trial++ {
		// Steady state: full ISR and a few successful writes.
		deadline := time.Now().Add(30 * time.Second)
		for {
			if _, isr := state(); isr == 3 {
				break
			}
			if time.Now().After(deadline) {
				return res, errors.New("ISR did not recover to 3 replicas")
			}
			time.Sleep(50 * time.Millisecond)
		}
		for i := 0; i < 50; i++ {
			if err := write(ctx); err != nil {
				return res, err
			}
		}
		leader, _ := state()
		t0 := time.Now()
		pc.kill(leader)
		wctx, wcancel := context.WithTimeout(ctx, 30*time.Second)
		err := write(wctx)
		wcancel()
		if err != nil {
			return res, fmt.Errorf("no successful write after killing leader: %w", err)
		}
		ms := float64(time.Since(t0).Microseconds()) / 1000
		newLeader, _ := state()
		res.Trials = append(res.Trials, failoverTrial{KilledBroker: leader, NewLeader: newLeader, FailoverMs: ms})
		fmt.Printf("  failover trial %d: killed broker %d, next acks=all write after %.0f ms (new leader %d)\n", trial+1, leader, ms, newLeader)
		for i := 0; i < 50; i++ {
			if err := write(ctx); err != nil {
				return res, err
			}
		}
		if err := pc.startBroker(leader); err != nil {
			return res, err
		}
	}
	var ms []float64
	for _, t := range res.Trials {
		ms = append(ms, t.FailoverMs)
	}
	sort.Float64s(ms)
	res.MedianMs, res.MinMs, res.MaxMs = ms[len(ms)/2], ms[0], ms[len(ms)-1]

	// Verify that no acknowledged record was lost across all the kills.
	_, hw, err := cl.ListOffsets(ctx, topic, 0)
	if err != nil {
		return res, err
	}
	found := map[string]int64{}
	for off := int64(0); off < hw; {
		fr, err := cl.Fetch(ctx, topic, 0, off, 1<<20, 0)
		if err != nil {
			return res, err
		}
		for _, r := range fr.Records {
			found[string(r.Value)] = r.Offset
			off = r.Offset + 1
		}
	}
	res.AckedRecords = len(acked)
	for v, off := range acked {
		if o, ok := found[v]; !ok || o != off {
			res.LostAckedRecords++
		}
	}
	return res, nil
}

type benchReport struct {
	Note        string             `json:"note"`
	Command     string             `json:"command"`
	Date        string             `json:"date"`
	GoVersion   string             `json:"go_version"`
	GOOS        string             `json:"goos"`
	GOARCH      string             `json:"goarch"`
	NumCPU      int                `json:"num_cpu"`
	Throughput  []throughputResult `json:"throughput,omitempty"`
	EndToEnd    []e2eResult        `json:"end_to_end,omitempty"`
	Failover    *failoverResult    `json:"failover,omitempty"`
	Chaos       *chaosResult       `json:"chaos,omitempty"`
	FsyncPolicy string             `json:"fsync_policy"`
}

func runBench(args []string) error {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	out := fs.String("out", "results", "directory for JSON results")
	scen := fs.String("scenarios", "throughput,latency,failover", "comma-separated: throughput, latency, failover, chaos")
	dur := fs.Duration("duration", 8*time.Second, "duration of each throughput run")
	producers := fs.Int("producers", 8, "concurrent producer goroutines (one request in flight each)")
	partitions := fs.Int("partitions", 3, "partitions for the throughput topics")
	fsync := fs.String("fsync", "interval", "broker fsync policy: batch, interval (100ms) or never")
	latDur := fs.Duration("latency-duration", 10*time.Second, "duration of the end-to-end latency run")
	rate := fs.Int("rate", 1000, "messages per second for the latency run")
	trials := fs.Int("trials", 5, "failover and chaos trials")
	chaosProducers := fs.Int("chaos-producers", 4, "concurrent acks=all producers during the chaos scenario")
	session := fs.Duration("session-timeout", time.Second, "controller broker-session timeout")
	fs.Parse(args)
	if err := os.MkdirAll(*out, 0o755); err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "dlog-bench-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	pc, err := startProcCluster(dir, *fsync, *session, 3)
	if err != nil {
		return err
	}
	defer pc.stop()
	rep := benchReport{
		Note:    "All processes on one machine over 127.0.0.1; this is not a real network.",
		Command: "dlog bench " + strings.Join(args, " "),
		Date:    time.Now().UTC().Format(time.RFC3339), GoVersion: runtime.Version(),
		GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, NumCPU: runtime.NumCPU(), FsyncPolicy: *fsync,
	}
	want := map[string]bool{}
	for _, s := range strings.Split(*scen, ",") {
		want[strings.TrimSpace(s)] = true
	}
	if want["throughput"] {
		for _, size := range []int{100, 1024} {
			for _, acks := range []string{"1", "all"} {
				r, err := benchThroughput(pc, size, acks, *dur, *producers, *partitions)
				if err != nil {
					return fmt.Errorf("throughput %dB acks=%s: %w", size, acks, err)
				}
				fmt.Printf("throughput %5d B acks=%-3s fsync=%s: %9.0f msg/s %7.1f MB/s  request p50 %.2f ms p99 %.2f ms\n",
					size, acks, *fsync, r.MsgsPerSec, r.MBPerSec, r.RequestLatency.P50Ms, r.RequestLatency.P99Ms)
				rep.Throughput = append(rep.Throughput, r)
			}
		}
	}
	if want["latency"] {
		for _, acks := range []string{"1", "all"} {
			r, err := benchE2E(pc, acks, *rate, *latDur)
			if err != nil {
				return fmt.Errorf("latency: %w", err)
			}
			fmt.Printf("end-to-end acks=%-3s %d msg/s: p50 %.2f ms p99 %.2f ms max %.2f ms (%d samples); produce p50 %.2f ms p99 %.2f ms\n",
				acks, *rate, r.EndToEnd.P50Ms, r.EndToEnd.P99Ms, r.EndToEnd.MaxMs, r.EndToEnd.Samples, r.Produce.P50Ms, r.Produce.P99Ms)
			rep.EndToEnd = append(rep.EndToEnd, r)
		}
	}
	if want["failover"] {
		r, err := benchFailover(pc, *trials)
		if err != nil {
			return fmt.Errorf("failover: %w", err)
		}
		fmt.Printf("failover: median %.0f ms, min %.0f ms, max %.0f ms over %d trials; %d acked records, %d lost\n",
			r.MedianMs, r.MinMs, r.MaxMs, len(r.Trials), r.AckedRecords, r.LostAckedRecords)
		rep.Failover = &r
	}
	if want["chaos"] {
		r, err := benchChaos(pc, *trials, *chaosProducers)
		if err != nil {
			return fmt.Errorf("chaos: %w", err)
		}
		fmt.Printf("chaos: %d kills (%d leader, %d follower) in %.0f s; %d acknowledged writes, %d lost, %d duplicates; %d truncations (%d records); replicas identical: %v\n",
			len(r.Trials), r.LeaderKills, r.FollowerKills, r.DurationSec, r.AckedWrites, r.LostAckedWrites, r.DuplicateRecords,
			r.TruncationsSeen, r.TruncatedRecords, r.ReplicasIdentical)
		rep.Chaos = &r
	}
	name := "bench-" + strings.ReplaceAll(*scen, ",", "-") + "-fsync-" + *fsync + ".json"
	b, _ := json.MarshalIndent(rep, "", "  ")
	path := filepath.Join(*out, name)
	if err := os.WriteFile(path, append(b, '\n'), 0o644); err != nil {
		return err
	}
	fmt.Println("wrote", path)
	return nil
}
