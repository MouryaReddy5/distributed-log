package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/MouryaReddy5/distributed-log/client"
	"github.com/MouryaReddy5/distributed-log/record"
)

// The chaos scenario keeps several producers writing with acks=all while it
// SIGKILLs brokers over and over: usually the leader, every third trial a
// follower. Each killed broker is restarted and must rejoin the ISR before
// the next trial. Every trial is recorded as a timeline (leader, epoch and
// ISR as the controller reports them, acknowledged writes per 50 ms, and the
// restarted broker's truncation), and at the end every acknowledged write is
// checked to be in the log at the offset it was acknowledged at.

type chaosState struct {
	Ms     float64 `json:"ms"` // since the kill
	Leader int32   `json:"leader"`
	Epoch  int32   `json:"epoch"`
	ISR    []int32 `json:"isr"`
}

type chaosTrial struct {
	Kind           string       `json:"kind"` // "leader" or "follower"
	Killed         int32        `json:"killed"`
	NewLeader      int32        `json:"new_leader"`
	FirstAckMs     float64      `json:"first_ack_after_kill_ms"` // first acks=all write acknowledged after the kill
	LeaderChangeMs float64      `json:"leader_change_ms,omitempty"`
	RestartMs      float64      `json:"restart_ms"`
	TruncateMs     float64      `json:"truncate_ms,omitempty"` // when the restarted broker logged a truncation
	Truncated      int64        `json:"truncated_records"`     // records dropped from its divergent tail
	RejoinMs       float64      `json:"rejoin_isr_ms"`         // when the ISR had all three replicas again
	FailedWrites   int          `json:"unacknowledged_writes"` // writes that returned an error (the producer gives up after 30 s)
	States         []chaosState `json:"states"`                // controller state, recorded on change
	BucketMs       int          `json:"bucket_ms"`
	BucketStartMs  float64      `json:"bucket_start_ms"`
	AcksPerBucket  []int        `json:"acks_per_bucket"`
}

type chaosResult struct {
	SessionTimeoutMs   int64        `json:"controller_session_timeout_ms"`
	Producers          int          `json:"concurrent_producers"`
	Trials             []chaosTrial `json:"trials"`
	LeaderKills        int          `json:"leader_kills"`
	FollowerKills      int          `json:"follower_kills"`
	AckedWrites        int          `json:"acked_writes"`
	LostAckedWrites    int          `json:"lost_acked_writes"`
	DuplicateRecords   int          `json:"duplicate_records"` // retries of writes whose first attempt did commit
	RecordsInLog       int          `json:"records_in_log"`
	TruncationsSeen    int          `json:"truncations"`
	TruncatedRecords   int64        `json:"truncated_records"`
	ReplicasIdentical  bool         `json:"replica_logs_byte_identical"`
	ReplicaLogSHA256   []string     `json:"replica_log_sha256"`
	MedianFirstAckMs   float64      `json:"median_first_ack_after_leader_kill_ms"`
	MaxFirstAckMs      float64      `json:"max_first_ack_after_leader_kill_ms"`
	MedianRejoinMs     float64      `json:"median_rejoin_after_restart_ms"`
	DurationSec        float64      `json:"duration_sec"`
}

var truncRe = regexp.MustCompile(`truncated divergent tail (\d+) -> (\d+)`)

func benchChaos(pc *procCluster, trials, producers int) (chaosResult, error) {
	const topic = "chaos"
	const bucket = 50 * time.Millisecond
	start := time.Now()
	res := chaosResult{SessionTimeoutMs: pc.session.Milliseconds(), Producers: producers}
	admin := client.New(pc.bootstrap()...)
	defer admin.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	setup, scancel := context.WithTimeout(ctx, time.Minute)
	defer scancel()
	if err := admin.CreateTopic(setup, topic, 1, 3); err != nil {
		return res, err
	}
	if err := admin.WaitForLeaders(setup, topic); err != nil {
		return res, err
	}
	ctrl := client.New(pc.ctrlAddr)
	defer ctrl.Close()
	state := func() chaosState {
		ctrl.RefreshMetadata()
		ps, err := ctrl.PartitionState(topic, 0)
		if err != nil {
			return chaosState{Leader: -1}
		}
		isr := append([]int32(nil), ps.ISR...)
		sort.Slice(isr, func(i, j int) bool { return isr[i] < isr[j] })
		return chaosState{Leader: ps.Leader, Epoch: ps.LeaderEpoch, ISR: isr}
	}

	// Producers: each writes one 100-byte record at a time with acks=all,
	// pausing 1 ms between writes.
	var mu sync.Mutex
	acked := map[string]int64{}
	var ackTimes []time.Time
	failed := 0
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			cl := client.New(pc.bootstrap()...)
			defer cl.Close()
			cl.RetryBackoff = 10 * time.Millisecond
			pad := bytes.Repeat([]byte{'x'}, 80)
			for seq := 0; ; seq++ {
				select {
				case <-stop:
					return
				default:
				}
				time.Sleep(time.Millisecond) // keeps the log (and disk use) to a few hundred MB over a long run
				v := fmt.Sprintf("p%d-%08d-", p, seq)
				wctx, wc := context.WithTimeout(ctx, 30*time.Second)
				off, err := cl.Produce(wctx, topic, 0, client.AcksAll, []record.Record{{Value: append([]byte(v), pad...)}})
				wc()
				mu.Lock()
				if err == nil {
					acked[v] = off
					ackTimes = append(ackTimes, time.Now())
				} else {
					failed++
				}
				mu.Unlock()
			}
		}(p)
	}
	stopProducers := func() { close(stop); wg.Wait() }

	waitFullISR := func(limit time.Duration) (time.Time, error) {
		deadline := time.Now().Add(limit)
		for {
			if s := state(); len(s.ISR) == 3 && s.Leader > 0 {
				return time.Now(), nil
			}
			if time.Now().After(deadline) {
				return time.Time{}, errors.New("ISR did not recover to 3 replicas")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	logPath := func(id int32) string { return filepath.Join(pc.dir, fmt.Sprintf("broker-%d.log", id)) }
	fileSize := func(p string) int64 {
		st, err := os.Stat(p)
		if err != nil {
			return 0
		}
		return st.Size()
	}
	// truncations returns the truncation lines logged after byte offset from.
	truncations := func(p string, from int64) (n int, recs int64) {
		f, err := os.Open(p)
		if err != nil {
			return 0, 0
		}
		defer f.Close()
		f.Seek(from, io.SeekStart)
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			if m := truncRe.FindStringSubmatch(sc.Text()); m != nil {
				a, _ := strconv.ParseInt(m[1], 10, 64)
				b, _ := strconv.ParseInt(m[2], 10, 64)
				n++
				recs += a - b
			}
		}
		return n, recs
	}
	ms := func(t, t0 time.Time) float64 { return float64(t.Sub(t0).Microseconds()) / 1000 }

	for trial := 0; trial < trials; trial++ {
		if _, err := waitFullISR(60 * time.Second); err != nil {
			stopProducers()
			return res, err
		}
		time.Sleep(400 * time.Millisecond)
		s0 := state()
		tr := chaosTrial{Kind: "leader", Killed: s0.Leader, BucketMs: int(bucket / time.Millisecond)}
		if trial%3 == 2 {
			tr.Kind = "follower"
			for _, id := range s0.ISR {
				if id != s0.Leader {
					tr.Killed = id
					break
				}
			}
		}
		logFrom := fileSize(logPath(tr.Killed))
		mu.Lock()
		failedBefore := failed
		mu.Unlock()
		t0 := time.Now()
		pc.kill(tr.Killed)
		last := s0
		last.Ms = -1
		tr.States = append(tr.States, last)
		record := func() chaosState {
			s := state()
			s.Ms = ms(time.Now(), t0)
			if s.Leader != last.Leader || s.Epoch != last.Epoch || fmt.Sprint(s.ISR) != fmt.Sprint(last.ISR) {
				tr.States = append(tr.States, s)
				last = s
				if s.Leader != s0.Leader && s.Leader > 0 && tr.LeaderChangeMs == 0 {
					tr.LeaderChangeMs = s.Ms
					tr.NewLeader = s.Leader
				}
			}
			return s
		}
		// Wait until the controller has reacted (a new leader, or the killed
		// follower out of the ISR), then for the first write acknowledged after
		// that. Acks that arrive between the kill and the reaction are
		// responses the dead broker had already sent.
		deadline := t0.Add(60 * time.Second)
		var reacted time.Time
		for tr.FirstAckMs == 0 {
			s := record()
			if reacted.IsZero() {
				gone := true
				for _, id := range s.ISR {
					gone = gone && id != tr.Killed
				}
				if gone && s.Leader > 0 && s.Leader != tr.Killed {
					reacted = time.Now()
				}
			}
			if !reacted.IsZero() {
				mu.Lock()
				for i := len(ackTimes) - 1; i >= 0 && ackTimes[i].After(reacted); i-- {
					tr.FirstAckMs = ms(ackTimes[i], t0)
				}
				mu.Unlock()
			}
			if time.Now().After(deadline) {
				stopProducers()
				return res, fmt.Errorf("trial %d: no write acknowledged within 60 s of the kill", trial+1)
			}
			time.Sleep(10 * time.Millisecond)
		}
		if tr.NewLeader == 0 {
			tr.NewLeader = last.Leader
		}
		for end := time.Now().Add(400 * time.Millisecond); time.Now().Before(end); {
			record()
			time.Sleep(10 * time.Millisecond)
		}
		if err := pc.startBroker(tr.Killed); err != nil {
			stopProducers()
			return res, err
		}
		tr.RestartMs = ms(time.Now(), t0)
		deadline = time.Now().Add(60 * time.Second)
		for {
			s := record()
			if tr.TruncateMs == 0 {
				if n, recs := truncations(logPath(tr.Killed), logFrom); n > 0 {
					tr.TruncateMs = ms(time.Now(), t0)
					tr.Truncated = recs
				}
			}
			if len(s.ISR) == 3 {
				tr.RejoinMs = s.Ms
				break
			}
			if time.Now().After(deadline) {
				stopProducers()
				return res, fmt.Errorf("trial %d: broker %d did not rejoin the ISR", trial+1, tr.Killed)
			}
			time.Sleep(10 * time.Millisecond)
		}
		for end := time.Now().Add(300 * time.Millisecond); time.Now().Before(end); {
			record()
			time.Sleep(10 * time.Millisecond)
		}
		// A truncation can be logged just after the rejoin is visible.
		if n, recs := truncations(logPath(tr.Killed), logFrom); n > 0 {
			if tr.TruncateMs == 0 {
				tr.TruncateMs = tr.RejoinMs
			}
			tr.Truncated = recs
			res.TruncationsSeen += n
			res.TruncatedRecords += recs
		}
		// Acknowledgements per 50 ms, from 600 ms before the kill to now.
		tEnd := time.Now()
		tr.BucketStartMs = -600
		nb := int((ms(tEnd, t0)+600)/float64(bucket/time.Millisecond)) + 1
		tr.AcksPerBucket = make([]int, nb)
		mu.Lock()
		for i := len(ackTimes) - 1; i >= 0; i-- {
			d := ms(ackTimes[i], t0) + 600
			if d < 0 {
				break
			}
			if b := int(d / float64(bucket/time.Millisecond)); b < nb {
				tr.AcksPerBucket[b]++
			}
		}
		tr.FailedWrites = failed - failedBefore
		mu.Unlock()
		if tr.Kind == "leader" {
			res.LeaderKills++
		} else {
			res.FollowerKills++
		}
		res.Trials = append(res.Trials, tr)
		fmt.Printf("  chaos %3d/%d: killed %s %d, first ack after %4.0f ms, new leader %d, restarted at %4.0f ms, truncated %d, back in ISR at %4.0f ms\n",
			trial+1, trials, tr.Kind, tr.Killed, tr.FirstAckMs, tr.NewLeader, tr.RestartMs, tr.Truncated, tr.RejoinMs)
	}
	stopProducers()

	// Every acknowledged write must be in the log at its acknowledged offset.
	vctx, vcancel := context.WithTimeout(ctx, 2*time.Minute)
	defer vcancel()
	_, hw, err := admin.ListOffsets(vctx, topic, 0)
	if err != nil {
		return res, err
	}
	found := map[string][]int64{}
	for off := int64(0); off < hw; {
		fr, err := admin.Fetch(vctx, topic, 0, off, 1<<20, 0)
		if err != nil {
			return res, err
		}
		for _, r := range fr.Records {
			v := string(r.Value)
			if k := strings.Index(v, "-x"); k >= 0 {
				v = v[:k+1] // strip the padding
			}
			found[v] = append(found[v], r.Offset)
			res.RecordsInLog++
			off = r.Offset + 1
		}
		if len(fr.Records) == 0 {
			break
		}
	}
	res.AckedWrites = len(acked)
	for v, off := range acked {
		ok := false
		for _, o := range found[v] {
			ok = ok || o == off
		}
		if !ok {
			res.LostAckedWrites++
		}
	}
	for _, offs := range found {
		if len(offs) > 1 {
			res.DuplicateRecords += len(offs) - 1
		}
	}

	// With writes stopped and the ISR full, the three replicas' segment files
	// should hold the same bytes.
	if _, err := waitFullISR(30 * time.Second); err == nil {
		time.Sleep(2 * time.Second)
		for id := int32(1); id <= 3; id++ {
			res.ReplicaLogSHA256 = append(res.ReplicaLogSHA256, hashLogs(filepath.Join(pc.dir, fmt.Sprintf("broker-%d", id), topic+"-0")))
		}
		res.ReplicasIdentical = res.ReplicaLogSHA256[0] != "" &&
			res.ReplicaLogSHA256[0] == res.ReplicaLogSHA256[1] && res.ReplicaLogSHA256[1] == res.ReplicaLogSHA256[2]
	}

	var first, rejoin []float64
	for _, t := range res.Trials {
		if t.Kind == "leader" {
			first = append(first, t.FirstAckMs)
		}
		rejoin = append(rejoin, t.RejoinMs-t.RestartMs)
	}
	sort.Float64s(first)
	sort.Float64s(rejoin)
	if len(first) > 0 {
		res.MedianFirstAckMs, res.MaxFirstAckMs = first[len(first)/2], first[len(first)-1]
	}
	if len(rejoin) > 0 {
		res.MedianRejoinMs = rejoin[len(rejoin)/2]
	}
	res.DurationSec = time.Since(start).Seconds()
	return res, nil
}

// hashLogs hashes the concatenated .log segment files of one partition
// directory, in name order.
func hashLogs(dir string) string {
	names, err := filepath.Glob(filepath.Join(dir, "*.log"))
	if err != nil || len(names) == 0 {
		return ""
	}
	sort.Strings(names)
	h := sha256.New()
	for _, n := range names {
		b, err := os.ReadFile(n)
		if err != nil {
			return ""
		}
		h.Write(b)
	}
	return hex.EncodeToString(h.Sum(nil))
}
