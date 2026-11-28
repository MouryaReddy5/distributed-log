// Command dlog runs controllers and brokers and provides client tools.
//
//	dlog controller    -addr 127.0.0.1:9000 -data data/controller
//	dlog broker        -id 1 -addr 127.0.0.1:9001 -data data/b1 -controller 127.0.0.1:9000
//	dlog create-topic  -bootstrap 127.0.0.1:9001 -topic t -partitions 3 -replication 3
//	dlog describe      -bootstrap 127.0.0.1:9001
//	dlog produce       -bootstrap 127.0.0.1:9001 -topic t -partition 0 -acks all < lines.txt
//	dlog consume       -bootstrap 127.0.0.1:9001 -topic t -group g
//	dlog bench         -out results
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/MouryaReddy5/distributed-log/client"
	"github.com/MouryaReddy5/distributed-log/internal/broker"
	"github.com/MouryaReddy5/distributed-log/internal/controller"
	"github.com/MouryaReddy5/distributed-log/internal/storage"
	"github.com/MouryaReddy5/distributed-log/record"
)

func usage() {
	fmt.Fprintln(os.Stderr, `usage: dlog <command> [flags]

commands:
  controller     run the cluster controller (metadata, elections, consumer groups)
  broker         run a broker
  create-topic   create a topic
  describe       print brokers, topics, leaders and ISRs
  produce        produce lines from stdin, one record per line
  consume        consume a partition, or a topic as part of a group
  bench          spawn a local 3-broker cluster and run benchmarks

run "dlog <command> -h" for flags`)
	os.Exit(2)
}

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "controller":
		err = runController(args)
	case "broker":
		err = runBroker(args)
	case "create-topic":
		err = runCreateTopic(args)
	case "describe":
		err = runDescribe(args)
	case "produce":
		err = runProduce(args)
	case "consume":
		err = runConsume(args)
	case "bench":
		err = runBench(args)
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "dlog:", err)
		os.Exit(1)
	}
}

func waitForSignal() {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
	<-ch
}

func runController(args []string) error {
	fs := flag.NewFlagSet("controller", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:9000", "listen address")
	data := fs.String("data", "data/controller", "data directory")
	session := fs.Duration("session-timeout", 2*time.Second, "broker session timeout")
	fs.Parse(args)
	c, err := controller.Start(controller.Config{Addr: *addr, DataDir: *data, SessionTimeout: *session})
	if err != nil {
		return err
	}
	log.Printf("controller listening on %s", c.Addr())
	waitForSignal()
	c.Close()
	return nil
}

func runBroker(args []string) error {
	fs := flag.NewFlagSet("broker", flag.ExitOnError)
	id := fs.Int("id", 1, "broker id (unique, > 0)")
	addr := fs.String("addr", "127.0.0.1:9001", "listen address")
	data := fs.String("data", "data/broker-1", "data directory")
	ctrl := fs.String("controller", "127.0.0.1:9000", "controller address")
	minISR := fs.Int("min-isr", 2, "min in-sync replicas for acks=all")
	fsync := fs.String("fsync", "interval", "fsync policy: batch, interval or never")
	fsyncEvery := fs.Duration("fsync-interval", 100*time.Millisecond, "fsync period for -fsync interval")
	segBytes := fs.Int64("segment-bytes", 64<<20, "segment size")
	retBytes := fs.Int64("retention-bytes", 0, "per-partition size limit (0 = unlimited)")
	retAge := fs.Duration("retention-age", 0, "delete segments older than this (0 = never)")
	hb := fs.Duration("heartbeat", 100*time.Millisecond, "controller heartbeat interval")
	lag := fs.Duration("replica-lag-max", 2*time.Second, "drop a follower from the ISR after this long behind")
	quiet := fs.Bool("quiet", false, "do not log")
	fs.Parse(args)
	pol, err := storage.ParseFsyncPolicy(*fsync)
	if err != nil {
		return err
	}
	logf := log.Printf
	if *quiet {
		logf = func(string, ...any) {}
	}
	b, err := broker.Start(broker.Config{
		ID: int32(*id), Addr: *addr, DataDir: *data, ControllerAddr: *ctrl,
		Log: storage.Config{SegmentBytes: *segBytes, RetentionBytes: *retBytes, RetentionAge: *retAge,
			Fsync: pol, FsyncInterval: *fsyncEvery},
		HeartbeatInterval: *hb, ReplicaLagMax: *lag, MinInsyncReplicas: *minISR,
		RetentionInterval: 30 * time.Second, Logf: logf,
	})
	if err != nil {
		return err
	}
	logf("broker %d listening on %s", *id, b.Addr())
	waitForSignal()
	b.Close()
	return nil
}

func bootstrapFlag(fs *flag.FlagSet) *string {
	return fs.String("bootstrap", "127.0.0.1:9001", "comma-separated broker or controller addresses")
}

func newClient(bootstrap string) *client.Client {
	return client.New(strings.Split(bootstrap, ",")...)
}

func runCreateTopic(args []string) error {
	fs := flag.NewFlagSet("create-topic", flag.ExitOnError)
	bs := bootstrapFlag(fs)
	topic := fs.String("topic", "", "topic name")
	parts := fs.Int("partitions", 3, "number of partitions")
	rf := fs.Int("replication", 3, "replication factor")
	fs.Parse(args)
	cl := newClient(*bs)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := cl.CreateTopic(ctx, *topic, *parts, *rf); err != nil {
		return err
	}
	if err := cl.WaitForLeaders(ctx, *topic); err != nil {
		return err
	}
	fmt.Printf("created %s with %d partitions, replication %d\n", *topic, *parts, *rf)
	return nil
}

func runDescribe(args []string) error {
	fs := flag.NewFlagSet("describe", flag.ExitOnError)
	bs := bootstrapFlag(fs)
	fs.Parse(args)
	cl := newClient(*bs)
	defer cl.Close()
	md, err := cl.RefreshMetadata()
	if err != nil {
		return err
	}
	fmt.Printf("controller %s, metadata version %d\n", md.ControllerAddr, md.Version)
	for _, b := range md.Brokers {
		fmt.Printf("broker %d at %s\n", b.ID, b.Addr)
	}
	for _, t := range md.Topics {
		for _, p := range t.Partitions {
			fmt.Printf("%s-%d leader=%d epoch=%d replicas=%v isr=%v\n", t.Name, p.Partition, p.Leader, p.LeaderEpoch, p.Replicas, p.ISR)
		}
	}
	return nil
}

func parseAcks(s string) (int8, error) {
	switch s {
	case "0":
		return client.AcksNone, nil
	case "1":
		return client.AcksLeader, nil
	case "all", "-1":
		return client.AcksAll, nil
	}
	return 0, fmt.Errorf("bad -acks %q (0, 1 or all)", s)
}

func runProduce(args []string) error {
	fs := flag.NewFlagSet("produce", flag.ExitOnError)
	bs := bootstrapFlag(fs)
	topic := fs.String("topic", "", "topic")
	part := fs.Int("partition", 0, "partition")
	acksS := fs.String("acks", "all", "0, 1 or all")
	batch := fs.Int("batch", 100, "records per batch")
	fs.Parse(args)
	acks, err := parseAcks(*acksS)
	if err != nil {
		return err
	}
	cl := newClient(*bs)
	defer cl.Close()
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	var recs []record.Record
	total := 0
	flush := func() error {
		if len(recs) == 0 {
			return nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		base, err := cl.Produce(ctx, *topic, int32(*part), acks, recs)
		if err != nil {
			return err
		}
		if acks != client.AcksNone {
			fmt.Fprintf(os.Stderr, "wrote %d records at offsets %d-%d\n", len(recs), base, base+int64(len(recs))-1)
		}
		total += len(recs)
		recs = recs[:0]
		return nil
	}
	for sc.Scan() {
		recs = append(recs, record.Record{Value: append([]byte(nil), sc.Bytes()...)})
		if len(recs) >= *batch {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := flush(); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "produced %d records\n", total)
	return sc.Err()
}

func runConsume(args []string) error {
	fs := flag.NewFlagSet("consume", flag.ExitOnError)
	bs := bootstrapFlag(fs)
	topic := fs.String("topic", "", "topic")
	group := fs.String("group", "", "consumer group (if empty, read one partition directly)")
	strategy := fs.String("strategy", "range", "group assignment: range or roundrobin")
	part := fs.Int("partition", 0, "partition (without -group)")
	offset := fs.Int64("offset", 0, "start offset (without -group)")
	n := fs.Int("n", 0, "exit after this many records (0 = run until interrupted)")
	fs.Parse(args)
	cl := newClient(*bs)
	defer cl.Close()
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	count := 0
	done := func() bool { return *n > 0 && count >= *n }
	if *group == "" {
		off := *offset
		for !done() {
			res, err := cl.Fetch(ctx, *topic, int32(*part), off, 1<<20, time.Second)
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
			for _, r := range res.Records {
				fmt.Printf("%s-%d@%d\t%s\n", *topic, *part, r.Offset, r.Value)
				off = r.Offset + 1
				count++
				if done() {
					break
				}
			}
		}
		return nil
	}
	g, err := cl.JoinGroup(ctx, *group, []string{*topic}, client.GroupOptions{Strategy: *strategy})
	if err != nil {
		return err
	}
	defer g.Close()
	for !done() {
		msgs, err := g.Poll(ctx, time.Second)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		for _, m := range msgs {
			fmt.Printf("%s-%d@%d\t%s\n", m.Topic, m.Partition, m.Offset, m.Value)
			count++
		}
		if len(msgs) > 0 {
			if err := g.Commit(ctx); err != nil && err != client.ErrRebalanced {
				return err
			}
		}
	}
	return nil
}
