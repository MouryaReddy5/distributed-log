# distributed-log

[![CI](https://github.com/MouryaReddy5/distributed-log/actions/workflows/ci.yml/badge.svg)](https://github.com/MouryaReddy5/distributed-log/actions/workflows/ci.yml)

A Kafka-style replicated commit log written in Go with only the standard
library. Brokers are separate processes that talk over TCP using a small
binary protocol. Each partition has one leader and R replicas. The leader
keeps an in-sync replica set (ISR) and a high watermark. A controller elects
a new leader when the old one dies, and followers cut off any divergent tail
using leader epochs.

I built this to learn how Kafka's replication actually works, and to have
tests and measurements that back up each claim below. It is not
production-ready. The [Limitations](#limitations) section lists what is
missing.

About 7,200 lines of Go, of which 1,340 are tests. Go 1.23, no third-party
modules.

## Contents

- [Quick start](#quick-start)
- [Architecture](#architecture)
- [On-disk format](#on-disk-format)
- [Wire protocol](#wire-protocol)
- [Replication and failover](#replication-and-failover)
- [Consumer groups](#consumer-groups)
- [Testing](#testing)
- [Benchmarks](#benchmarks)
- [Limitations](#limitations)

## Quick start

```sh
go build -o bin/dlog ./cmd/dlog

# one controller and three brokers (separate terminals, or append &)
bin/dlog controller -addr 127.0.0.1:9000 -data data/controller
bin/dlog broker -id 1 -addr 127.0.0.1:9001 -data data/b1 -controller 127.0.0.1:9000
bin/dlog broker -id 2 -addr 127.0.0.1:9002 -data data/b2 -controller 127.0.0.1:9000
bin/dlog broker -id 3 -addr 127.0.0.1:9003 -data data/b3 -controller 127.0.0.1:9000

bin/dlog create-topic -bootstrap 127.0.0.1:9001 -topic demo -partitions 3 -replication 3
seq 1 5 | sed 's/^/hello /' | bin/dlog produce -bootstrap 127.0.0.1:9001 -topic demo -partition 1 -acks all
bin/dlog describe -bootstrap 127.0.0.1:9001            # leaders, epochs, ISRs
bin/dlog consume -bootstrap 127.0.0.1:9001 -topic demo -partition 1 -offset 0 -n 5
bin/dlog consume -bootstrap 127.0.0.1:9001 -topic demo -group g1   # group member; commits as it goes
```

`dlog bench` starts its own throwaway cluster (see [Benchmarks](#benchmarks)).
Broker flags include `-min-isr` (default 2), `-fsync batch|interval|never`,
`-segment-bytes`, `-retention-bytes`, `-retention-age` and
`-replica-lag-max`. Run `dlog <command> -h` to see all of them.

## Architecture

```
                         +-------------------------------+
                         |          controller           |
                         |  topics, replicas, leader,    |
                         |  leader epoch, ISR (JSON file)|
                         |  broker liveness (heartbeats) |
                         |  consumer-group coordinator   |
                         +---------------+---------------+
          heartbeat (every 100ms) ->     |    <- AlterISR (leader asks to
          <- full metadata snapshot      |       shrink/expand the ISR)
         +-------------------------------+-------------------------------+
         |                               |                               |
 +-------v--------+   fetch (pull)  +----v-----------+   fetch    +------v---------+
 |   broker 1     | <-------------- |   broker 2     | ---------> |   broker 3     |
 | p0: LEADER     |                 | p0: follower   |            | p0: follower   |
 | p1: follower   | --------------> | p1: LEADER     | <--------- | p1: follower   |
 | p2: follower   |                 | p2: follower   |            | p2: LEADER     |
 +-------^--------+                 +-------^--------+            +-------^--------+
         |  produce / fetch / metadata (TCP, length-prefixed frames)      |
         +---------------------------+----------------------------------+
                                     |
                              client (Go package)
                     producer, fetcher, group consumer
```

| Package | What it does |
|---|---|
| `record` | Record batch encoding, CRC-32C, batch parsing. The same bytes go to disk, over the wire, and to followers. |
| `internal/storage` | Per-partition log: segments, offset index, recovery, retention, fsync policy, leader-epoch cache. |
| `internal/protocol` | API keys, error codes, and hand-written big-endian encoding of every request and response. |
| `internal/rpc` | TCP framing, server, client connection and connection pool. |
| `internal/controller` | Metadata, broker liveness, leader election, ISR commits, group coordinator, partition assignors. |
| `internal/broker` | Partition replicas: produce/fetch handling, high watermark, ISR maintenance, follower fetchers. |
| `client` | Go client: metadata discovery, produce with retries, fetch, topic creation, group consumer. |
| `internal/cluster` | In-process cluster (real TCP on random 127.0.0.1 ports) with kill/restart. Used by the integration tests. |
| `cmd/dlog` | CLI: controller, broker, create-topic, describe, produce, consume, bench. |

## On-disk format

```
<broker -data>/<topic>-<partition>/
    00000000000000000000.log        segment: concatenated record batches
    00000000000000000000.index      offset index for that segment
    00000000000000004812.log        next segment; the name is its base offset
    00000000000000004812.index
    leader-epoch-checkpoint         "epoch startOffset" lines
<controller -data>/controller.json  topics, partition states, broker addresses
<controller -data>/groups/<hex(group)>.json   committed offsets + generation
```

**Record batch** (`record/batch.go`). This is the unit of writing, reading
and replication. All integers are big endian.

| Offset | Size | Field | Set by |
|---|---|---|---|
| 0 | 8 | baseOffset | leader |
| 8 | 4 | length (bytes after this field) | producer |
| 12 | 4 | leaderEpoch | leader |
| 16 | 4 | CRC-32C (Castagnoli) of bytes 20..end | producer |
| 20 | 8 | timestamp (ms) | producer |
| 28 | 4 | record count | producer |
| 32 | ... | records: `keyLen int32, key, valueLen int32, value` (-1 = nil) | producer |

The CRC leaves out baseOffset and leaderEpoch on purpose, so the leader can
stamp them without recomputing it (Kafka does the same). The broker checks
the CRC on every produce request, and followers check it on every batch they
replicate.

**Offset index.** There is one 8-byte entry per batch: the offset relative to
the segment's base (uint32) and the byte position in the .log file (uint32).
A read binary-searches the index for the batch that contains the requested
offset. It then returns whole batches up to `maxBytes`, always at least one,
and never a batch at or past an upper limit (the high watermark for
consumers).

**Segments** roll when the active segment would exceed `-segment-bytes`.

**Recovery.** On startup, the active (last) segment is scanned batch by
batch. Each batch must have a sane length, fit inside the file, have the
expected next offset and pass its CRC. The file is cut back to the end of the
last good batch, and the index is rebuilt from the scan. For older segments
the index file is trusted only if its last entry points at a valid batch
header that ends exactly at the end of the file; otherwise the index is
rebuilt. Epoch-cache entries that start beyond the recovered end of the log
are dropped.

**Retention** deletes whole segments from the oldest end. It applies when the
partition is larger than `-retention-bytes`, or when the segment's newest
batch timestamp is older than `-retention-age`. It never deletes the active
segment, and never deletes a segment that contains offsets at or above the
high watermark.

**fsync policy**:
- `batch`: fsync after every appended batch, before acknowledging it.
- `interval`: a background fsync every 100 ms, done outside the log lock.
- `never`: leave flushing to the OS.

Go's `File.Sync` on macOS uses `F_FULLFSYNC`, which is slow. The benchmark
section shows what this costs.

## Wire protocol

Every message is a length-prefixed frame on a TCP connection:

```
request:  int32 size | int16 apiKey | int32 correlationId | body
response: int32 size | int32 correlationId | body          (size excludes itself)
```

A connection handles one request at a time, in order. The client gets
concurrency by opening more connections (`rpc.Pool`). Body encodings:

- fixed-width big-endian integers
- `string` = int16 length + bytes
- `bytes` = int32 length (-1 = nil) + bytes
- arrays = int32 count + elements

Every response starts with an int16 error code.

| Key | API | Served by | Request -> response (main fields) |
|---|---|---|---|
| 0 | Produce | partition leader | topic, partition, acks (0/1/-1), timeoutMs, one record batch -> error, baseOffset. **acks=0 gets no response frame.** |
| 1 | Fetch | partition leader | replicaId (-1 = consumer), leaderEpoch, topic, partition, offset, maxBytes, maxWaitMs -> error, highWatermark, logStartOffset, batches |
| 2 | ListOffsets | partition leader | topic, partition -> error, logStartOffset, highWatermark |
| 3 | Metadata | any broker, controller | - -> version, controller address, live brokers, topics with partition states |
| 4 | OffsetsForLeaderEpoch | partition leader | topic, partition, epoch -> error, largest epoch <= requested, end offset of that epoch |
| 10 | CreateTopic | controller | name, partitions, replicationFactor -> error, message |
| 11 | BrokerHeartbeat | controller | brokerId, address -> full metadata |
| 12 | AlterISR | controller | brokerId, topic, partition, leaderEpoch, version, new ISR -> error, partition state |
| 20-24 | JoinGroup, GroupHeartbeat, LeaveGroup, OffsetCommit, OffsetFetch | controller | see `internal/protocol/messages.go` |

Error codes are listed in `internal/protocol/messages.go`, for example
`NOT_LEADER`, `FENCED_LEADER_EPOCH`, `NOT_ENOUGH_REPLICAS`,
`OFFSET_OUT_OF_RANGE` and `ILLEGAL_GENERATION`. The client retries the
retriable ones after refreshing metadata.

## Replication and failover

This follows Kafka's ISR design (with KIP-101/279-style epoch truncation), not
Raft.

**Roles.** The controller stores, for each partition: the replica list, the
leader, a leader epoch, a version (bumped on every change) and the ISR. Every
broker heartbeats to the controller every 100 ms. The reply carries the full
metadata, and the broker applies whatever changed:
- become leader for epoch E
- become a follower of broker B for epoch E
- adopt a new ISR

**Followers pull.** Each follower partition runs a fetcher that long-polls the
leader with `Fetch(replicaId, leaderEpoch, offset = my log end offset)`. It
appends the returned batches unchanged (same offsets, same epochs). The fetch
offset tells the leader how far the follower has got.

**High watermark (HW).** The leader sets HW to the smallest log end offset
among the ISR members. HW never goes backwards on a leader. Consumers can only
read below HW, because `Fetch` with `replicaId = -1` is capped at HW. After a
leader change, the new leader treats every follower's position as unknown, so
HW does not move until each ISR member has fetched in the new epoch.

**ISR maintenance.**
- A follower counts as caught up at a fetch if it asks for an offset at or
  beyond the leader's log end offset at the time of its previous fetch
  (Kafka's rule). If it has not been caught up for `-replica-lag-max`
  (default 2 s), the leader proposes removing it.
- A follower whose log end offset has reached HW and the start of the current
  leader epoch is proposed for re-adding.
- Proposals go to the controller with `AlterISR`, tagged with the leader epoch
  and partition version. The controller rejects stale ones. The leader only
  changes its ISR after the controller accepts. While a proposal is in
  flight, the leader uses the union of the old and proposed ISR for HW and
  min-ISR checks. So the leader never treats a record as committed unless
  every replica the controller could elect already has it.
- When a broker's heartbeats stop, the controller also removes that broker
  from every ISR.

**acks.**
- `acks=0`: no response is sent.
- `acks=1`: the leader replies after its own append.
- `acks=all`: the leader replies once HW covers the batch. It also needs the
  ISR to have at least `-min-isr` members, both when the batch arrives and
  when it replies; otherwise it returns `NOT_ENOUGH_REPLICAS`.

The tests and benchmarks use `-min-isr 2` with replication factor 3.

**Leader election.** If no heartbeat arrives from a broker for the session
timeout (2 s by default, 1 s in the tests and benchmarks), the controller
marks it dead. For each partition it led, the controller:
- picks the first live replica that is in the ISR,
- bumps the leader epoch,
- persists the change, which brokers then pick up from their next heartbeat.

The controller never elects a replica outside the ISR (there is no unclean
election). If no ISR member is alive, the partition stays offline until one
returns.

**Divergent tails.** A new follower, including a restarted old leader, first
sends `OffsetsForLeaderEpoch(myLatestEpoch)`. The leader replies with the
largest epoch it knows that is at or below that, and where that epoch ends in
its own log. The follower truncates to the smaller of that offset and its own
end offset for the same epoch, then starts fetching. Example from a test run:

```
controller: events-0 leader 2 -> 1 (epoch 2, isr [1 3])
broker 1:   events-0: leader for epoch 2 (leo 1287, hw 1275, isr [1 3])
broker 3:   events-0: truncated divergent tail 1290 -> 1287
broker 2:   events-0: truncated divergent tail 1290 -> 1287   (after restarting)
```

Records 1287-1289 had been appended by the old leader but were never below
HW, so no producer using `acks=all` had been told they were written.

**Failover time** is roughly:
- the session timeout, plus up to one 50 ms controller check,
- plus up to one heartbeat interval for the new leader and the brokers to
  learn of the change,
- plus the client's metadata refresh and retry.

With a 1 s session timeout, the next `acks=all` write succeeded 1.05-1.12 s
after a SIGKILL (see the benchmarks).

## Consumer groups

The group coordinator runs in the controller and assigns partitions on the
server side. The `range` assignor gives each member a contiguous block of
every subscribed topic. The `roundrobin` assignor deals all partitions out
one at a time.

A rebalance happens when a member:
- joins,
- changes its subscription,
- leaves (`LeaveGroup`), or
- stops heartbeating for its session timeout.

Each rebalance starts a new generation with a freshly computed assignment.
Members learn about it from their next heartbeat, drop their positions and
restart every partition from its committed offset.

`OffsetCommit` must name the current generation and may only cover partitions
the member owns in it. So a member that has not yet seen a rebalance, or that
has crashed, cannot overwrite the new owner's progress. Committed offsets and
the generation number are stored in one JSON file per group. Each file is
written atomically (temp file, fsync, rename) on every commit.

Delivery is at least once. There is no barrier during a rebalance, so for up
to one heartbeat interval the old owner can still fetch a partition it has
lost; its commits are rejected, but records may be processed twice.

## Testing

```sh
go vet ./...                 # clean
gofmt -l .                   # no output
go test -race ./...          # all packages
```

**Storage** (`internal/storage`, `record`):
- Append/read round trips across many segments, including reading from every
  single offset and after reopening.
- The `.index` file holds the exact (relative offset, position) pair for each
  batch.
- `maxBytes` and `maxOffset` limits.
- Recovery after a torn tail (the last batch cut at several points).
- Recovery after a bit flip in a batch, caught by the CRC; the log is cut
  back to the last good batch and new appends continue from there.
- A garbage index on an old segment gets rebuilt.
- Size- and age-based retention, which never deletes at or above HW.
- Truncation across segments, with the epoch cache kept in step and
  persisted.
- Replica appends must be contiguous.
- Each fsync policy reopens cleanly. This only checks that the policies run;
  power loss is not simulated.
- A single flipped bit anywhere in the CRC-covered region is detected.

**Cluster** (`internal/cluster`): each test starts a real cluster in-process,
with a controller and 3 brokers on random 127.0.0.1 ports, and kills or
restarts brokers by closing all their sockets and files with no flush.

| Test | Property checked |
|---|---|
| `TestNoAckedWriteLostOnLeaderKill` | 4 producers write with `acks=all` while the leader is killed twice, and each killed broker is restarted and rejoins the ISR. Every acknowledged record is in the final log **at the offset that was acknowledged**. Offsets are contiguous. All three replicas end up byte-identical. |
| `TestConsumersOnlySeeCommittedRecords` | Producers use `acks=1`, so the leader can be ahead of its followers. A consumer reads at the same time and the leader is killed. No record was ever returned at or above the HW reported with it. Everything the consumer saw is still in the final log at the same offset. In three runs, the failover lost 6, 39 and 6 of the acks=1 records (about 1.5k-2.7k per run). That is expected with acks=1, and the consumer had seen none of them. |
| `TestAcksAllRejectedBelowMinISR` | With 2 of 3 replicas dead, `acks=all` is refused (`NOT_ENOUGH_REPLICAS`) while `acks=1` still works. |
| `TestProduceConsumeRoundTrip` | Base offsets, contents and per-partition order across 3 partitions; replicas byte-identical. |
| `TestBrokerRestartKeepsData` | All three brokers are restarted one at a time; data, order and replica equality are preserved. |
| `TestGroupRebalance` (range, roundrobin) | 7 partitions. After 3 members join, one leaves, one crashes (session timeout) and one new member joins, each generation gives **every partition to exactly one member**. A commit from the crashed member is rejected. |
| `TestGroupConsumesEverything` | Two members commit as they go and one leaves halfway. All 400 records are seen, and no partition skips forward. |
| `TestCommittedOffsetsSurviveControllerRestart` | Committed offsets survive a controller restart. A new member resumes exactly there. Failover still works afterwards. |

Plus protocol round-trip and truncated-input tests, and assignor unit tests
(exactly-once ownership and balance for 1-9 members, subscriptions, range
contiguity).

**Flakiness check.** On the Apple M5 laptop described below:
- 5 consecutive `go test -race -count=1 ./...` runs all passed (about 19 s
  each).
- `go test -race -count=10 ./internal/cluster` (80 cluster-test executions)
  passed in 115 s.
- After the final test edits (a stricter commit-fencing check in
  `TestGroupRebalance`, and logging of acks=1 losses), 3 more full
  `go test -race ./...` runs passed.

There are 28 top-level test functions, plus subtests.

What is **not** tested:
- network partitions (the harness kills processes; it does not cut links)
- disk failures and power loss
- clock skew
- Jepsen-style history checking

## Benchmarks

**Machine:** Apple M5 laptop, 10 cores, 24 GB RAM, macOS, internal SSD, Go
1.23.12.

**Setup:** `dlog bench` starts one controller and three broker processes from
the same binary, all on 127.0.0.1, and drives them from the bench process.
Topics use replication factor 3 and `-min-isr 2`. **These are localhost
numbers: there is no real network. All four processes and the load generator
share one machine's CPU and SSD. Read them as relative costs, not as what the
system would do across machines.** The raw JSON is in [`results/`](results/).

```sh
go build -o bin/dlog ./cmd/dlog
bin/dlog bench -out results -scenarios throughput -fsync interval -duration 8s
bin/dlog bench -out results/repeat -scenarios throughput -fsync interval -duration 8s
bin/dlog bench -out results -scenarios throughput -fsync never -duration 5s
bin/dlog bench -out results -scenarios throughput -fsync batch -duration 5s
bin/dlog bench -out results -scenarios latency -rate 1000 -latency-duration 10s
bin/dlog bench -out results -scenarios failover -trials 5 -session-timeout 1s
bin/dlog bench -out results -scenarios chaos -trials 150
```

### Producer throughput

Settings:
- 3 partitions, 8 producer goroutines, each with one request in flight.
- About 64 KiB of payload per request: 655 records of 100 B, or 64 records
  of 1 KB.
- The same pre-built batch is re-sent each time, and there is no
  compression.

MB/s counts message payload only, with 1 MB = 10^6 bytes. Request latency is
the time for one produce call, as seen by the client.

| Size | acks | fsync | msgs/s | MB/s | request p50 | request p99 |
|---|---|---|---|---|---|---|
| 100 B | 1 | interval (run 1 / run 2) | 3,095,815 / 2,294,806 | 309.6 / 229.5 | 0.34 / 0.41 ms | 48.0 / 62.0 ms |
| 100 B | all | interval (run 1 / run 2) | 1,276,670 / 1,769,099 | 127.7 / 176.9 | 0.76 / 0.75 ms | 63.5 / 68.5 ms |
| 1 KB | 1 | interval (run 1 / run 2) | 241,411 / 192,373 | 247.2 / 197.0 | 0.36 / 0.41 ms | 56.3 / 64.5 ms |
| 1 KB | all | interval (run 1 / run 2) | 232,440 / 187,050 | 238.0 / 191.5 | 0.60 / 0.59 ms | 63.3 / 47.2 ms |
| 100 B | 1 | never | 5,190,866 | 519.1 | 0.39 ms | 5.97 ms |
| 100 B | all | never | 5,034,180 | 503.4 | 0.65 ms | 3.99 ms |
| 1 KB | 1 | never | 543,957 | 557.0 | 0.30 ms | 4.06 ms |
| 1 KB | all | never | 461,718 | 472.8 | 0.55 ms | 4.44 ms |
| 100 B | 1 | batch | 110,115 | 11.0 | 38.0 ms | 126.1 ms |
| 100 B | all | batch | 66,527 | 6.7 | 80.9 ms | 126.2 ms |
| 1 KB | 1 | batch | 10,718 | 11.0 | 46.0 ms | 100.0 ms |
| 1 KB | all | batch | 5,638 | 5.8 | 99.8 ms | 131.0 ms |

What I take from this:
- fsync dominates. On macOS, `File.Sync` is `F_FULLFSYNC`. With the 100 ms
  background fsync, the median request stays below 1 ms, but the p99 goes to
  about 50-70 ms, and throughput is roughly half of `fsync=never`. The
  background fsync no longer holds the log lock; the remaining stalls appear
  to come from the filesystem itself, because they disappear with
  `fsync=never`.
- The two `interval` runs differ by up to about 40%. Treat single numbers as
  rough.
- With fsync per batch, every request waits for a full flush on each replica,
  so throughput drops by one to two orders of magnitude.

### End-to-end latency

Settings:
- One 100-byte record per produce request, at a target of 1000 requests/s
  (a Go ticker; ticks are skipped when a request takes longer than 1 ms).
- A consumer in the same process long-polls the partition.
- Latency runs from just before the produce call to when the consumer
  receives the record. Both sides use the same clock.
- 1 partition, `fsync=interval`, 10 s run after a 1 s warm-up.

| acks | samples | e2e p50 | e2e p95 | e2e p99 | e2e max | produce p50 | produce p99 |
|---|---|---|---|---|---|---|---|
| 1 | 8,577 | 0.38 ms | 0.99 ms | 12.06 ms | 22.1 ms | 0.15 ms | 7.85 ms |
| all | 6,482 | 0.16 ms | 3.79 ms | 16.63 ms | 88.0 ms | 0.16 ms | 16.62 ms |

A consumer only sees a record once it is below the high watermark, so even
with `acks=1` the end-to-end time includes a replication round trip. With
`acks=all`, the produce reply and the consumer's long poll are woken by the
same HW advance, so the two latencies come out almost the same. The tail is
again mostly fsync stalls.

### Failover

This measures the time from SIGKILL of the partition leader's process (and
reaping it) to the next successful `acks=all` write. It uses 1 partition with
replication factor 3, a 1 s controller session timeout, 100 ms broker
heartbeats and a 10 ms client retry backoff. Each trial first waits for the
full ISR and writes 50 records, then kills the leader. It writes 50 more
afterwards and restarts the killed broker before the next trial.

| Trial | killed | new leader | time to next acks=all write |
|---|---|---|---|
| 1 | 1 | 2 | 1103 ms |
| 2 | 2 | 1 | 1106 ms |
| 3 | 1 | 2 | 1087 ms |
| 4 | 2 | 1 | 1055 ms |
| 5 | 1 | 2 | 1115 ms |

Median 1103 ms, min 1055 ms, max 1115 ms. Almost all of it is the session
timeout, the time the controller waits before declaring the broker dead. At
the end, the run checked all 505 acknowledged records: 0 were lost.

### Crash test

The failover benchmark above writes one record at a time. The `chaos`
scenario (`cmd/dlog/chaos.go`) is harsher: four producers write 100-byte
records with `acks=all` continuously (pausing 1 ms between writes) while the
bench SIGKILLs a broker, waits for the controller to react and for a write to
be acknowledged again, restarts the broker, and waits for it to rejoin the ISR.
Two trials in three kill the leader; the third kills a follower. Every trial is
recorded as a timeline (controller state on each change, acknowledged writes
per 50 ms, and any truncation the restarted broker logs). At the end it reads
the whole partition and checks that every acknowledged write is at the offset
it was acknowledged at, then compares the three replicas' segment files.

Result of 150 kills ([`results/bench-chaos-fsync-interval.json`](results/bench-chaos-fsync-interval.json)):

| | |
|---|---|
| Kills | 150 (100 leaders, 50 followers), 362 s |
| Acknowledged writes | 471,555 |
| Acknowledged writes lost | **0** |
| Writes that returned an error | 0 (the client retries until a new leader accepts them) |
| Duplicate records | 70: a retry of a write whose first attempt had committed but whose reply was lost. There is no idempotent producer, so delivery is at-least-once. |
| Kill to next acknowledged write, leader killed | median 1,052 ms, min 996 ms, max 1,154 ms |
| Kill to next acknowledged write, follower killed | median 996 ms (writes wait until the controller drops it from the ISR) |
| Restart to back in the ISR | median 257 ms |
| Truncations on rejoin | 9 of 100 leader kills; 17 uncommitted records in total |
| Replica segment files after the run | byte-identical on all three brokers (same SHA-256) |

CI runs a 20-kill version of this test on every push and fails if any
acknowledged write is lost or the replicas differ.

## Limitations

- **Single controller, not replicated.** One controller process holds all
  metadata and also coordinates consumer groups. While it is down:
  - no leader election, ISR change, topic creation or group operation can
    happen;
  - existing leaders keep serving reads and writes;
  - a leader whose follower dies cannot shrink its ISR, so `acks=all` writes
    time out.

  Kafka solves this with a replicated controller quorum (KRaft); this project
  does not.
- **Failure detection is heartbeat-only.** A broker that restarts within the
  session timeout is not noticed as having failed. It resumes as leader for
  the same epoch.
- **Network partitions are not handled specially or tested.** For example,
  there is no lease that stops a leader cut off from the controller from
  serving reads.
- **No exactly-once.** There is no idempotent producer and there are no
  transactions. A produce retry after a lost response writes the batch twice.
  Consumer groups are at-least-once.
- **No compression, no record headers**, and a single timestamp per batch.
- **The client does not batch for you.** Each produce request carries one
  batch for one partition. A connection has one request in flight; there is
  no pipelining.
- **Followers use one fetcher (goroutine plus TCP connection) per
  partition.** Kafka multiplexes all partitions for a leader into one fetch
  session.
- **The high watermark is not checkpointed to disk.** After a restart, a
  leader's HW starts low and catches up once followers fetch, so consumers can
  briefly see less data than before.
- **Durability depends on the fsync policy.** With `interval` or `never`, an
  acknowledged write survives a process crash, because the data is in the OS
  page cache. It may not survive every replica losing power at once. This is
  the same trade-off as Kafka's default.
- **Recovery only CRC-checks the active segment.** Older segments are trusted
  if their index is consistent.
- **Topic management is minimal.** There is no partition reassignment, no
  adding partitions, no topic deletion and no preferred-leader rebalancing,
  so leaders stay where failover moved them.
- **Committed offsets are JSON files rewritten on every commit**, not a
  compacted log.
- **No security or quotas:** no TLS, authentication, ACLs or rate limits.
- **Benchmarks ran on one laptop over localhost.**
