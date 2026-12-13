# raft-kv

A fault-tolerant key-value store in Java 21. It replicates every key across a
3- or 5-node cluster with the Raft consensus algorithm over gRPC. A randomized
fault-injection harness and a linearizability checker test that it stays
correct while nodes crash, the network splits and messages are lost.

The Raft core follows Figure 2 of the Raft paper. It adds pre-vote,
check-quorum, fast log backup, a no-op on election, group commit, snapshots
with InstallSnapshot, ReadIndex reads and leadership transfer. Writes are
durable: term, vote and every log entry are fsynced to a CRC-checked
write-ahead log before any reply. Client sessions `(clientId, seq)` make retried
writes apply exactly once.

The same node code runs in two worlds:

* **Production:** real threads, gRPC and files.
* **Simulation:** a deterministic, single-threaded, virtual-time simulator.
  A whole 20-second, 5-node fault run takes a few milliseconds, and any failing
  seed replays exactly.

**Results on this machine** (every number measured; setup in [Benchmarks](#benchmarks)):

* **10,000 randomized fault runs, 0 violations.** About 20 million client
  operations with partitions, crashes, 10–20% message loss, delay and
  reordering, all checked with Porcupine.
* **Every injected bug was caught (5 of 5).** Four were caught by the randomized
  harness within the first 1–10 seeds, and the Figure 8 commit bug by a scripted
  scenario.
* **Fast failover with no lost writes.** After `kill -9` of the leader under
  load, the median write outage was **289 ms** (3 nodes) and **269 ms** (5 nodes),
  with a worst case of 358 ms. Re-election in the simulator: p50 174 ms,
  p99 388 ms. No acknowledged write was lost.
* **Batching lifts throughput 17x.** At 64 clients, 64 entries per
  AppendEntries and per fsync gives **2,805 ops/s** against **161 ops/s** for one
  entry. Lifting the cap to 256 reached **10.6k writes/s** at 256 clients.

```mermaid
flowchart LR
  C[Client library<br/>clientId + seq, leader hints] -->|gRPC| KV
  H[Test harness<br/>clients + nemesis] -.->|simulated net| KV
  subgraph Node[One Raft node, one JVM]
    KV[KV service<br/>get put delete CAS scan] --> R[Raft core<br/>one event-loop thread]
    R <--> T[Transport<br/>gRPC or simulated]
    R --> A[Applier thread]
    A --> SM[KV state machine<br/>TreeMap + session table]
    R --> L[Log + term/vote<br/>CRC records, fsync]
    SM --> S[Snapshot store<br/>temp, fsync, rename]
    S -. trims .-> L
  end
  T <--> P[Peer nodes]
```

## Running it

You need a JDK 21 or newer. The Gradle wrapper downloads Gradle, and a Go
toolchain is needed only for the linearizability checker.

```bash
./gradlew cluster                          # 3-node cluster on localhost:7000-7002, data in ./data
./gradlew kv --args="put greeting hello"   # in another terminal
./gradlew kv --args="get greeting"
./gradlew kv --args="cas greeting hello bye"
./gradlew kv --args="scan a z"
```

```bash
./gradlew test                             # unit, simulation, real-cluster and linearizability smoke tests
./gradlew fuzz -Pseeds=1000                # randomized fault runs, checked with Porcupine
./gradlew fuzz -Pseeds=200 -Pbug=staleLocalReads -PstopOnFirst   # show the checker catching a bug
./gradlew bench                            # benchmarks, writes bench/results/*.csv
python3 bench/plot.py                      # renders bench/charts/*.svg
```

A 5-node cluster in containers, with real network faults:

```bash
./gradlew shadowJar && docker compose up --build -d
scripts/docker-faults.sh partition n0 n1   # iptables partition; also: loss 15 | delay 50 | kill n2 | heal
scripts/docker-check.sh 60 300             # writes under 60 s of random faults, then verifies none was lost
```

I verified the image with podman on this machine, running the five containers
as the compose file defines them. Inside the containers, `tc netem` loss and
`iptables` drops both worked. With 15% loss on one node and a blocked link,
I SIGKILLed two of the five containers during 60 writes and restarted them.
All 60 writes were acknowledged and all 60 read back afterwards.

To start one node by hand, run
`java -jar build/libs/raft-kv-0.1.0-all.jar --id 0 --members h0:7000,h1:7000,h2:7000 --data /var/lib/raftkv`.
Optional flags: `--no-fsync`, `--batch N`, `--snapshot-bytes N`, `--election-ms 150-300`,
`--heartbeat-ms 50` and `--no-read-index`.

## Correctness argument

**What is guaranteed.** Every operation (get, put, delete, compare-and-set and
range scan) is linearizable as observed by clients. No acknowledged write is lost,
provided a majority of nodes eventually comes back with its disk intact. The
cluster is available whenever a majority is up and connected. A minority
partition can neither commit nor serve ReadIndex reads, so in CAP terms the
system is CP.

**Why it holds.** The guarantees rest on these mechanisms:

* Votes and log entries are durable before any reply, and votes go only to
  candidates whose log is at least as up to date. Together these give
  election safety and the leader-completeness property.
* The Figure 8 commit rule: a leader counts replicas only for entries from its
  own term, and appends a no-op so that earlier entries commit indirectly.
* Reads either go through the log or use ReadIndex, which confirms leadership
  through a majority heartbeat round before reading at the commit index.
* The session table is part of the replicated state, so every replica makes the
  same dedupe decision and a retry never executes twice.

[docs/DESIGN.md](docs/DESIGN.md) has the full argument, the on-disk format, the
pitfalls checklist, and a table mapping each property to the test that checks it.

**How it's checked.**

| Check | Where |
|---|---|
| At most one leader per term: asserted on every simulated run | `SimCluster`; `ElectionTest` (500 seeds with loss and crashes) |
| Every node applies the same entry at each index | `SimCluster` applier hook, every run |
| Committed log prefixes identical; replicas converge | `SimCluster.checkLogMatching`, `FuzzRun.checkConvergence` |
| Linearizability under partitions, crashes, loss, reordering | `FuzzRun` + Porcupine (`checker/`), `LinearizabilityTest` |
| No acknowledged write lost when any node is killed at any moment | `SnapshotAndCrashTest`, `RealClusterTest` (files, gRPC, full restart) |
| Torn writes, CRC recovery, truncation, compaction | `FileLogStoreTest` |
| Vote rules, stale terms, fast backup, no truncation by stale AppendEntries | `VoteRulesTest` |
| Leader within 1 s; re-election after the leader is partitioned off | `ElectionTest` (500 seeds each) |
| Retried writes apply exactly once | `ReplicationTest`, `KvStateMachineTest` |
| Figure 8 | `Figure8Test` |
| Same seed ⇒ same run | `SimNetworkTest`, `ElectionTest.sameSeedSameElectionHistory` |

**One fault run** (`harness/FuzzRun`) does the following:

1. Starts 5 nodes on the simulated network.
2. Runs 8 concurrent clients doing get, put, delete and CAS on 5 keys, so
   operations collide.
3. Meanwhile, every 0.2–1.2 s a nemesis does one of the following:
   * splits the cluster into a minority and a majority,
   * cuts the leader off into a minority,
   * crashes a node (losing its unsynced writes) and restarts it later,
   * blocks one-way links,
   * switches on 10–20% message loss with long delays (which reorder messages).
4. At 15 s it heals everything and the clients run for 3 more seconds.
5. Every operation is recorded with call and return times on a logical clock.
   Timed-out operations stay in the history as *unknown*.
6. The Go checker splits the history by key and runs Porcupine on each key.

A run also randomizes the snapshot threshold, the AppendEntries batch size and
whether reads use the log or ReadIndex. On average each run has 4 crashes,
7 partitions and 8–9 elections. A failing seed keeps its history, a trace of
every nemesis action and leader change, and Porcupine's HTML visualization in
`build/fuzz/`. `./gradlew fuzz -Pstart=<seed> -Pseeds=1` replays it exactly.

```
RESULT seeds=10000 linearizability_violations=0 invariant_violations=0 inconclusive=0 ops=19994100 unknown=23989 time=57.9s bugs=none
```

## Bug injection: proof that the checker catches bugs

Each bug is a flag in `raft/Bugs.java` that the harness switches on. The table
shows the result of `./gradlew fuzz -Pseeds=200 -Pbug=<name>`.

| Injected bug | What breaks | Caught by | First failing seed |
|---|---|---|---|
| `staleLocalReads`: leader answers reads from memory without confirming leadership | a leader cut off in a minority serves stale data | Porcupine (not linearizable) | seed 1; 9 of the first 64 seeds |
| `noDedupe`: state machine ignores client sessions | a retried put/CAS applies twice | Porcupine | seed 1; 61 of the first 64 seeds |
| `voteWithoutLogCheck`: grant votes without the up-to-date check | a stale node wins and overwrites committed entries | state-machine-safety invariant | seed 1 |
| `skipFsync`: acknowledge before the log is durable | a crash loses entries a majority "had" | state-machine-safety invariant; Porcupine | seed 9 |
| `commitOldTermByCount`: Figure 8 rule removed | an applied entry is overwritten by a later leader | state-machine-safety invariant | scripted `Figure8Test`: caught in 24 of 30 seeds |

Random runs did not hit the Figure 8 bug in 3,000 seeds. Our leader sends its
no-op in the same AppendEntries batch as the older entries, so the window in
which an old-term entry sits on a majority without the no-op almost never opens.
`Figure8Test` therefore scripts the paper's Figure 8 on the simulator:

1. Leader L1 replicates entry X to one follower only.
2. The other three nodes elect L2, whose no-op lands at X's index on L2 alone.
3. L2 is cut off, and L3 is elected and replicates X to a majority.
   * With the bug, L3 commits and applies X. The harness isolates L3 at that
     instant.
   * L2 then returns and wins, because its last term beats the X holders', and
     it overwrites index i. The invariant reports *"index i applied as term t
     and term t+1"*.
   * With the correct rule, the same script is safe in 30 of 30 seeds.

## Benchmarks

**Setup.**

* **Machine:** Intel i5-12500H (16 threads), 16 GB RAM, Fedora (Linux 6.19).
  JDK 21.0.13 (Temurin).
* **Disk:** Micron 2450 NVMe with btrfs. A 128-byte append plus `fdatasync`
  measured p50 4.75 ms / p99 6.2 ms.
* **Cluster:** each replica is a separate JVM process on localhost, using the
  real gRPC transport, with fsync on unless stated.
* **Load:** a closed-loop load generator (`bench/LoadGen`). Each client has one
  request in flight, writes 100-byte values over 1,000 keys, and records latency
  in HdrHistogram. Each data point is a 2 s warm-up followed by a 5 s
  measurement.
* **Code tested:** commit `d80f2b9` for the cluster, fsync, reads, load and failover runs, and `ea6293b` for the batching, batch-cap and profile runs. The only difference is the retry fix described under batching. Raw data is in `bench/results/*.csv`.

Every replica shares one disk and one filesystem. btrfs partly serializes
fsyncs from different processes, so a write that would cost about one fsync on
separate machines costs closer to two here. Treat the absolute numbers as
specific to this machine. The trade-offs carry over.

### Cluster size: 3 vs 5 nodes

![cluster p50](bench/charts/cluster-p50.svg)
![cluster throughput](bench/charts/cluster-throughput.svg)

At 1 client, p50 rises from 8.1 ms to 9.9 ms going from 3 to 5 nodes, and at 32
clients throughput falls from 1,465 to 1,341 ops/s. A 5-node commit needs 3 acks
instead of 2, and the leader sends to twice as many followers. Here the bigger
cost is that five processes contend for the same fsync path.

### fsync on vs off

![fsync p50](bench/charts/fsync-p50.svg)
![fsync throughput](bench/charts/fsync-throughput.svg)

At 1 client, p50 is **8.4 ms with fsync and 0.57 ms without**, so fsync is about
93% of write latency. At 32 clients the gap is 1,401 vs 11,439 ops/s. Turning
fsync off is fast but unsafe: the `skipFsync` bug shows a whole-cluster power
loss erasing acknowledged writes.

### Batching: 1 vs 64 entries per AppendEntries and per fsync

![batching throughput](bench/charts/batching-throughput.svg)
![batching p99](bench/charts/batching-p99.svg)

At 64 clients, **2,805 ops/s with batch 64 vs 161 ops/s with batch 1, a 17x
gain**. With batch 1 every write waits in line for its own fsync, so p50 grows
with the queue (374 ms at 64 clients). With batching, one fsync covers everything
queued while the last one ran, so p50 stays near 22 ms however many clients
there are. Latency for a single request does rise a little, because it waits
for the batch in progress.

The batch-1 configuration also found a real bug. Writes took longer than the
client's attempt timeout, so retries re-proposed the same command, the log
filled with duplicates, and throughput fell to **zero**. The leader now attaches
a retry to the in-flight proposal of the same `(clientId, seq)` (commit
`KV: a retry joins the in-flight proposal`).

### Read path: through the log vs ReadIndex

![reads p50](bench/charts/reads-p50.svg)
![reads throughput](bench/charts/reads-throughput.svg)

At 1 client, ReadIndex has a p50 of **0.71 ms vs 8.4 ms** through the log, and at
32 clients it serves **7,663 vs 1,318 reads/s**. ReadIndex skips the log append
and its fsync. It costs only one heartbeat round to a majority, and that round
is shared by every read pending at the time.

### Load: 1 to 256 concurrent clients

![load throughput](bench/charts/load-throughput.svg)
![load p99](bench/charts/load-p99.svg)

Throughput grows roughly linearly while batches fill (110 ops/s at 1 client up
to 5,394 at 128) and then levels off: 5,690 at 256 clients, where p50 doubles
to 43 ms.

**Finding the bottleneck with a profiler.** I recorded JFR on all three nodes at
256 clients (`./gradlew bench -Pexperiments=profile`, with `jdk.FileForce`
recorded at a 0 ms threshold):

* There were only ~180 CPU samples on the leader in 8 s, so it is not CPU-bound.
* Each node's Raft thread was blocked in `FileChannel.force` for **~6.1 s of the
  ~8 s recording**: 788 fsyncs, p50 7.9 ms each.
* That works out to about 43 entries per fsync, against a cap of 64.

So the Raft loop spends most of its time waiting on fsync, and the batch cap
limits how much each fsync carries. Raising the cap to 256 confirms it:

![batch cap](bench/charts/batchcap-throughput.svg)

At 256 clients that gives **10,623 vs 4,491 ops/s (2.4x)**, with p50 dropping
from 54 ms to 23 ms. The next step would be to move fsync off the Raft thread
onto a dedicated log-writer thread, so the loop keeps accepting and replicating
while the disk syncs.

### Failover: kill -9 the leader under load

![failover](bench/charts/failover.svg)

With 16 clients writing, I sent SIGKILL to the leader process 10 times per
cluster size. The time from the last successful write before the kill to the
first one after it had a **median of 289 ms and max of 358 ms with 3 nodes**, and
a **median of 269 ms and max of 327 ms with 5 nodes**. That is about one election
timeout (150–300 ms randomized) plus a round trip. No acknowledged write was lost.

The same measurement in the simulator, over 2,000 seeds and timed from crash to
a new stable leader, gave p50 174 ms, p90 222 ms, p99 388 ms and max 626 ms. The
p99 tail comes from split votes, which need a second election round.

## Project layout

| Path | Contents |
|---|---|
| `src/main/proto/raftkv.proto` | client API, Raft messages, snapshot format |
| `raftkv/raft` | `RaftNode` (consensus core), `Applier`, `EventLoop`, `RaftConfig`, `Bugs` |
| `raftkv/storage` | `FileLogStore` (CRC WAL), `FileMetaStore`, `FileSnapshotStore`, `MemoryStorage` |
| `raftkv/kv` | `KvStateMachine`, `SessionTable`, `RaftKvExecutor`, `KvNode`, gRPC service |
| `raftkv/transport` | `Transport`, `GrpcTransport`, `sim/SimScheduler`, `sim/SimNetwork` |
| `raftkv/client` | `KvClient` (leader hints, retries, sessions), `KvCli` |
| `raftkv/harness` | `SimCluster`, `SimClient`, `FuzzRun`, `History`, `FuzzMain` |
| `raftkv/bench` | `LoadGen` (HdrHistogram), `LocalCluster` (one process per node), `BenchMain` |
| `raftkv/server` | `RaftServer`, `RaftServerMain`, `LocalClusterMain` |
| `checker/` | Porcupine linearizability checker (Go) + model tests |
| `bench/` | results CSVs, `plot.py`, charts |
| `docs/DESIGN.md` | design, correctness argument, interview Q&A |

## Known limits

* **No membership changes.** The member list is fixed at start-up.
* **A single Raft group.** There is no sharding, so every node stores every key.
  Range-partitioned shards are the natural next step: the state machine is a
  sorted map and range scans already exist.
* **Single-message snapshots.** A snapshot is sent as one message and held in
  memory, so it suits state up to a few hundred MB.
* **fsync blocks the Raft thread.** See the profile above.
* **No leader leases.** Reads are either log reads or ReadIndex.
* **Unauthenticated plaintext gRPC.** There is no TLS or authentication.
* **Simulator and checker assumptions.** The simulator models crashes as losing
  unsynced writes and does not model disk corruption beyond torn tails. The
  checker treats timed-out operations as possibly applied, so a bug that only
  shows up in operations that never return is invisible to it.
