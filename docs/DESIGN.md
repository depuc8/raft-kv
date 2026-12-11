# Design notes and correctness argument

This document explains how the store works, what it guarantees, and which
test checks each guarantee. The README has the summary and the numbers.

## Components and threads

| Component | Code | Thread |
|---|---|---|
| KV service (gRPC) | `kv/KvGrpcService`, `kv/RaftKvExecutor` | gRPC threads, hand off immediately |
| Raft core | `raft/RaftNode` | **one event-loop thread** owns all Raft state |
| Applier | `raft/Applier` | its own thread; applies committed entries in order |
| State machine | `kv/KvStateMachine` + `kv/SessionTable` | touched only by the applier thread |
| Log + persistent state | `storage/FileLogStore`, `FileMetaStore` | called only from the Raft thread |
| Snapshot store | `storage/FileSnapshotStore` | written by the applier, read by the Raft thread without blocking |
| Transport | `transport/GrpcTransport`, `transport/sim/SimNetwork` | one-way messages |
| Client | `client/KvClient`, `harness/SimClient` | retries with the same `(clientId, seq)` |

Three interfaces separate the layers, and each has a real and a test implementation:

* `Transport`: gRPC, or the seeded simulated network.
* `LogStore`/`MetaStore`/`SnapshotStore`: files with CRC and fsync, or `MemoryStorage`,
  which throws away every unsynced write on a simulated crash.
* `EventLoop`: a real thread, or an actor on the virtual-time `SimScheduler`.

`KvNode` wires the same classes together in both worlds, so the code under test in
the simulator is the code that runs in production. Only the three adapters change.

### Why one event loop

RPC handlers, timer ticks, client proposals and applier callbacks are all posted
to the Raft loop as tasks. No Raft field is ever touched by two threads, so the
core has no locks: none can be held across a send or an fsync. The one lock that
remains, `FileSnapshotStore.writeLock`, only serializes snapshot writers. Readers
see a volatile reference and never wait on it.

## Raft core (Figure 2, plus the thesis extensions)

* **Elections.** The election timeout is randomized in 150–300 ms, with heartbeats
  every 50 ms on a 10 ms tick. A vote is granted only if the candidate's log is at
  least as up to date as ours: compare the last term, then the last index. The vote
  is fsynced before the reply leaves (`VoteRulesTest.grantsToUpToDateCandidateAndPersistsBeforeReplying`
  checks the disk state at the moment of sending).
* **Pre-vote and check-quorum.** A node first asks for pre-votes for `term+1`
  without changing any state. Peers that still hear from a leader refuse. A leader
  that cannot reach a majority for an election timeout steps down. Together they
  stop a node that rejoins after a partition from forcing the healthy leader out
  (`ElectionTest.newLeaderAfterLeaderIsPartitionedOff` checks that the term does
  not change on rejoin).
* **Replication.** AppendEntries carries `prevLogIndex/prevLogTerm`. On a mismatch
  the follower returns `conflictTerm` and the first index of that term, or its log
  length. The leader then jumps `nextIndex` back a whole term per round trip (fast
  backup). The follower truncates only on a real conflict, never because a stale,
  shorter message arrived. Its `matchIndex` is `prev + entries`, never its `lastIndex`.
* **Commit rule (Figure 8).** The leader advances `commitIndex` to N only if a
  majority stores N **and** `term(N) == currentTerm`. A new leader appends a no-op
  so that earlier entries commit indirectly.
* **Durability.** The leader sends a batch to followers before its own fsync, so the
  disk writes overlap, but it counts itself toward a majority only up to its synced
  index. Followers fsync before acknowledging.
* **Group commit.** Proposals queue on the loop. One flush appends all of them
  (up to 64), sends them, and fsyncs once. `maxEntriesPerAppend` caps each
  AppendEntries.
* **Snapshots.** When the log passes a byte threshold, the applier serializes the
  state machine (map plus session table) at its `lastApplied` and writes it (temp
  file, fsync, rename, directory fsync). The core then compacts the log. A follower
  whose `nextIndex` falls behind the snapshot gets `InstallSnapshot`.
* **ReadIndex.** A read records `commitIndex`, runs one heartbeat round tagged
  with a round number, and once a majority has echoed that round it waits for the
  applier to reach the index, then reads. It waits until the leader's no-op is
  committed, so `commitIndex` is current.
* **Leadership transfer.** The leader stops accepting writes, brings the target up
  to date, and sends `TimeoutNow`. The target starts an election that skips pre-vote
  and leader stickiness.

### Pitfalls checklist from the spec

| Pitfall | Where it's handled |
|---|---|
| Reset election timer only on granting a vote or hearing from the current leader | `handleRequestVote` (grant only), `handleAppendEntries`, `handleInstallSnapshot` |
| Step down and persist on any higher term | top of `onMessage` → `becomeFollower` → `persistMeta` |
| Ignore replies from old terms | `onMessage` drops lower-term replies; reply handlers check `role`/term |
| Never hold a lock while sending or writing to disk | single event loop, no locks in the core |
| New leader appends a no-op | `becomeLeader` |

## Storage format

`raft.log` is a 32-byte header (`magic | version | baseIndex | baseTerm | crc`)
followed by records:

```
length u32 | crc32 u32 | term u64 | index u64 | payload[length]       crc over term, index, payload
```

On open, records are read until the first short record, bad CRC or out-of-sequence
index. The file is truncated there, which handles a write torn by a crash.
Compaction writes the surviving suffix to `raft.log.tmp`, fsyncs it, renames it over
`raft.log` and fsyncs the directory. `meta` (term, vote) and `snapshot` are each
replaced atomically the same way.

Recovery order: load term and vote, then load the snapshot. If the snapshot is
newer than the log's base (a crash between saving the snapshot and compacting),
compact the log to it. Then give the snapshot to the applier and set
`commitIndex = lastApplied = snapshotIndex`. Later entries are re-applied once a
leader re-announces the commit point.

## Exactly-once and reads

Every client command carries `(clientId, seq)`, with one operation outstanding per
client. The session table, which is part of the replicated state and of every
snapshot, stores the last seq and its result per client:

* `seq == lastSeq`: a retry. Return the cached result and don't execute it again.
* `seq < lastSeq`: a stale duplicate arriving after the client moved on. Ignore it.

A retry can land in the log several times (`ReplicationTest.retriedWriteAppliesExactlyOnce`
proves it does), but it executes once. Session expiry is driven by log index, never
by wall-clock time, so every replica expires the same sessions at the same entry.

Reads go through the log by default. With `allowReadIndex`, they use ReadIndex,
which confirms leadership with a heartbeat round and skips the disk write.

## What is guaranteed

* **Linearizability** of get, put, delete, CAS and scan, as observed by clients,
  through crashes, partitions, message loss, duplication-free reordering and delay.
* **No loss of acknowledged writes** while a majority of nodes eventually recovers
  with its disk intact.
* **Availability** whenever a majority is up and connected. A minority partition
  cannot commit writes or serve ReadIndex reads. Its clients get NOT_LEADER or time
  out. In CAP terms this is CP.

## Which test checks what

| Property | Test |
|---|---|
| At most one leader per term | `SimCluster` listener on every run; `ElectionTest.neverTwoLeadersInOneTermUnderChaos` (500 seeds, 20% loss, crashes) |
| Leader within 1 s; re-election after the leader is partitioned off | `ElectionTest` (500 seeds each) |
| Same entry applied at each index on every node (state-machine safety) | `SimCluster` applier listener on every run |
| Committed prefixes identical (log matching) | `SimCluster.checkLogMatching` after each run |
| Replicas converge | `FuzzRun.checkConvergence` |
| Linearizability under faults | `LinearizabilityTest`, `./gradlew fuzz` (Porcupine) |
| No acknowledged write lost across crashes | `SnapshotAndCrashTest.killingNodesAtAnyMomentLosesNoAcknowledgedWrite`, `RealClusterTest` |
| Exactly-once retries | `ReplicationTest.retriedWriteAppliesExactlyOnce`, `KvStateMachineTest` |
| Torn-write / CRC recovery, truncation, compaction | `FileLogStoreTest` |
| Vote rules, stale terms, fast backup, no truncation by stale AE | `VoteRulesTest` |
| Log stays bounded; InstallSnapshot | `SnapshotAndCrashTest` |
| Figure 8 | `Figure8Test` (scripted) |
| Determinism (seed replay) | `SimNetworkTest.sameSeedReplaysExactlySameMessageOrder`, `ElectionTest.sameSeedSameElectionHistory` |

## The simulator

`SimScheduler` is a priority queue of events in virtual milliseconds, ordered by
`(time, insertion sequence)`. Every node's Raft loop and applier, the network,
the clients and the nemesis run as events on one thread. All randomness comes
from `Random`s derived from the seed. So a run is a pure function of its seed: a
failing seed replays exactly, event for event, under a debugger.

A crash kills the node's two actors, so their pending events vanish. It also
reverts `MemoryStorage` to its last synced image. A restart boots a fresh
`KvNode` on the same storage object.

Because nothing waits on real time, a 20-second, 5-node, 8-client fault run takes
about 5 ms of CPU. That is why 10,000 seeds (≈20 M client operations) run in under a
minute on a laptop.

## The checker

`checker/main.go` (Porcupine) models one key as `{exists, value}`:

* get must return the current state;
* put sets the value;
* delete must report whether the key existed;
* CAS must report whether the expected value (or absence) matched.

Operations that timed out are given a return time of +∞ and accept any output, so
they may take effect at any point after their call. Unanswered gets are dropped,
since they constrain nothing. The model partitions the history by key, which is
valid because linearizability is compositional (P-compositionality). That keeps
each search small: the general problem is NP-complete, but per-key histories of a
few hundred operations with bounded concurrency check in milliseconds.

## Interview questions

**1. Why Raft and not primary-backup?** Primary-backup needs an outside oracle to
decide who the primary is. Without one, a partition gives two primaries. Raft puts
that decision inside the protocol with majority quorums and terms. Any two
majorities intersect, so a new leader always meets at least one node holding every
committed entry, and the election restriction makes sure the winner has all of them.

**2. The leader crashes after a majority stores a write but before replying.** The
entry is on a majority, so any new leader has it: the vote restriction guarantees
that. The new leader's no-op commits it. The client times out or gets an error and
retries with the same `(clientId, seq)`. The session table recognizes the seq and
returns the cached result, so the write is not applied twice.

**3. Figure 8.** S1 (term 2) puts entry e at index 2 on S1 and S2, then crashes.
S5 wins term 3 with votes from S3 and S4 and writes its own entry at index 2, then
crashes. S1 wins term 4 and copies e to S3. Now e is on a majority, but if S1
commits it by counting and then crashes, S5 can win term 5: its last term 3 beats
the term 2 that S2 and S3 hold. S5 then overwrites index 2, and a committed entry
is lost. Counting replicas is safe only for entries of the leader's current term.
`Figure8Test` replays exactly this, and with `commitOldTermByCount` the harness sees
two different entries applied at the same index.

**4. Why term and vote must hit disk before replying.** Otherwise a node can vote for
A in term 5, crash, restart with no vote recorded, and vote for B in term 5. Two
leaders in one term breaks Election Safety, and Log Matching with it. The same goes
for log entries: a follower that acks before fsync can lose an entry the leader
counted, and then a "committed" write is gone. `skipFsync` shows this. The harness
catches it within ~10 seeds.

**5. Retries applied twice.** This is handled by the session table described above.
The `noDedupe` bug makes Porcupine fail on the first seed.

**6. Reads from leader memory.** A leader that has been partitioned away doesn't
know it was replaced, so it serves stale data. `staleLocalReads` is caught on seed 1.
ReadIndex costs one heartbeat round to a majority but no disk write. Leases skip even
that round, but they rely on bounded clock drift, which is a timing assumption Raft
otherwise avoids.

**7. Linearizability and the checker.** Every operation appears to take effect at one
instant between its call and its return. Porcupine searches for such an order
(Wing & Gong / Lowe's algorithm with memoization). That is exponential in the worst
case, but checking keys separately keeps each search small.

**8. Bottleneck.** On this machine it is fsync. A 128-byte `fdatasync` costs about
4.75 ms on btrfs over NVMe, and the three replicas share one filesystem, so their
fsyncs partly serialize. The Raft loop blocks during its own fsync. See README
§Benchmarks for the profile.

**9. CAP.** CP. A minority side cannot elect a leader or commit. Clients there get
NOT_LEADER or time out. ReadIndex reads also fail on a minority leader, because it
cannot complete a heartbeat round.

**10. Sharding.** Run one Raft group per key range, with a small replicated metadata
group that maps ranges to groups and moves split points. Use range partitioning, not
hashing, so that scans touch only the groups covering their range, and a hot range
can be split.

**11. Seed replay.** A failing run is a pure function of its seed, so
`./gradlew fuzz -Pstart=<seed> -Pseeds=1` replays it exactly. The trace file lists
every nemesis action and leader change, and the Porcupine HTML shows the
non-linearizable window.
