# raft-kv

A fault-tolerant replicated KV store built on Raft, verified with a
Jepsen-style linearizability checker rather than "I ran it and it looked
right."

## Why this exists

Most from-scratch Raft implementations stop once leader election and
replication "seem to work." The part that's actually hard — and the part
that matters — is proving it: recording every client operation's
real-time start/end, injecting faults (partitions, drops, crashes) while
they run, and running the resulting history through a linearizability
checker. If the KV store's behavior under fault isn't linearizable, the
checker catches it. That's the bar this project is built to.

## Build order (6 steps)

- [x] 1. Single-node log + KV store, no networking
- [x] 2. Leader election across simulated nodes
- [x] **3. Log replication under the Raft safety rules** — this commit
- [ ] 4. Fault injection — partitions, drops, leader crashes mid-write
- [ ] 5. Snapshotting / log compaction
- [ ] 6. Linearizability checker over recorded operation histories

## Step 1: what's here

- `src/command.h` — the `Command` type (Put/Delete/Noop) that flows
  through the log and gets applied to the state machine. Only mutating
  ops go through consensus; reads are served locally (documented tradeoff
  re: linearizable reads — see comments in `kv_store.h`).
- `src/log.h` / `src/log.cpp` — `RaftLog`: the replicated log data
  structure. Implements the AppendEntries consistency check
  (`MatchesPrev`, i.e. the prevLogIndex/prevLogTerm check from the paper)
  and the §5.3 conflict-resolution rule (truncate on term mismatch,
  append the leader's version). No consensus logic lives here — that's
  step 2/3's `RaftNode`, layered on top.
- `src/kv_store.h` / `src/kv_store.cpp` — `KVStore`: the state machine.
  `Apply()` enforces strict in-order, exactly-once application (throws
  otherwise) — that invariant is what makes replicas converge, and it's
  what the linearizability checker in step 6 will be validating
  end-to-end.
- `src/main.cpp` — a REPL (`put`/`get`/`del`/`log`/`quit`) to exercise the
  log + state machine directly before networking exists.
- `tests/` — 21 unit tests covering log append/truncate/conflict
  resolution, KV apply semantics, and out-of-order-apply rejection. Uses
  a ~80-line header-only harness (`mini_test.h`) instead of pulling in
  GoogleTest for a step-1 scaffold — swap it out if the suite outgrows it.

## Step 2: what's here

- `src/rpc.h` — `RequestVoteArgs/Reply` and `AppendEntriesArgs/Reply`, the
  two RPCs Raft consensus runs on (§5 of the paper). `AppendEntries` is
  the same RPC for both heartbeats (empty `entries`) and real
  replication — step 2 only ever sends the heartbeat form.
- `src/transport.h` — the `Transport` interface `RaftNode` talks to
  peers through. `SimNetwork` is the only implementation right now; the
  point of the interface is that a real socket-based transport could
  replace it later without `RaftNode` changing at all.
- `src/sim_network.h/.cpp` — `SimNetwork`: a deterministic, tick-driven,
  in-process network. Every RPC (request *and* reply, independently)
  gets a random delay from a seeded RNG and an independent chance of
  being dropped; nodes can be fully partitioned and healed. Nothing here
  touches wall-clock time or real threads — a whole election takes
  microseconds and is 100% reproducible from its seed. This is also the
  foundation step 4 (fault injection) builds on directly.
- `src/raft_node.h/.cpp` — `RaftNode`: the consensus state machine.
  Follower/Candidate/Leader transitions, randomized election timeouts
  (§5.2), the §5.4.1 "only vote for an up-to-date log" restriction, and
  the rule that a candidate steps down on hearing from a legitimate
  leader in its own term even without a higher term. `AppendEntries`
  handling runs the real §5.3 `prevLogIndex`/`prevLogTerm` consistency
  check already, but step 2 never sends non-empty `entries` — actually
  replicating and advancing commit index is step 3, and the TODOs in the
  code mark exactly where that plugs in.
- `src/election_demo.cpp` — a runnable, narrated demo: elects a leader
  in a healthy 5-node cluster, partitions the leader away and watches
  the majority elect a new one (while the old leader keeps believing
  it's still Leader — a real Raft property, not a bug, see below), then
  heals the partition and confirms the cluster reconverges to exactly
  one leader.
- `tests/test_raft_node.cpp` — 11 new tests: single/3/5-node election,
  a 25-seed sweep asserting elections always converge to exactly one
  leader despite randomized timeouts and possible split votes, heartbeat
  suppression of unnecessary re-election, higher-term step-down for both
  leaders and candidates, single-vote-per-term enforcement, stale-RPC
  rejection, and two partition scenarios (minority can't reach quorum;
  an isolated node's term inflates and forces a re-election on rejoin
  without the cluster ending up with zero or two leaders).

## Step 3: what's here

- `src/raft_node.h/.cpp` — extended with real replication on top of
  step 2's election:
  - **Per-peer `next_index_`/`match_index_`** (§5.3), reinitialized on
    every `BecomeLeader()`: `next_index_` starts optimistic
    (`LastIndex()+1`), `match_index_` starts at 0.
  - **`ReplicateTo(peer)`** always sends everything from `next_index_[peer]`
    onward — heartbeats (Tick-driven, empty `entries` once a peer is
    caught up) and real replication are the same code path, per the
    paper; there's no separate RPC type.
  - **§5.3 backoff on conflict**: a rejected `AppendEntries` reply
    carries the follower's real `LastIndex()` as `match_index`, so the
    leader jumps `next_index_` straight there and retries immediately,
    instead of decrementing by one and re-probing every index.
  - **Out-of-order reply protection**: a reply's "sent up to" index only
    moves `match_index_[peer]` forward, never backward — a slow, stale
    reply arriving after a newer one already advanced state can't roll
    it back.
  - **`AdvanceCommitIndex()`** (§5.3/§5.4.2): the leader takes the
    `QuorumSize()`-th largest value across its own `LastIndex()` and
    every peer's `match_index_`, and only commits it if that entry was
    authored in the leader's *own current term* — never by directly
    counting replicas of an earlier-term entry (the paper's Figure 8
    unsafe-commit scenario). This is why `BecomeLeader()` immediately
    appends and replicates a `Noop` entry: until something from the new
    term commits, the leader can't safely advance `commit_index_` past
    older entries at all, so waiting for the first real client write
    would stall commits unnecessarily.
  - **`ApplyCommitted()`**: applies newly committed entries to a
    `KVStore*` (nullable — election-only tests/call sites can omit it)
    in strict order, on both leaders and followers. Followers advance
    their own `commit_index_` from `leader_commit` inside
    `HandleAppendEntries`, capped at the "last new entry" *this specific
    RPC* proved they have — not `leader_commit` directly, since a
    stale/reordered RPC could otherwise claim entries the follower
    doesn't actually hold yet.
  - **`Submit(Command)`**: the client entry point. Leader-only (returns
    `nullopt` on a follower, mirroring the paper's "follower redirects
    to leader" guidance); appends to the local log at the current term
    and kicks off replication immediately rather than waiting for the
    next heartbeat tick.
- `src/election_demo.cpp` — extended with a step 3 section: submits
  `Put` commands through the elected leader and shows every node
  converging on the same `KVStore` state, then partitions a follower
  mid-write, submits another command while it's cut off, and shows it
  catching up to the missed entry once healed.
- `tests/test_raft_node.cpp` — 5 new tests: a submitted command
  replicates and commits on every node; a non-leader's `Submit()` is
  rejected; several commands in a row apply in strict order everywhere;
  a follower partitioned mid-write catches up correctly after healing
  (exercising the backoff path for real, not just the empty-heartbeat
  consistency check); and the election-time no-op itself gets committed
  without any client traffic.
- One existing step-2 test's assumption changed with reality: since a
  leader's log is never empty anymore (the no-op), a bogus higher-term
  `RequestVote` correctly still forces a term/role step-down but now
  correctly loses the vote itself on the §5.4.1 log check — the test
  was updated to assert both, rather than the outdated "empty log"
  expectation.

### A real Raft property worth calling out explicitly

If you partition the *leader* (rather than a follower) away from the
cluster, it keeps believing it's Leader for the entire time it's cut
off — nothing tells it otherwise, because "no messages arriving" isn't
distinguishable from "everyone's just quiet." The majority side
correctly elects a new leader without it. This is exactly why
production Raft-backed systems need a leader lease or read-index
mechanism to serve linearizable reads safely (already flagged as a known
gap in step 1's notes) — a naive implementation that trusts
`role_ == Leader` for read-serving can return stale data during a
partition. `election_demo.cpp` and
`ElectionSurvivesMinorityPartitionAndReconverges` /
`MinorityPartitionCannotElectALeader` exercise this on purpose rather
than testing around it.

## Building

With CMake:

```
mkdir build && cd build
cmake ..
cmake --build .
./tests            # run the unit tests
./kv_repl          # interactive single-node REPL
./election_demo    # watch a simulated election + partition/rejoin
```

Without CMake (what was used to verify this scaffold — this sandbox
doesn't have cmake, but `CMakeLists.txt` is correct for when you build
locally):

```
g++ -std=c++20 -Wall -Wextra -Isrc -o build/tests \
    src/log.cpp src/kv_store.cpp src/sim_network.cpp src/raft_node.cpp \
    tests/test_log.cpp tests/test_kv_store.cpp tests/test_raft_node.cpp tests/test_main.cpp
./build/tests

g++ -std=c++20 -Wall -Wextra -Isrc -o build/kv_repl \
    src/log.cpp src/kv_store.cpp src/main.cpp
./build/kv_repl

g++ -std=c++20 -Wall -Wextra -Isrc -o build/election_demo \
    src/log.cpp src/kv_store.cpp src/sim_network.cpp src/raft_node.cpp src/election_demo.cpp
./build/election_demo
```

## Design notes / known gaps (intentional at this stage)

- Local reads aren't linearized against concurrent writes on other
  replicas — every read goes straight to local `KVStore` state, with no
  read-index or leader-lease check. This was always going to be a gap
  until a dedicated step for it; step 3 makes the concrete risk sharper
  than step 2 did, since real writes now flow through the log: a stale
  partitioned leader (see above) would happily serve reads of its own
  frozen state as if they were current. Not fixed here on purpose —
  flagging it precisely is more useful than a partial fix disguised as
  a complete one.
- `Submit()` returns the index it assigned, not a "committed" signal —
  a caller that wants to know when its command is actually durable on a
  majority needs to poll `CommitIndex()` (or, in a real deployment,
  the RPC layer would block until commit). No blocking/future-based API
  yet; that's a natural fit for the client-facing layer once step 4/5
  exist to make "durable" mean something under real faults.
- `SimNetwork`'s partition model is whole-node isolation, not per-link.
  Real network partitions can split a cluster asymmetrically (A can
  reach B but not vice versa, or A-B is fine while A-C is cut) — step 4
  (fault injection) is the natural place to extend this if that
  asymmetry matters for the scenarios being tested.
- No persistence yet — the log and `commit_index_`/`voted_for_`/
  `current_term_` all live in memory only. A real deployment needs these
  persisted before replying to RPCs (§5: term, vote, and log entries
  must survive a crash) — deferred to step 5 alongside snapshotting,
  since compaction needs a stable on-disk format anyway and building
  persistence twice was avoided.
- `Command::Serialize`/`Deserialize` is still a placeholder
  length-prefixed format, not meant to be the final on-disk format.
