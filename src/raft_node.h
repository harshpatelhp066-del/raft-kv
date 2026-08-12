#pragma once

#include <cstdint>
#include <optional>
#include <random>
#include <set>
#include <unordered_map>
#include <vector>

#include "kv_store.h"
#include "log.h"
#include "rpc.h"
#include "transport.h"

enum class Role { Follower, Candidate, Leader };

inline const char* ToString(Role role) {
    switch (role) {
        case Role::Follower: return "Follower";
        case Role::Candidate: return "Candidate";
        case Role::Leader: return "Leader";
    }
    return "?";
}

// RaftNode owns the consensus state machine described in Raft §5: current
// term, vote bookkeeping, and the Follower/Candidate/Leader role
// transitions, all driven by randomized election timeouts (§5.2) to make
// split votes rare and elections fast.
//
// Step 3 scope: real log replication on top of step 2's election. A
// leader now tracks per-peer next_index_/match_index_ (§5.3), replicates
// entries (falling back and retrying on a prevLogIndex/prevLogTerm
// mismatch), advances commit_index_ once an entry is stored on a
// majority AND was authored in the leader's current term (the §5.4.2
// restriction — a leader never commits by counting replicas of an
// earlier-term entry directly), and applies newly committed entries to
// the KVStore state machine in order on every node, leader and follower
// alike.
//
// RaftNode never sleeps and never touches wall-clock time — Tick() is
// called once per simulated tick by whatever drives it (SimNetwork in
// tests, eventually a real timer wheel), which is what makes elections
// here deterministic and fast under test.
class RaftNode {
public:
    RaftNode(NodeId id, std::vector<NodeId> peers, RaftLog* log, Transport* transport,
              uint64_t seed, KVStore* state_machine = nullptr);

    // Advances this node's internal clock by one tick. Followers/candidates
    // count toward their election timeout; leaders count toward their next
    // heartbeat. This is the only entry point driven by "time" — everything
    // else here is a reaction to an RPC.
    void Tick();

    // RPC handlers — called by the transport when a message is delivered
    // to this node. Synchronous: return the reply directly, exactly like
    // the paper's RPC handler pseudocode (§5, Figure 2).
    RequestVoteReply HandleRequestVote(const RequestVoteArgs& args);
    AppendEntriesReply HandleAppendEntries(const AppendEntriesArgs& args);

    // Client entry point: leader-only. Appends `command` to the local
    // log at the current term and kicks off replication immediately
    // (rather than waiting for the next heartbeat tick), returning the
    // index it was assigned so a caller can poll for commit. Returns
    // nullopt if this node isn't currently the leader — Raft clients are
    // expected to retry against whichever node the cluster reports as
    // leader (§5.1: "If a client contacts a follower, the follower
    // redirects it to the leader").
    std::optional<Index> Submit(Command command);

    Index CommitIndex() const { return commit_index_; }
    const KVStore* StateMachine() const { return state_machine_; }

    NodeId Id() const { return id_; }
    Role CurrentRole() const { return role_; }
    Term CurrentTerm() const { return current_term_; }
    std::optional<NodeId> KnownLeader() const { return current_leader_; }
    std::optional<NodeId> VotedFor() const { return voted_for_; }

    // Election timeout bounds, in ticks. Exposed so tests/demos can pick
    // sensible SimNetwork delay ranges relative to them (delays should be
    // well under the minimum timeout, or elections never converge).
    static constexpr uint64_t kMinElectionTimeout = 10;
    static constexpr uint64_t kMaxElectionTimeout = 20;
    static constexpr uint64_t kHeartbeatInterval = 3;

private:
    void BecomeFollower(Term new_term);
    void BecomeCandidate();
    void BecomeLeader();
    void StartElection();
    void ResetElectionTimer();

    // Replication (step 3). ReplicateToAll fires one ReplicateTo per
    // peer; used both for heartbeats (Tick, entries end up empty because
    // next_index_ has caught up) and for real replication right after
    // Submit(). ReplicateTo always sends everything from next_index_[peer]
    // onward, so "heartbeat" and "replicate" are the same code path, per
    // the paper — there's no separate RPC type.
    void ReplicateToAll();
    void ReplicateTo(NodeId peer);

    // Recomputes commit_index_ from the current match_index_ set (§5.3/
    // §5.4.2: majority-replicated AND current-term), then applies any
    // newly committed entries to the state machine in order.
    void AdvanceCommitIndex();
    void ApplyCommitted();

    // Majority accounting: peers_.size() + 1 (this node) total; a quorum
    // is strictly more than half.
    size_t QuorumSize() const { return (peers_.size() + 1) / 2 + 1; }

    NodeId id_;
    std::vector<NodeId> peers_;
    RaftLog* log_;
    Transport* transport_;
    std::mt19937_64 rng_;  // seeded per-node so retries/backoff are reproducible
    KVStore* state_machine_;  // may be null (e.g. election-only tests/demo)

    Role role_ = Role::Follower;
    Term current_term_ = 0;
    std::optional<NodeId> voted_for_;
    std::optional<NodeId> current_leader_;
    Index commit_index_ = 0;

    uint64_t election_elapsed_ = 0;
    uint64_t election_timeout_ = kMinElectionTimeout;
    uint64_t heartbeat_elapsed_ = 0;

    // Only meaningful while role_ == Candidate: which peers have granted
    // a vote in the current term's election, including self.
    std::set<NodeId> votes_received_;

    // Only meaningful while role_ == Leader (§5.3). next_index_[p]: index
    // of the next log entry to send to peer p (optimistically initialized
    // to LastIndex()+1 on becoming leader, backed off on conflict).
    // match_index_[p]: highest index known replicated on peer p (0 until
    // proven otherwise).
    std::unordered_map<NodeId, Index> next_index_;
    std::unordered_map<NodeId, Index> match_index_;
};
