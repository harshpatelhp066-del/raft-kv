#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <random>
#include <set>
#include <unordered_map>

#include "rpc.h"
#include "transport.h"

class RaftNode;

// SimNetwork is a deterministic, tick-driven, in-process network. It
// exists so Raft's election and replication logic can be tested against
// realistic message loss/latency/partitions WITHOUT real sockets, real
// threads, or real time — which means every run is reproducible from a
// seed, and a whole election takes microseconds instead of hundreds of
// real milliseconds.
//
// Model:
//   - Time is a monotonically increasing tick counter, not wall clock.
//     Tick() advances time by one and delivers any messages scheduled
//     for that tick, then drives every registered node's own Tick().
//   - Every RPC (request AND reply) incurs an independent random delay
//     in [min_delay, max_delay] ticks, and an independent chance of
//     being dropped (drop_probability). This means a request can succeed
//     but its reply gets lost — a real and important failure mode RaftNode
//     has to handle (it must not distinguish "no reply" from "no").
//   - PartitionNode(id) isolates a node completely: messages to or from
//     it are dropped as if the network link were physically cut, until
//     HealPartition(id) is called. This is step 4's primary tool
//     (fault injection), but the machinery lives here because election
//     under partition is exactly the scenario step 2's tests need too.
//
// Everything here is single-threaded and synchronous by design — nodes'
// RPC handlers are called directly during Tick(), no locking needed.
class SimNetwork : public Transport {
public:
    explicit SimNetwork(uint64_t seed);

    // Registers a node so it can receive RPCs and gets its Tick() driven
    // by SimNetwork::Tick(). Does not take ownership.
    void RegisterNode(NodeId id, RaftNode* node);

    // Transport interface — called by RaftNode to send RPCs.
    void SendRequestVote(NodeId from, NodeId to, RequestVoteArgs args,
                         std::function<void(bool, RequestVoteReply)> on_reply) override;
    void SendAppendEntries(NodeId from, NodeId to, AppendEntriesArgs args,
                           std::function<void(bool, AppendEntriesReply)> on_reply) override;

    // Advances simulated time by one tick: delivers everything scheduled
    // for the new "now", then calls Tick() on every registered node.
    void Tick();

    // Runs `ticks` calls to Tick() in a row. Convenience for tests/demos.
    void Run(uint64_t ticks);

    uint64_t Now() const { return now_; }

    // --- Fault injection controls (used lightly in step 2 tests,
    //     more heavily in step 4) ---

    // Isolates a node: no message to or from it will be delivered until
    // healed. Existing in-flight messages involving it are dropped when
    // their delivery tick arrives, not retroactively.
    void PartitionNode(NodeId id);
    void HealPartition(NodeId id);
    bool IsPartitioned(NodeId id) const { return partitioned_.count(id) > 0; }

    void SetDelayRange(uint64_t min_delay, uint64_t max_delay);
    void SetDropProbability(double p);  // [0.0, 1.0]

private:
    uint64_t RandomDelay();
    bool ShouldDrop();

    // Schedules `fn` to run at tick `now_ + delay`.
    void Schedule(uint64_t delay, std::function<void()> fn);

    uint64_t now_ = 0;
    std::mt19937_64 rng_;
    uint64_t min_delay_ = 1;
    uint64_t max_delay_ = 3;
    double drop_probability_ = 0.0;

    std::unordered_map<NodeId, RaftNode*> nodes_;
    std::set<NodeId> partitioned_;

    // Delivery-tick -> pending event. multimap keeps events ordered by
    // tick and lets several land on the same tick.
    std::multimap<uint64_t, std::function<void()>> events_;
};
