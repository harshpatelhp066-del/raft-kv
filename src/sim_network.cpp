#include "sim_network.h"

#include "raft_node.h"

SimNetwork::SimNetwork(uint64_t seed) : rng_(seed) {}

void SimNetwork::RegisterNode(NodeId id, RaftNode* node) {
    nodes_[id] = node;
}

void SimNetwork::SetDelayRange(uint64_t min_delay, uint64_t max_delay) {
    min_delay_ = min_delay;
    max_delay_ = max_delay;
}

void SimNetwork::SetDropProbability(double p) {
    drop_probability_ = p;
}

void SimNetwork::PartitionNode(NodeId id) {
    partitioned_.insert(id);
}

void SimNetwork::HealPartition(NodeId id) {
    partitioned_.erase(id);
}

uint64_t SimNetwork::RandomDelay() {
    std::uniform_int_distribution<uint64_t> dist(min_delay_, max_delay_);
    return dist(rng_);
}

bool SimNetwork::ShouldDrop() {
    if (drop_probability_ <= 0.0) return false;
    std::uniform_real_distribution<double> dist(0.0, 1.0);
    return dist(rng_) < drop_probability_;
}

void SimNetwork::Schedule(uint64_t delay, std::function<void()> fn) {
    events_.emplace(now_ + delay, std::move(fn));
}

void SimNetwork::SendRequestVote(NodeId from, NodeId to, RequestVoteArgs args,
                                  std::function<void(bool, RequestVoteReply)> on_reply) {
    // Partition or random drop on the *outbound* leg: the request never
    // arrives, so the caller eventually just gets "no reply" (ok=false)
    // — never called back at all, exactly like a real timeout. We model
    // that by simply not scheduling anything further for a dropped send.
    if (IsPartitioned(from) || IsPartitioned(to) || ShouldDrop()) {
        return;
    }
    Schedule(RandomDelay(), [this, from, to, args, on_reply]() {
        auto it = nodes_.find(to);
        if (it == nodes_.end()) return;  // unknown peer, drop
        RequestVoteReply reply = it->second->HandleRequestVote(args);

        // Reply leg: can independently be partitioned/dropped too.
        if (IsPartitioned(from) || IsPartitioned(to) || ShouldDrop()) {
            return;
        }
        Schedule(RandomDelay(), [on_reply, reply]() { on_reply(true, reply); });
    });
}

void SimNetwork::SendAppendEntries(NodeId from, NodeId to, AppendEntriesArgs args,
                                    std::function<void(bool, AppendEntriesReply)> on_reply) {
    if (IsPartitioned(from) || IsPartitioned(to) || ShouldDrop()) {
        return;
    }
    Schedule(RandomDelay(), [this, from, to, args, on_reply]() {
        auto it = nodes_.find(to);
        if (it == nodes_.end()) return;
        AppendEntriesReply reply = it->second->HandleAppendEntries(args);

        if (IsPartitioned(from) || IsPartitioned(to) || ShouldDrop()) {
            return;
        }
        Schedule(RandomDelay(), [on_reply, reply]() { on_reply(true, reply); });
    });
}

void SimNetwork::Tick() {
    ++now_;

    // Deliver everything scheduled for exactly this tick. New events
    // scheduled as a side effect (e.g. a request delivered this tick
    // scheduling its reply for a later tick) land in events_ safely
    // since we only touch the [begin, now_] range each call.
    auto range_end = events_.upper_bound(now_);
    for (auto it = events_.begin(); it != range_end;) {
        auto fn = std::move(it->second);
        it = events_.erase(it);
        fn();
    }

    // Partitioned nodes still get ticked: a real machine's local clock
    // doesn't stop just because its network cable is cut. This is what
    // produces the classic "disruptive rejoining server" scenario (Raft
    // paper §6 / Ongaro's thesis §9.6): an isolated node's election
    // timeout keeps firing with no peers to hear it, so it becomes a
    // candidate over and over, bumping current_term_ each time with
    // nothing to stop it. When the partition heals, that inflated term
    // is higher than the real leader's — so on rejoining, the isolated
    // node's RequestVote (or the leader's next AppendEntries revealing
    // the mismatch) forces a re-election even though the old leader was
    // perfectly healthy. Step 2's tests exercise this on purpose (see
    // ElectionSurvivesMinorityPartitionAndReconverges) rather than
    // pretending it doesn't happen.
    for (auto& [id, node] : nodes_) {
        node->Tick();
    }
}

void SimNetwork::Run(uint64_t ticks) {
    for (uint64_t i = 0; i < ticks; ++i) Tick();
}
