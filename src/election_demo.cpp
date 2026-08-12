// A small, visual demo of leader election (step 2) plus log replication
// (step 3) over a simulated network. Not a test — just something to run
// and watch to sanity-check the behavior end to end, including the
// partition/rejoin edge cases for both.
//
//   ./election_demo
//
#include <iostream>
#include <memory>
#include <vector>

#include "kv_store.h"
#include "log.h"
#include "raft_node.h"
#include "sim_network.h"

namespace {

void PrintState(uint64_t tick, const std::vector<std::unique_ptr<RaftNode>>& nodes) {
    std::cout << "t=" << tick << "  ";
    for (auto& n : nodes) {
        std::cout << "[" << n->Id() << " " << ToString(n->CurrentRole())
                   << " term=" << n->CurrentTerm() << "] ";
    }
    std::cout << "\n";
}

}  // namespace

int main() {
    constexpr int kNumNodes = 5;
    SimNetwork net(/*seed=*/2024);

    std::vector<std::unique_ptr<RaftLog>> logs;
    std::vector<std::unique_ptr<KVStore>> stores;
    std::vector<std::unique_ptr<RaftNode>> nodes;
    for (int i = 0; i < kNumNodes; ++i) {
        logs.push_back(std::make_unique<RaftLog>());
        stores.push_back(std::make_unique<KVStore>());
    }

    for (int i = 0; i < kNumNodes; ++i) {
        std::vector<NodeId> peers;
        for (int j = 0; j < kNumNodes; ++j) {
            if (j != i) peers.push_back(j);
        }
        nodes.push_back(
            std::make_unique<RaftNode>(i, peers, logs[static_cast<size_t>(i)].get(), &net,
                                        2024 + static_cast<uint64_t>(i) + 1,
                                        stores[static_cast<size_t>(i)].get()));
        net.RegisterNode(i, nodes.back().get());
    }

    std::cout << "=== 5-node cluster, no faults: watching for an election ===\n";
    Role last_role_of_0 = nodes[0]->CurrentRole();
    for (uint64_t t = 1; t <= 60; ++t) {
        net.Tick();
        if (nodes[0]->CurrentRole() != last_role_of_0) {
            PrintState(t, nodes);
            last_role_of_0 = nodes[0]->CurrentRole();
        }
    }

    NodeId leader_id = -1;
    for (auto& n : nodes) {
        if (n->CurrentRole() == Role::Leader) leader_id = n->Id();
    }
    std::cout << "Leader elected: node " << leader_id << " (term " << nodes[0]->CurrentTerm()
               << ")\n\n";

    std::cout << "=== Partitioning the leader away for 100 ticks ===\n";
    net.PartitionNode(leader_id);
    for (uint64_t t = 61; t <= 160; ++t) net.Tick();

    NodeId new_leader_id = -1;
    for (auto& n : nodes) {
        if (n->Id() != leader_id && n->CurrentRole() == Role::Leader) new_leader_id = n->Id();
    }
    std::cout << "Majority side elected a new leader: node " << new_leader_id << "\n";
    std::cout << "Old leader's own view of itself while partitioned: "
               << ToString(nodes[static_cast<size_t>(leader_id)]->CurrentRole()) << "\n\n";

    std::cout << "=== Healing the partition ===\n";
    net.HealPartition(leader_id);
    for (uint64_t t = 161; t <= 260; ++t) net.Tick();
    PrintState(260, nodes);

    int leader_count = 0;
    NodeId settled_leader = -1;
    for (auto& n : nodes) {
        if (n->CurrentRole() == Role::Leader) {
            ++leader_count;
            settled_leader = n->Id();
        }
    }
    std::cout << "Leaders after reconverging: " << leader_count << " (should be 1)\n\n";

    std::cout << "=== Step 3: submitting client commands through the leader ===\n";
    RaftNode* leader = nodes[static_cast<size_t>(settled_leader)].get();
    auto put1 = leader->Submit(Command::MakePut("alpha", "1"));
    auto put2 = leader->Submit(Command::MakePut("beta", "2"));
    std::cout << "Submitted PUT alpha=1 (index " << *put1 << "), PUT beta=2 (index " << *put2
               << ")\n";
    for (uint64_t t = 0; t < 30; ++t) net.Tick();

    bool all_applied = true;
    for (auto& n : nodes) {
        const KVStore* sm = n->StateMachine();
        auto a = sm->Get("alpha");
        auto b = sm->Get("beta");
        if (a != std::optional<std::string>("1") || b != std::optional<std::string>("2")) {
            all_applied = false;
        }
        std::cout << "  node " << n->Id() << ": commit_index=" << n->CommitIndex()
                   << " alpha=" << (a ? *a : "(nil)") << " beta=" << (b ? *b : "(nil)") << "\n";
    }
    std::cout << (all_applied ? "All nodes converged on the same state.\n"
                               : "Not yet converged (unexpected — investigate).\n")
               << "\n";

    std::cout << "=== Partitioning a follower, submitting more, then healing ===\n";
    NodeId isolated = (settled_leader == 0) ? 1 : 0;
    net.PartitionNode(isolated);
    auto put3 = leader->Submit(Command::MakePut("gamma", "3"));
    std::cout << "Submitted PUT gamma=3 (index " << *put3 << ") while node " << isolated
               << " is partitioned\n";
    for (uint64_t t = 0; t < 30; ++t) net.Tick();
    auto isolated_val = nodes[static_cast<size_t>(isolated)]->StateMachine()->Get("gamma");
    std::cout << "  isolated node " << isolated
               << " gamma=" << (isolated_val ? *isolated_val : "(nil)")
               << " (expected nil while cut off)\n";

    net.HealPartition(isolated);
    for (uint64_t t = 0; t < 50; ++t) net.Tick();
    auto healed_val = nodes[static_cast<size_t>(isolated)]->StateMachine()->Get("gamma");
    std::cout << "  after healing: node " << isolated
               << " gamma=" << (healed_val ? *healed_val : "(nil)") << " (expected 3)\n";

    return 0;
}
