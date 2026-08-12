#pragma once

#include <functional>

#include "rpc.h"

// RaftNode talks to peers only through this interface. SimNetwork (step
// 2/4) implements it with an in-process, seeded, delay/drop/partition
// -capable simulation. A real deployment would implement it with sockets
// + serialization instead — RaftNode itself doesn't know or care.
//
// The `ok` bool on each callback mirrors real RPC semantics: a call can
// fail to complete (dropped message, partitioned peer, timeout) without
// throwing, and RaftNode has to treat "no reply" as "unknown outcome,"
// never as "vote denied" or similar — that distinction matters for
// correctness (see RaftNode::StartElection).
class Transport {
public:
    virtual ~Transport() = default;

    virtual void SendRequestVote(
        NodeId from, NodeId to, RequestVoteArgs args,
        std::function<void(bool ok, RequestVoteReply)> on_reply) = 0;

    virtual void SendAppendEntries(
        NodeId from, NodeId to, AppendEntriesArgs args,
        std::function<void(bool ok, AppendEntriesReply)> on_reply) = 0;
};
