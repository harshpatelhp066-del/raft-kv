#pragma once

#include <cstdint>
#include <vector>

#include "log.h"

// NodeId identifies a Raft peer within a cluster. Just an int for the
// simulated network (step 2/4); a real transport (not built here) would
// map these to host:port or similar.
using NodeId = int;

// RequestVote RPC (Raft paper §5.2). Sent by candidates during an
// election to ask for a peer's vote.
struct RequestVoteArgs {
    Term term;
    NodeId candidate_id;
    Index last_log_index;
    Term last_log_term;
};

struct RequestVoteReply {
    Term term;
    bool vote_granted;
};

// AppendEntries RPC (Raft paper §5.3). Used both as the replication RPC
// (entries non-empty) and as the heartbeat (entries empty) — same RPC,
// per the paper. Step 2 only ever sends heartbeats; step 3 wires up
// entries + leader_commit for real replication.
struct AppendEntriesArgs {
    Term term;
    NodeId leader_id;
    Index prev_log_index;
    Term prev_log_term;
    std::vector<LogEntry> entries;  // empty == heartbeat
    Index leader_commit;
};

struct AppendEntriesReply {
    Term term;
    bool success;
    // Index of the last entry this follower's log agrees with the leader
    // on, after processing this RPC. Not yet used for anything (that's
    // step 3's job, for fast log backtracking on conflict) but the field
    // needs to exist on the reply now so the RPC shape doesn't change
    // between steps.
    Index match_index;
};
