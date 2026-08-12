#pragma once

#include <vector>
#include <optional>
#include <cstdint>

#include "command.h"

using Term = uint64_t;
using Index = uint64_t;  // 1-indexed, per the Raft paper. Index 0 means "no entry".

struct LogEntry {
    Term term;
    Index index;
    Command command;
};

// RaftLog is the replicated log itself — no networking, no consensus logic,
// just the data structure and the invariants Raft depends on:
//   - entries are contiguous and 1-indexed
//   - term is monotonically non-decreasing across the log
//   - once an entry is committed, everything up to it is immutable
//
// This class intentionally does NOT know about leadership, elections, or
// RPCs. Step 2/3 (leader election, replication) build a RaftNode on top of
// this that owns the consensus state machine and calls into this log.
//
// Persistence: entries live in memory for now (step 1). Step 5 adds
// snapshotting/log compaction, at which point this gets an on-disk backing
// store and a `first_index` offset so compacted entries can be dropped.
class RaftLog {
public:
    RaftLog() = default;

    // Returns the index of the last entry, or 0 if the log is empty
    // (or everything has been compacted away — see LastSnapshotIndex).
    Index LastIndex() const;

    // Returns the term of the last entry, or 0 if the log is empty.
    Term LastTerm() const;

    // Term at a given index. Returns 0 if index is 0 or out of range.
    Term TermAt(Index index) const;

    // Fetch a single entry. Throws std::out_of_range if index is invalid
    // or has been compacted away.
    const LogEntry& EntryAt(Index index) const;

    // Appends a new entry authored at the given term, returns its index.
    // Used by the leader when a client submits a command.
    Index AppendNew(Term term, Command command);

    // Used by followers applying AppendEntries RPCs: overwrites the log
    // starting at `entries.front().index` with the given entries,
    // truncating any conflicting suffix first per the Raft safety rule
    // (§5.3): "If an existing entry conflicts with a new one (same index
    // but different terms), delete the existing entry and all that follow."
    void AppendEntriesFrom(const std::vector<LogEntry>& entries);

    // The consistency check from AppendEntries RPC (§5.3): does this log
    // contain an entry at prevLogIndex whose term matches prevLogTerm?
    // prevLogIndex == 0 trivially matches (start of log).
    bool MatchesPrev(Index prev_log_index, Term prev_log_term) const;

    // Entries strictly after `after_index`, up to and including the end
    // of the log. Used by the leader to build AppendEntries RPCs.
    std::vector<LogEntry> EntriesAfter(Index after_index) const;

    // Removes all entries with index > index. Used for conflict resolution.
    void TruncateAfter(Index index);

    size_t Size() const { return entries_.size(); }
    bool Empty() const { return entries_.empty(); }

private:
    // entries_[i] corresponds to log index (i + 1) for now, since we don't
    // yet support compaction (that offset math arrives with snapshotting).
    std::vector<LogEntry> entries_;
};
