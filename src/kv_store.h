#pragma once

#include <string>
#include <unordered_map>
#include <optional>
#include <mutex>

#include "command.h"
#include "log.h"

// KVStore is the replicated state machine. It only ever changes via
// Apply(), which is meant to be called with entries in strict log-index
// order, once and only once each, after they've been committed by Raft.
// That "apply committed entries in order, exactly once" contract is what
// makes replicas converge to the same state — it's the core guarantee
// the linearizability checker (step 6) will be verifying end-to-end.
//
// Reads (Get) do NOT go through Apply/the log — they read current
// in-memory state directly. That's fine for a single node; once
// replication exists, serving a truly linearizable read means either
// routing reads through the log too, or using a read-index/lease
// mechanism (deferred to a later step, noted in the README).
class KVStore {
public:
    KVStore() = default;

    // Applies a single committed command. Must be called with indices in
    // strictly increasing order starting at 1; throws otherwise, since an
    // out-of-order or repeated apply would silently corrupt the state
    // machine's consistency with the log.
    void Apply(const LogEntry& entry);

    // Local read. Not linearized against in-flight writes on other nodes.
    std::optional<std::string> Get(const std::string& key) const;

    // Index of the last entry applied to this state machine. Used to know
    // where to resume after a restart, and to decide which committed
    // entries still need applying.
    Index LastApplied() const { return last_applied_; }

    size_t NumKeys() const;

private:
    mutable std::mutex mu_;
    std::unordered_map<std::string, std::string> data_;
    Index last_applied_ = 0;
};
