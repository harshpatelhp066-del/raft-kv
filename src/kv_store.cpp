#include "kv_store.h"

#include <stdexcept>

void KVStore::Apply(const LogEntry& entry) {
    std::lock_guard<std::mutex> lock(mu_);

    if (entry.index != last_applied_ + 1) {
        throw std::logic_error(
            "KVStore::Apply: out-of-order apply (expected index " +
            std::to_string(last_applied_ + 1) + ", got " +
            std::to_string(entry.index) + ")");
    }

    switch (entry.command.type) {
        case CommandType::Put:
            data_[entry.command.key] = entry.command.value;
            break;
        case CommandType::Delete:
            data_.erase(entry.command.key);
            break;
        case CommandType::Noop:
            // No-op entries exist only to let a new leader commit entries
            // from prior terms (Raft §5.4.2); nothing to apply to state.
            break;
    }

    last_applied_ = entry.index;
}

std::optional<std::string> KVStore::Get(const std::string& key) const {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = data_.find(key);
    if (it == data_.end()) return std::nullopt;
    return it->second;
}

size_t KVStore::NumKeys() const {
    std::lock_guard<std::mutex> lock(mu_);
    return data_.size();
}
