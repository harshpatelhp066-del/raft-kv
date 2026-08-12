#include "log.h"

#include <stdexcept>

Index RaftLog::LastIndex() const {
    if (entries_.empty()) return 0;
    return entries_.back().index;
}

Term RaftLog::LastTerm() const {
    if (entries_.empty()) return 0;
    return entries_.back().term;
}

Term RaftLog::TermAt(Index index) const {
    if (index == 0 || index > entries_.size()) return 0;
    return entries_[index - 1].term;
}

const LogEntry& RaftLog::EntryAt(Index index) const {
    if (index == 0 || index > entries_.size()) {
        throw std::out_of_range("RaftLog::EntryAt: index out of range");
    }
    return entries_[index - 1];
}

Index RaftLog::AppendNew(Term term, Command command) {
    Index new_index = LastIndex() + 1;
    entries_.push_back(LogEntry{term, new_index, std::move(command)});
    return new_index;
}

void RaftLog::AppendEntriesFrom(const std::vector<LogEntry>& entries) {
    if (entries.empty()) return;

    for (const LogEntry& incoming : entries) {
        if (incoming.index <= entries_.size()) {
            // Overlaps existing log. Check for a conflict (§5.3).
            if (entries_[incoming.index - 1].term != incoming.term) {
                // Conflict: truncate this entry and everything after it,
                // then fall through to append.
                entries_.resize(incoming.index - 1);
                entries_.push_back(incoming);
            }
            // else: identical entry already present, nothing to do.
        } else {
            entries_.push_back(incoming);
        }
    }
}

bool RaftLog::MatchesPrev(Index prev_log_index, Term prev_log_term) const {
    if (prev_log_index == 0) return true;
    return TermAt(prev_log_index) == prev_log_term;
}

std::vector<LogEntry> RaftLog::EntriesAfter(Index after_index) const {
    std::vector<LogEntry> result;
    if (after_index >= entries_.size()) return result;
    result.assign(entries_.begin() + static_cast<long>(after_index), entries_.end());
    return result;
}

void RaftLog::TruncateAfter(Index index) {
    if (index >= entries_.size()) return;
    entries_.resize(index);
}
