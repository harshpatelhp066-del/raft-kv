#include "raft_node.h"

#include <algorithm>
#include <functional>

RaftNode::RaftNode(NodeId id, std::vector<NodeId> peers, RaftLog* log, Transport* transport,
                    uint64_t seed, KVStore* state_machine)
    : id_(id),
      peers_(std::move(peers)),
      log_(log),
      transport_(transport),
      rng_(seed),
      state_machine_(state_machine) {
    ResetElectionTimer();
}

void RaftNode::ResetElectionTimer() {
    election_elapsed_ = 0;
    std::uniform_int_distribution<uint64_t> dist(kMinElectionTimeout, kMaxElectionTimeout);
    election_timeout_ = dist(rng_);
}

void RaftNode::Tick() {
    if (role_ == Role::Leader) {
        ++heartbeat_elapsed_;
        if (heartbeat_elapsed_ >= kHeartbeatInterval) {
            heartbeat_elapsed_ = 0;
            ReplicateToAll();
        }
        return;
    }

    ++election_elapsed_;
    if (election_elapsed_ >= election_timeout_) {
        StartElection();
    }
}

void RaftNode::BecomeFollower(Term new_term) {
    role_ = Role::Follower;
    if (new_term > current_term_) {
        current_term_ = new_term;
        voted_for_.reset();
        current_leader_.reset();
    }
    votes_received_.clear();
    ResetElectionTimer();
}

void RaftNode::BecomeCandidate() {
    role_ = Role::Candidate;
    ++current_term_;
    voted_for_ = id_;
    current_leader_.reset();
    votes_received_ = {id_};
    ResetElectionTimer();
}

void RaftNode::BecomeLeader() {
    role_ = Role::Leader;
    current_leader_ = id_;
    heartbeat_elapsed_ = kHeartbeatInterval;  // send the first heartbeat on the very next Tick
    votes_received_.clear();

    // §5.3: reinitialize per-peer replication state after every election.
    // next_index_ starts optimistic (right after our own last entry);
    // match_index_ starts at 0 (proven nothing yet). Both are corrected
    // by real replies as soon as they arrive.
    Index last = log_->LastIndex();
    next_index_.clear();
    match_index_.clear();
    for (NodeId peer : peers_) {
        next_index_[peer] = last + 1;
        match_index_[peer] = 0;
    }

    // §5.4.2: commit a no-op in the new term immediately. Until the
    // leader has committed at least one entry from its own term, it
    // can't safely advance commit_index_ past entries from prior terms
    // (see AdvanceCommitIndex) — so the paper recommends appending a
    // no-op right away rather than waiting for the first real client
    // command.
    log_->AppendNew(current_term_, Command::MakeNoop());
    ReplicateToAll();
    // Single-node cluster: nothing to replicate to, but the entry we
    // just appended is already on a "majority" (ourselves), so commit it
    // right away rather than waiting for a reply that will never come.
    AdvanceCommitIndex();
}

void RaftNode::StartElection() {
    BecomeCandidate();

    // Single-node cluster: we ARE the majority. Common in tests, and a
    // real (if degenerate) deployment shape.
    if (votes_received_.size() >= QuorumSize()) {
        BecomeLeader();
        return;
    }

    RequestVoteArgs args{current_term_, id_, log_->LastIndex(), log_->LastTerm()};
    Term term_at_send = current_term_;

    for (NodeId peer : peers_) {
        transport_->SendRequestVote(id_, peer, args,
            [this, peer, term_at_send](bool ok, RequestVoteReply reply) {
                if (!ok) return;  // dropped/timed out — not a "no", just unknown

                if (reply.term > current_term_) {
                    BecomeFollower(reply.term);
                    return;
                }
                // Stale reply: we've moved on to a new term or are no
                // longer a candidate (e.g. already became leader/follower
                // since sending). Ignore rather than let it corrupt
                // current state — this is exactly the kind of
                // reordering/late-delivery bug that's easy to miss
                // without a simulated network reordering messages.
                if (role_ != Role::Candidate || current_term_ != term_at_send) return;

                if (reply.vote_granted) {
                    votes_received_.insert(peer);
                    if (votes_received_.size() >= QuorumSize()) {
                        BecomeLeader();
                    }
                }
            });
    }
}

void RaftNode::ReplicateToAll() {
    for (NodeId peer : peers_) ReplicateTo(peer);
}

void RaftNode::ReplicateTo(NodeId peer) {
    Index next = next_index_[peer];
    Index prev_log_index = next - 1;
    Term prev_log_term = log_->TermAt(prev_log_index);

    AppendEntriesArgs args{
        current_term_, id_, prev_log_index, prev_log_term,
        log_->EntriesAfter(prev_log_index), commit_index_
    };
    Term term_at_send = current_term_;

    transport_->SendAppendEntries(id_, peer, args,
        [this, peer, term_at_send, sent_up_to = args.entries.empty()
                                        ? prev_log_index
                                        : args.entries.back().index](bool ok, AppendEntriesReply reply) {
            if (!ok) return;  // dropped/timed out — leave next_index_ alone, retry next tick

            if (reply.term > current_term_) {
                BecomeFollower(reply.term);
                return;
            }
            // Stale reply from a term/role we've since moved past.
            if (role_ != Role::Leader || current_term_ != term_at_send) return;

            if (reply.success) {
                // Only advance if this reply is at least as new as what
                // we already believe — replies can arrive out of order
                // on a simulated (or real) network, and an older
                // in-flight reply must not roll back state a newer one
                // already advanced.
                if (sent_up_to > match_index_[peer]) match_index_[peer] = sent_up_to;
                next_index_[peer] = match_index_[peer] + 1;
                AdvanceCommitIndex();
            } else {
                // §5.3 fast-ish backoff: the follower told us exactly
                // how far its log agrees (reply.match_index), so jump
                // next_index_ there instead of decrementing by one and
                // re-probing every single index.
                next_index_[peer] = std::min(next_index_[peer], reply.match_index + 1);
                if (next_index_[peer] == 0) next_index_[peer] = 1;
                ReplicateTo(peer);  // retry immediately with the backed-off index
            }
        });
}

void RaftNode::AdvanceCommitIndex() {
    if (role_ != Role::Leader) return;

    // Gather match indices: every peer's, plus our own (trivially
    // LastIndex(), since the leader's own log is authoritative).
    std::vector<Index> matches;
    matches.reserve(peers_.size() + 1);
    matches.push_back(log_->LastIndex());
    for (NodeId peer : peers_) matches.push_back(match_index_[peer]);

    // The largest N replicated on a quorum is the QuorumSize()-th
    // largest value in `matches` (1-indexed from the top).
    std::sort(matches.begin(), matches.end(), std::greater<>());
    Index candidate = matches[QuorumSize() - 1];

    // §5.4.2: a leader may only conclude an entry is committed by
    // counting replicas if that entry was authored in its OWN current
    // term. Committing an earlier-term entry just because it's on a
    // majority is unsafe (the paper's Figure 8 scenario) — it can only
    // be committed as a side effect of committing a later entry from the
    // current term that happens to cover it, which is exactly what this
    // "candidate > commit_index_ AND TermAt(candidate) == current_term_"
    // check, plus the monotonic commit_index_ advance, gives us.
    if (candidate > commit_index_ && log_->TermAt(candidate) == current_term_) {
        commit_index_ = candidate;
        ApplyCommitted();
    }
}

void RaftNode::ApplyCommitted() {
    if (state_machine_ == nullptr) return;
    while (state_machine_->LastApplied() < commit_index_) {
        state_machine_->Apply(log_->EntryAt(state_machine_->LastApplied() + 1));
    }
}

std::optional<Index> RaftNode::Submit(Command command) {
    if (role_ != Role::Leader) return std::nullopt;
    Index idx = log_->AppendNew(current_term_, std::move(command));
    ReplicateToAll();
    return idx;
}

RequestVoteReply RaftNode::HandleRequestVote(const RequestVoteArgs& args) {
    if (args.term < current_term_) {
        return {current_term_, false};
    }
    if (args.term > current_term_) {
        BecomeFollower(args.term);
    }

    // §5.4.1 election restriction: only vote for a candidate whose log
    // is at least as up-to-date as ours (compare last term, then index).
    bool candidate_log_ok =
        (args.last_log_term > log_->LastTerm()) ||
        (args.last_log_term == log_->LastTerm() && args.last_log_index >= log_->LastIndex());

    bool can_vote = !voted_for_.has_value() || voted_for_ == args.candidate_id;

    if (can_vote && candidate_log_ok) {
        voted_for_ = args.candidate_id;
        ResetElectionTimer();  // granting a vote counts as "heard from the cluster"
        return {current_term_, true};
    }
    return {current_term_, false};
}

AppendEntriesReply RaftNode::HandleAppendEntries(const AppendEntriesArgs& args) {
    if (args.term < current_term_) {
        return {current_term_, false, log_->LastIndex()};
    }
    if (args.term > current_term_) {
        BecomeFollower(args.term);
    } else if (role_ == Role::Candidate) {
        // §5.2: a candidate that hears from a legitimate leader in the
        // SAME term steps down immediately, even without a higher term.
        BecomeFollower(args.term);
    }

    current_leader_ = args.leader_id;
    ResetElectionTimer();

    bool prev_ok = log_->MatchesPrev(args.prev_log_index, args.prev_log_term);
    if (!prev_ok) {
        // Reply with our actual last index so the leader's backoff
        // (see ReplicateTo) can jump straight past the disagreement
        // instead of retrying one index at a time.
        return {current_term_, false, log_->LastIndex()};
    }

    if (!args.entries.empty()) {
        log_->AppendEntriesFrom(args.entries);
    }

    // "Last new entry" per §5.3: whichever is smaller of (a) what the
    // leader just sent us up through, and (b) leader_commit — this
    // follower may already have entries beyond what this particular RPC
    // covered (a stale/reordered retransmission), so leader_commit alone
    // isn't safe to apply past what THIS message proves we have.
    Index last_new_index = args.entries.empty() ? args.prev_log_index : args.entries.back().index;
    if (args.leader_commit > commit_index_) {
        commit_index_ = std::min(args.leader_commit, last_new_index);
        ApplyCommitted();
    }

    return {current_term_, true, log_->LastIndex()};
}
