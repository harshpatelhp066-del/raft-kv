#include "mini_test.h"
#include "../src/log.h"

TEST(EmptyLogHasZeroLastIndexAndTerm) {
    RaftLog log;
    EXPECT_EQ(log.LastIndex(), 0u);
    EXPECT_EQ(log.LastTerm(), 0u);
    EXPECT_TRUE(log.Empty());
}

TEST(AppendNewAssignsSequentialIndices) {
    RaftLog log;
    Index i1 = log.AppendNew(1, Command::MakePut("a", "1"));
    Index i2 = log.AppendNew(1, Command::MakePut("b", "2"));
    Index i3 = log.AppendNew(2, Command::MakePut("c", "3"));
    EXPECT_EQ(i1, 1u);
    EXPECT_EQ(i2, 2u);
    EXPECT_EQ(i3, 3u);
    EXPECT_EQ(log.LastIndex(), 3u);
    EXPECT_EQ(log.LastTerm(), 2u);
}

TEST(EntryAtReturnsCorrectEntry) {
    RaftLog log;
    log.AppendNew(1, Command::MakePut("a", "1"));
    log.AppendNew(2, Command::MakeDelete("a"));
    const LogEntry& e = log.EntryAt(2);
    EXPECT_EQ(e.term, 2u);
    EXPECT_TRUE(e.command.type == CommandType::Delete);
}

TEST(EntryAtOutOfRangeThrows) {
    RaftLog log;
    log.AppendNew(1, Command::MakePut("a", "1"));
    EXPECT_THROW(log.EntryAt(0));
    EXPECT_THROW(log.EntryAt(2));
}

TEST(MatchesPrevTrivialAtZero) {
    RaftLog log;
    EXPECT_TRUE(log.MatchesPrev(0, 0));
}

TEST(MatchesPrevChecksTerm) {
    RaftLog log;
    log.AppendNew(3, Command::MakePut("a", "1"));
    EXPECT_TRUE(log.MatchesPrev(1, 3));
    EXPECT_TRUE(!log.MatchesPrev(1, 2));   // wrong term at that index
    EXPECT_TRUE(!log.MatchesPrev(2, 3));   // index doesn't exist yet
}

TEST(EntriesAfterReturnsSuffix) {
    RaftLog log;
    log.AppendNew(1, Command::MakePut("a", "1"));
    log.AppendNew(1, Command::MakePut("b", "2"));
    log.AppendNew(1, Command::MakePut("c", "3"));
    auto suffix = log.EntriesAfter(1);
    EXPECT_EQ(suffix.size(), 2u);
    EXPECT_EQ(suffix[0].index, 2u);
    EXPECT_EQ(suffix[1].index, 3u);
}

TEST(AppendEntriesFromExtendsCleanly) {
    RaftLog log;
    log.AppendNew(1, Command::MakePut("a", "1"));
    std::vector<LogEntry> incoming = {
        LogEntry{1, 2, Command::MakePut("b", "2")},
        LogEntry{1, 3, Command::MakePut("c", "3")},
    };
    log.AppendEntriesFrom(incoming);
    EXPECT_EQ(log.LastIndex(), 3u);
    EXPECT_EQ(log.EntryAt(3).command.key, std::string("c"));
}

TEST(AppendEntriesFromTruncatesOnConflict) {
    // Follower has entries at term 1 for indices 1-3. Leader sends a
    // conflicting entry at index 2 with term 2 — per Raft §5.3, the
    // follower must delete index 2 and everything after it, then append
    // the leader's version.
    RaftLog log;
    log.AppendNew(1, Command::MakePut("a", "1"));
    log.AppendNew(1, Command::MakePut("b", "2"));
    log.AppendNew(1, Command::MakePut("c", "3"));

    std::vector<LogEntry> incoming = {
        LogEntry{2, 2, Command::MakePut("x", "99")},
    };
    log.AppendEntriesFrom(incoming);

    EXPECT_EQ(log.LastIndex(), 2u);
    EXPECT_EQ(log.TermAt(2), 2u);
    EXPECT_EQ(log.EntryAt(2).command.key, std::string("x"));
}

TEST(AppendEntriesFromIsIdempotentOnIdenticalEntries) {
    RaftLog log;
    log.AppendNew(1, Command::MakePut("a", "1"));
    log.AppendNew(1, Command::MakePut("b", "2"));

    std::vector<LogEntry> incoming = {
        LogEntry{1, 1, Command::MakePut("a", "1")},
        LogEntry{1, 2, Command::MakePut("b", "2")},
    };
    log.AppendEntriesFrom(incoming);  // should be a no-op, not a truncation
    EXPECT_EQ(log.LastIndex(), 2u);
}

TEST(TruncateAfterRemovesSuffix) {
    RaftLog log;
    log.AppendNew(1, Command::MakePut("a", "1"));
    log.AppendNew(1, Command::MakePut("b", "2"));
    log.AppendNew(1, Command::MakePut("c", "3"));
    log.TruncateAfter(1);
    EXPECT_EQ(log.LastIndex(), 1u);
}

TEST(CommandSerializeRoundTrips) {
    Command c = Command::MakePut("hello", "world");
    std::string s = c.Serialize();
    Command back = Command::Deserialize(s);
    EXPECT_TRUE(c == back);

    Command d = Command::MakeDelete("key-with-spaces in it");
    std::string s2 = d.Serialize();
    Command back2 = Command::Deserialize(s2);
    EXPECT_TRUE(d == back2);
}
