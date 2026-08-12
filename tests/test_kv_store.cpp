#include "mini_test.h"
#include "../src/kv_store.h"
#include "../src/log.h"

TEST(GetOnEmptyStoreReturnsNullopt) {
    KVStore store;
    EXPECT_TRUE(!store.Get("missing").has_value());
}

TEST(ApplyPutThenGet) {
    KVStore store;
    store.Apply(LogEntry{1, 1, Command::MakePut("a", "1")});
    auto v = store.Get("a");
    EXPECT_TRUE(v.has_value());
    EXPECT_EQ(*v, std::string("1"));
    EXPECT_EQ(store.LastApplied(), 1u);
}

TEST(ApplyPutOverwritesExistingKey) {
    KVStore store;
    store.Apply(LogEntry{1, 1, Command::MakePut("a", "1")});
    store.Apply(LogEntry{1, 2, Command::MakePut("a", "2")});
    EXPECT_EQ(*store.Get("a"), std::string("2"));
}

TEST(ApplyDeleteRemovesKey) {
    KVStore store;
    store.Apply(LogEntry{1, 1, Command::MakePut("a", "1")});
    store.Apply(LogEntry{1, 2, Command::MakeDelete("a")});
    EXPECT_TRUE(!store.Get("a").has_value());
    EXPECT_EQ(store.NumKeys(), 0u);
}

TEST(ApplyDeleteOnMissingKeyIsNoop) {
    KVStore store;
    store.Apply(LogEntry{1, 1, Command::MakeDelete("nope")});
    EXPECT_EQ(store.NumKeys(), 0u);
    EXPECT_EQ(store.LastApplied(), 1u);
}

TEST(ApplyNoopAdvancesLastAppliedWithoutChangingState) {
    KVStore store;
    store.Apply(LogEntry{1, 1, Command::MakePut("a", "1")});
    store.Apply(LogEntry{1, 2, Command::MakeNoop()});
    EXPECT_EQ(store.LastApplied(), 2u);
    EXPECT_EQ(store.NumKeys(), 1u);
}

TEST(ApplyOutOfOrderThrows) {
    KVStore store;
    // Skipping index 1 entirely — must throw, since applying out of order
    // would break the exactly-once-in-order contract the checker relies on.
    EXPECT_THROW(store.Apply(LogEntry{1, 2, Command::MakePut("a", "1")}));
}

TEST(ApplySameIndexTwiceThrows) {
    KVStore store;
    store.Apply(LogEntry{1, 1, Command::MakePut("a", "1")});
    EXPECT_THROW(store.Apply(LogEntry{1, 1, Command::MakePut("a", "1")}));
}

TEST(EndToEndLogPlusStore) {
    // Exercises the full step-1 pipeline: append to the log, apply each
    // entry to the state machine in order, verify final state.
    RaftLog log;
    KVStore store;

    log.AppendNew(1, Command::MakePut("x", "10"));
    log.AppendNew(1, Command::MakePut("y", "20"));
    log.AppendNew(1, Command::MakeDelete("x"));
    log.AppendNew(2, Command::MakePut("z", "30"));

    for (Index i = 1; i <= log.LastIndex(); ++i) {
        store.Apply(log.EntryAt(i));
    }

    EXPECT_TRUE(!store.Get("x").has_value());
    EXPECT_EQ(*store.Get("y"), std::string("20"));
    EXPECT_EQ(*store.Get("z"), std::string("30"));
    EXPECT_EQ(store.LastApplied(), 4u);
}
