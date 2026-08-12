// Step 1 of the build: single-node log + KV store, no networking.
// This REPL lets you drive the log and state machine directly to sanity
// check the plumbing before leader election / replication exist.
//
// Commands:
//   put <key> <value>   append a Put entry and immediately apply it
//   del <key>            append a Delete entry and immediately apply it
//   get <key>            read current state (bypasses the log, as real reads will)
//   log                   dump the log (index, term, command)
//   quit

#include <iostream>
#include <sstream>

#include "log.h"
#include "kv_store.h"

namespace {

void PrintCommand(const Command& cmd) {
    switch (cmd.type) {
        case CommandType::Put:
            std::cout << "PUT " << cmd.key << " = " << cmd.value;
            break;
        case CommandType::Delete:
            std::cout << "DEL " << cmd.key;
            break;
        case CommandType::Noop:
            std::cout << "NOOP";
            break;
    }
}

void DumpLog(const RaftLog& log) {
    for (Index i = 1; i <= log.LastIndex(); ++i) {
        const LogEntry& e = log.EntryAt(i);
        std::cout << "  [" << e.index << "] term=" << e.term << "  ";
        PrintCommand(e.command);
        std::cout << "\n";
    }
}

}  // namespace

int main() {
    RaftLog log;
    KVStore store;
    Term current_term = 1;  // no elections yet; single fixed "term"

    std::cout << "raft-kv :: single-node scaffold (step 1/6, no networking)\n"
              << "commands: put <k> <v> | del <k> | get <k> | log | quit\n\n";

    std::string line;
    while (true) {
        std::cout << "> ";
        if (!std::getline(std::cin, line)) break;

        std::istringstream iss(line);
        std::string cmd;
        iss >> cmd;

        if (cmd == "quit" || cmd == "exit") {
            break;
        } else if (cmd == "put") {
            std::string key, value;
            iss >> key >> value;
            if (key.empty() || value.empty()) {
                std::cout << "usage: put <key> <value>\n";
                continue;
            }
            Index idx = log.AppendNew(current_term, Command::MakePut(key, value));
            store.Apply(log.EntryAt(idx));
            std::cout << "ok (index " << idx << ")\n";
        } else if (cmd == "del") {
            std::string key;
            iss >> key;
            if (key.empty()) {
                std::cout << "usage: del <key>\n";
                continue;
            }
            Index idx = log.AppendNew(current_term, Command::MakeDelete(key));
            store.Apply(log.EntryAt(idx));
            std::cout << "ok (index " << idx << ")\n";
        } else if (cmd == "get") {
            std::string key;
            iss >> key;
            auto val = store.Get(key);
            if (val) {
                std::cout << *val << "\n";
            } else {
                std::cout << "(nil)\n";
            }
        } else if (cmd == "log") {
            DumpLog(log);
        } else if (cmd.empty()) {
            continue;
        } else {
            std::cout << "unknown command: " << cmd << "\n";
        }
    }

    return 0;
}
