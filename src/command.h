#pragma once

#include <string>
#include <cstdint>
#include <stdexcept>
#include <sstream>

// A Command is the unit of work that gets replicated through the Raft log
// and applied to the KV state machine. Only mutating operations (Put/Delete)
// go through consensus — reads (Get) are served locally by the leader and
// never touch the log. This mirrors how real Raft-backed stores (etcd, etc.)
// separate writes (linearized via the log) from reads (served from applied
// state, with a leader lease/read-index check to stay linearizable).
enum class CommandType : uint8_t {
    Put = 0,
    Delete = 1,
    Noop = 2  // committed by a new leader to commit prior-term entries; see Raft §5.4.2
};

struct Command {
    CommandType type;
    std::string key;
    std::string value;  // unused for Delete/Noop

    static Command MakePut(std::string key, std::string value) {
        return Command{CommandType::Put, std::move(key), std::move(value)};
    }
    static Command MakeDelete(std::string key) {
        return Command{CommandType::Delete, std::move(key), ""};
    }
    static Command MakeNoop() {
        return Command{CommandType::Noop, "", ""};
    }

    // Simple length-prefixed serialization. Deliberately not using a real
    // serialization library yet — this gets replaced when persistence
    // (step 5: snapshotting/log compaction) needs a stable on-disk format.
    std::string Serialize() const {
        std::ostringstream out;
        out << static_cast<int>(type) << '\n'
            << key.size() << '\n' << key
            << value.size() << '\n' << value;
        return out.str();
    }

    static Command Deserialize(const std::string& data) {
        std::istringstream in(data);
        int type_int;
        size_t key_len, value_len;
        in >> type_int;
        in.ignore(1);
        in >> key_len;
        in.ignore(1);
        std::string key(key_len, '\0');
        in.read(key.data(), static_cast<std::streamsize>(key_len));
        in >> value_len;
        in.ignore(1);
        std::string value(value_len, '\0');
        in.read(value.data(), static_cast<std::streamsize>(value_len));
        if (!in) {
            throw std::runtime_error("Command::Deserialize: malformed input");
        }
        return Command{static_cast<CommandType>(type_int), std::move(key), std::move(value)};
    }

    bool operator==(const Command& other) const {
        return type == other.type && key == other.key && value == other.value;
    }
};
