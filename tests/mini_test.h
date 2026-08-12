#pragma once
// A deliberately tiny test harness. Swap for GoogleTest/Catch2 later if the
// suite grows — not worth the dependency weight for step 1.

#include <iostream>
#include <string>
#include <vector>
#include <functional>

namespace mini_test {

struct TestCase {
    std::string name;
    std::function<void()> fn;
};

inline std::vector<TestCase>& Registry() {
    static std::vector<TestCase> registry;
    return registry;
}

struct Registrar {
    Registrar(const std::string& name, std::function<void()> fn) {
        Registry().push_back({name, std::move(fn)});
    }
};

inline int failures = 0;
inline std::string current_test;

inline int RunAll() {
    int passed = 0;
    for (auto& tc : Registry()) {
        current_test = tc.name;
        int before = failures;
        try {
            tc.fn();
        } catch (const std::exception& e) {
            std::cerr << "[FAIL] " << tc.name << " threw: " << e.what() << "\n";
            ++failures;
        }
        if (failures == before) {
            std::cout << "[ OK ] " << tc.name << "\n";
            ++passed;
        }
    }
    std::cout << "\n" << passed << "/" << Registry().size() << " tests passed\n";
    return failures == 0 ? 0 : 1;
}

}  // namespace mini_test

#define TEST(name)                                                          \
    void name();                                                            \
    static mini_test::Registrar registrar_##name(#name, name);              \
    void name()

#define EXPECT_TRUE(cond)                                                   \
    do {                                                                    \
        if (!(cond)) {                                                      \
            std::cerr << "[FAIL] " << mini_test::current_test << " at "     \
                       << __FILE__ << ":" << __LINE__ << " — " #cond " is false\n"; \
            ++mini_test::failures;                                          \
        }                                                                   \
    } while (0)

#define EXPECT_EQ(a, b)                                                     \
    do {                                                                    \
        auto va = (a); auto vb = (b);                                      \
        if (!(va == vb)) {                                                  \
            std::cerr << "[FAIL] " << mini_test::current_test << " at "     \
                       << __FILE__ << ":" << __LINE__ << " — " #a " != " #b "\n"; \
            ++mini_test::failures;                                          \
        }                                                                   \
    } while (0)

#define EXPECT_THROW(stmt)                                                  \
    do {                                                                    \
        bool threw = false;                                                 \
        try { stmt; } catch (...) { threw = true; }                        \
        if (!threw) {                                                       \
            std::cerr << "[FAIL] " << mini_test::current_test << " at "     \
                       << __FILE__ << ":" << __LINE__ << " — " #stmt " did not throw\n"; \
            ++mini_test::failures;                                          \
        }                                                                   \
    } while (0)
