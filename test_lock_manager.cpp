#include "lock_manager.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <future>
#include <iostream>
#include <thread>

#define CHECK(...) do { \
    if (!(__VA_ARGS__)) { \
        std::cerr << "FAIL line " << __LINE__ << ": " << #__VA_ARGS__ << std::endl; \
        std::_Exit(EXIT_FAILURE); \
    } \
} while (false)

struct TestInspection {
    static auto resource(LockManager& manager, const std::string& key) {
        std::lock_guard<std::mutex> lock(manager.mutex_);
        return manager.lock_table_.at(key);
    }
    static auto data(LockManager& manager) {
        std::lock_guard<std::mutex> lock(manager.mutex_);
        return manager.data_;
    }
    static auto queue(LockManager& manager, const std::string& key) {
        std::vector<TransactionId> ids;
        for (const auto& request : resource(manager, key).waiting_queue)
            ids.push_back(request.transaction_id);
        return ids;
    }
    static bool finished(LockManager& manager, const Transaction& transaction, TransactionState state) {
        std::lock_guard<std::mutex> lock(manager.mutex_);
        for (const auto& entry : manager.lock_table_) {
            if (entry.second.holders.count(transaction.id()))
                return false;
            for (const auto& request : entry.second.waiting_queue)
                if (request.transaction_id == transaction.id())
                    return false;
        }
        return transaction.state_ == state && transaction.held_keys_.empty() &&
               !transaction.pending_key_ && transaction.staged_writes_.empty();
    }
    static bool empty(LockManager& manager) {
        std::lock_guard<std::mutex> lock(manager.mutex_);
        for (const auto& entry : manager.lock_table_)
            if (!entry.second.holders.empty() || !entry.second.waiting_queue.empty())
                return false;
        return true;
    }
};
using Inspect = TestInspection;
constexpr auto shared = LockMode::SHARED;
constexpr auto exclusive = LockMode::EXCLUSIVE;
constexpr auto committed = TransactionState::COMMITTED;
constexpr auto aborted = TransactionState::ABORTED;

// Gates and observations have deadlines; failures exit immediately instead of stranding workers.
template<class Predicate>
void await(Predicate ready) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!ready()) {
        CHECK(std::chrono::steady_clock::now() < deadline);
        std::this_thread::yield();
    }
}

template<class Function>
auto worker(Function operation) {
    return std::async(std::launch::async, [operation] {
        try {
            operation();
        } catch (const std::exception& error) {
            std::cerr << error.what() << std::endl;
            CHECK(false);
        } catch (...) {
            CHECK(false);
        }
    });
}

void finish(std::future<void>& thread) {
    CHECK(thread.wait_for(std::chrono::seconds(5)) == std::future_status::ready);
    thread.get();
}

template<class Exception, class Function>
void rejects(Function operation) {
    try {
        operation();
    } catch (const Exception&) {
        return;
    }
    CHECK(false);
}

void verify_deadlock(const DeadlockError& error, TransactionId victim,
                     const WaitForGraph& graph, std::vector<TransactionId> expected) {
    CHECK(error.victim_id() == victim && error.graph() == graph);
    auto cycle = error.cycle();
    CHECK(cycle.size() == expected.size() + 1 && cycle.front() == cycle.back());
    for (std::size_t index = 1; index < cycle.size(); ++index)
        CHECK(graph.at(cycle[index - 1]).count(cycle[index]) == 1);
    cycle.pop_back();
    const auto start = std::find(cycle.begin(), cycle.end(), expected.front());
    CHECK(start != cycle.end());
    std::rotate(cycle.begin(), start, cycle.end());
    CHECK(cycle == expected);
}

void test_compatibility() {
    LockManager manager({{"A", 10}});
    auto first = manager.begin();
    manager.acquire(first, "A", shared);
    std::atomic<bool> release_reader{false}, release_writer{false};
    std::atomic<TransactionId> reader_id{0}, writer_id{0};
    auto reader = worker([&] {
        auto t = manager.begin();
        reader_id = t.id();
        manager.acquire(t, "A", shared);
        await([&] { return release_reader.load(); });
        manager.commit(t);
    });
    await([&] { return Inspect::resource(manager, "A").holders.size() == 2; });
    CHECK(Inspect::resource(manager, "A").holders ==
          (std::unordered_map<TransactionId, LockMode>{{first.id(), shared}, {reader_id, shared}}));
    auto writer = worker([&] {
        auto t = manager.begin();
        writer_id = t.id();
        manager.acquire(t, "A", exclusive);
        await([&] { return release_writer.load(); });
        manager.commit(t);
    });
    await([&] { return Inspect::queue(manager, "A") == std::vector<TransactionId>{writer_id}; });
    manager.commit(first);
    auto state = Inspect::resource(manager, "A");
    CHECK(state.holders.size() == 1 && state.holders.at(reader_id) == shared);
    CHECK(state.waiting_queue.size() == 1 && state.waiting_queue.front().transaction_id == writer_id);
    release_reader = true;
    await([&] { return Inspect::resource(manager, "A").holders.count(writer_id) == 1; });
    state = Inspect::resource(manager, "A");
    CHECK(state.holders.size() == 1 && state.holders.at(writer_id) == exclusive && state.waiting_queue.empty());
    release_writer = true;
    finish(reader);
    finish(writer);
    CHECK(Inspect::finished(manager, first, committed) && Inspect::empty(manager));
}

void test_fair_admission() {
    LockManager manager({{"A", 10}});
    auto first = manager.begin();
    manager.acquire(first, "A", shared);
    std::atomic<bool> release_writer{false}, release_readers{false};
    std::atomic<TransactionId> writer_id{0}, reader_one{0}, reader_two{0};
    auto writer = worker([&] {
        auto t = manager.begin();
        writer_id = t.id();
        manager.acquire(t, "A", exclusive);
        await([&] { return release_writer.load(); });
        manager.commit(t);
    });
    await([&] { return Inspect::queue(manager, "A") == std::vector<TransactionId>{writer_id}; });
    auto reader1 = worker([&] {
        auto t = manager.begin();
        reader_one = t.id();
        manager.acquire(t, "A", shared);
        await([&] { return release_readers.load(); });
        manager.commit(t);
    });
    await([&] { return Inspect::queue(manager, "A") == std::vector<TransactionId>{writer_id, reader_one}; });
    auto reader2 = worker([&] {
        auto t = manager.begin();
        reader_two = t.id();
        manager.acquire(t, "A", shared);
        await([&] { return release_readers.load(); });
        manager.commit(t);
    });
    await([&] { return Inspect::queue(manager, "A") == std::vector<TransactionId>{writer_id, reader_one, reader_two}; });
    CHECK(Inspect::resource(manager, "A").holders.size() == 1);
    manager.commit(first);
    await([&] { return Inspect::resource(manager, "A").holders.count(writer_id) == 1; });
    CHECK(Inspect::resource(manager, "A").holders.size() == 1);
    CHECK(Inspect::queue(manager, "A") == std::vector<TransactionId>{reader_one, reader_two});
    release_writer = true;
    await([&] { return Inspect::resource(manager, "A").holders.size() == 2; });
    CHECK(Inspect::resource(manager, "A").holders ==
          (std::unordered_map<TransactionId, LockMode>{{reader_one, shared}, {reader_two, shared}}));
    release_readers = true;
    finish(writer);
    finish(reader1);
    finish(reader2);
    CHECK(Inspect::empty(manager));
}

void test_reuse_and_rejection() {
    LockManager manager({{"A", 10}, {"B", 20}}), other({{"A", 10}});
    auto t = manager.begin();
    manager.acquire(t, "A", shared);
    manager.acquire(t, "B", exclusive);
    auto waiter_a = worker([&] {
        auto w = manager.begin();
        manager.acquire(w, "A", exclusive);
        manager.commit(w);
    });
    auto waiter_b = worker([&] {
        auto w = manager.begin();
        manager.acquire(w, "B", shared);
        manager.commit(w);
    });
    await([&] { return Inspect::queue(manager, "A").size() == 1 && Inspect::queue(manager, "B").size() == 1; });
    manager.acquire(t, "A", shared);
    manager.acquire(t, "B", shared);
    manager.acquire(t, "B", exclusive);
    rejects<std::logic_error>([&] { manager.acquire(t, "A", exclusive); });
    CHECK(Inspect::resource(manager, "A").holders.at(t.id()) == shared && manager.read(t, "A") == 10);
    rejects<std::out_of_range>([&] { manager.read(t, "missing"); });
    rejects<std::out_of_range>([&] { manager.write(t, "missing", 1); });
    auto foreign = other.begin();
    rejects<std::invalid_argument>([&] { manager.read(foreign, "A"); });
    rejects<std::invalid_argument>([&] { manager.commit(foreign); });
    other.abort(foreign);
    manager.commit(t);
    finish(waiter_a);
    finish(waiter_b);
    rejects<std::logic_error>([&] { manager.acquire(t, "A", shared); });
    rejects<std::logic_error>([&] { manager.read(t, "A"); });
    rejects<std::logic_error>([&] { manager.write(t, "A", 1); });
    rejects<std::logic_error>([&] { manager.commit(t); });
    rejects<std::logic_error>([&] { manager.abort(t); });
    CHECK(Inspect::finished(manager, t, committed) && Inspect::finished(other, foreign, aborted));
    CHECK(Inspect::empty(manager));
}

void test_commit_and_abort() {
    LockManager manager({{"A", 10}, {"B", 20}});
    auto t = manager.begin();
    manager.write(t, "A", 15);
    manager.write(t, "B", 25);
    CHECK(manager.read(t, "A") == 15 && manager.read(t, "B") == 25);
    manager.write(t, "A", 0);
    CHECK(manager.read(t, "A") == 0);
    manager.write(t, "A", 15);
    auto reader = worker([&] {
        auto w = manager.begin();
        CHECK(manager.read(w, "A") == 15 && manager.read(w, "B") == 25);
        manager.commit(w);
        CHECK(Inspect::finished(manager, w, committed));
    });
    await([&] { return Inspect::queue(manager, "A").size() == 1; });
    CHECK(Inspect::data(manager) == (std::unordered_map<std::string, int>{{"A", 10}, {"B", 20}}));
    manager.commit(t);
    finish(reader);
    CHECK(Inspect::data(manager) == (std::unordered_map<std::string, int>{{"A", 15}, {"B", 25}}));
    CHECK(Inspect::finished(manager, t, committed));
    auto discarded = manager.begin();
    manager.write(discarded, "A", 0);
    manager.write(discarded, "B", 99);
    manager.abort(discarded);
    CHECK(Inspect::data(manager) == (std::unordered_map<std::string, int>{{"A", 15}, {"B", 25}}));
    CHECK(Inspect::finished(manager, discarded, aborted) && Inspect::empty(manager));
    rejects<std::logic_error>([&] { manager.read(discarded, "A"); });
}

void test_deadlock_rollback() {
    LockManager manager({{"A", 10}, {"B", 20}});
    std::atomic<TransactionId> survivor_id{0};
    std::atomic<bool> request_b{false}, resume{false}, publish{false};
    auto survivor = worker([&] {
        auto t = manager.begin();
        survivor_id = t.id();
        manager.write(t, "A", 11);
        await([&] { return request_b.load(); });
        manager.acquire(t, "B", exclusive);
        CHECK(manager.read(t, "B") == 20);
        resume = true;
        await([&] { return publish.load(); });
        manager.write(t, "B", 21);
        manager.commit(t);
        CHECK(Inspect::finished(manager, t, committed));
    });
    await([&] { return Inspect::resource(manager, "A").holders.count(survivor_id) == 1; });
    auto victim = manager.begin();
    manager.write(victim, "B", 99);
    request_b = true;
    await([&] { return Inspect::queue(manager, "B") == std::vector<TransactionId>{survivor_id}; });
    try {
        manager.acquire(victim, "A", exclusive);
        CHECK(false);
    } catch (const DeadlockError& error) {
        verify_deadlock(error, victim.id(), {{survivor_id, {victim.id()}}, {victim.id(), {survivor_id}}},
                        {survivor_id, victim.id()});
    }
    CHECK(Inspect::finished(manager, victim, aborted));
    CHECK(Inspect::data(manager) == (std::unordered_map<std::string, int>{{"A", 10}, {"B", 20}}));
    await([&] { return resume.load(); });
    publish = true;
    finish(survivor);
    CHECK(Inspect::data(manager) == (std::unordered_map<std::string, int>{{"A", 11}, {"B", 21}}));
    CHECK(Inspect::empty(manager));
}

void test_queue_deadlock() {
    LockManager manager({{"X", 0}, {"Y", 0}});
    auto first = manager.begin();
    manager.acquire(first, "X", shared);
    std::atomic<TransactionId> second_id{0}, third_id{0};
    std::atomic<bool> request_x{false}, release_second{false};
    auto third = worker([&] {
        auto t = manager.begin();
        third_id = t.id();
        manager.acquire(t, "Y", exclusive);
        await([&] { return request_x.load(); });
        manager.acquire(t, "X", shared);
        manager.commit(t);
    });
    await([&] { return Inspect::resource(manager, "Y").holders.count(third_id) == 1; });
    auto second = worker([&] {
        auto t = manager.begin();
        second_id = t.id();
        manager.acquire(t, "X", exclusive);
        await([&] { return release_second.load(); });
        manager.commit(t);
    });
    await([&] { return Inspect::queue(manager, "X") == std::vector<TransactionId>{second_id}; });
    request_x = true;
    await([&] { return Inspect::queue(manager, "X") == std::vector<TransactionId>{second_id, third_id}; });
    try {
        manager.acquire(first, "Y", exclusive);
        CHECK(false);
    } catch (const DeadlockError& error) {
        verify_deadlock(error, first.id(), {{first.id(), {third_id}}, {third_id, {second_id}},
                        {second_id, {first.id()}}}, {first.id(), third_id, second_id});
        CHECK(error.graph().at(third_id).count(first.id()) == 0);
    }
    CHECK(Inspect::finished(manager, first, aborted));
    await([&] { return Inspect::resource(manager, "X").holders.count(second_id) == 1; });
    release_second = true;
    finish(second);
    finish(third);
    CHECK(Inspect::empty(manager));
}

void test_independent_progress() {
    LockManager manager({{"A", 10}, {"B", 20}});
    auto first = manager.begin();
    manager.acquire(first, "A", exclusive);
    auto second = worker([&] {
        auto t = manager.begin();
        manager.acquire(t, "A", exclusive);
        manager.commit(t);
    });
    await([&] { return Inspect::queue(manager, "A").size() == 1; });
    auto third = worker([&] {
        auto t = manager.begin();
        manager.write(t, "B", 21);
        CHECK(manager.read(t, "B") == 21);
        manager.commit(t);
    });
    finish(third);
    const auto state = Inspect::resource(manager, "A");
    CHECK(state.holders.at(first.id()) == exclusive && state.waiting_queue.size() == 1);
    CHECK(Inspect::data(manager).at("B") == 21);
    manager.commit(first);
    finish(second);
    CHECK(Inspect::empty(manager));
}

void test_concurrent_increments() {
    LockManager manager({{"counter", 0}});
    std::vector<std::future<void>> threads;
    for (int index = 0; index < 4; ++index)
        threads.push_back(worker([&] {
            for (int increment = 0; increment < 100; ++increment) {
                auto t = manager.begin();
                manager.acquire(t, "counter", exclusive);
                manager.write(t, "counter", manager.read(t, "counter") + 1);
                manager.commit(t);
            }
        }));
    for (auto& thread : threads)
        finish(thread);
    auto t = manager.begin();
    CHECK(manager.read(t, "counter") == 400);
    manager.commit(t);
    CHECK(Inspect::empty(manager));
}

int main() {
    auto suite = worker([] {
        test_compatibility();
        test_fair_admission();
        test_reuse_and_rejection();
        test_commit_and_abort();
        test_deadlock_rollback();
        test_queue_deadlock();
        test_independent_progress();
        test_concurrent_increments();
    });
    finish(suite); // Also bounds a regression that blocks the coordinating thread itself.
    std::cout << "All 8 tests passed. Expected counter = 400; actual counter = 400.\n";
}
